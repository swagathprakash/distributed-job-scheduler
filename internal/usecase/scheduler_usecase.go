package usecase

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

// ErrInvalidMessage indicates an unprocessable poison-pill or invalid message that should not be retried.
var ErrInvalidMessage = errors.New("invalid message")

// RegisterWorkerInput holds the domain input parameters for registering a worker.
type RegisterWorkerInput struct {
	WorkerID     string
	Hostname     string
	Capabilities []string
	Concurrency  int
	Version      string
	Metadata     map[string]string
}

// HeartbeatInput holds the domain input parameters for worker heartbeat telemetry.
type HeartbeatInput struct {
	WorkerID           string
	Timestamp          int64
	ActiveJobIDs       []string
	MaxConcurrency     int
	CurrentConcurrency int
	Status             string
}

// SchedulerUseCase defines business logic operations for the scheduler.
type SchedulerUseCase interface {
	RegisterWorker(ctx context.Context, input RegisterWorkerInput) error
	ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error
	DispatchJob(ctx context.Context, job models.Job) error
	ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error
	RecordHeartbeat(ctx context.Context, input HeartbeatInput) error
	MarkWorkerDead(ctx context.Context, workerID string) error
	ReapStaleWorkers(ctx context.Context, timeout time.Duration) ([]worker_registry.WorkerInfo, error)
	ClaimJob(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (claimed bool, attempt int, leaseExpiry time.Time, err error)
	RenewJobLease(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (renewed bool, leaseExpiry time.Time, err error)
	RecoverExpiredLeases(ctx context.Context) error
}

// RetryConfig holds parameters for scheduler job retry behavior.
type RetryConfig struct {
	Enabled     bool
	MaxAttempts int
}

type schedulerUseCase struct {
	db             db.DB
	jobRepo        repository.JobRepository
	workerRepo     repository.WorkerRepository
	capabilityRepo repository.CapabilityRepository
	outboxRepo     repository.OutboxRepository
	registry       worker_registry.Registry
	kafkaBrokers   string
	producer       kafka.Producer
	logger         logger.Logger
	retryConfig    RetryConfig
}

// UseCaseConfig holds dependencies for creating a SchedulerUseCase.
type UseCaseConfig struct {
	DB             db.DB
	JobRepo        repository.JobRepository
	WorkerRepo     repository.WorkerRepository
	CapabilityRepo repository.CapabilityRepository
	OutboxRepo     repository.OutboxRepository
	Registry       worker_registry.Registry
	KafkaBrokers   string
	Producer       kafka.Producer
	Logger         logger.Logger
	Retry          RetryConfig
}

// NewSchedulerUseCase creates a new SchedulerUseCase instance.
func NewSchedulerUseCase(cfg UseCaseConfig) SchedulerUseCase {
	producer := cfg.Producer
	if producer == nil && cfg.KafkaBrokers != "" {
		producer = kafka.NewProducer(cfg.KafkaBrokers)
	}

	retryConfig := cfg.Retry
	if retryConfig.MaxAttempts <= 0 {
		retryConfig.MaxAttempts = 3
	}

	return &schedulerUseCase{
		db:             cfg.DB,
		jobRepo:        cfg.JobRepo,
		workerRepo:     cfg.WorkerRepo,
		capabilityRepo: cfg.CapabilityRepo,
		outboxRepo:     cfg.OutboxRepo,
		registry:       cfg.Registry,
		kafkaBrokers:   cfg.KafkaBrokers,
		producer:       producer,
		logger:         cfg.Logger,
		retryConfig:    retryConfig,
	}
}

// RegisterWorker executes the business logic for worker registration:
// 1. Ensures Kafka capability topics exist idempotently.
// 2. Persists worker metadata and capabilities into PostgreSQL in a transaction.
// 3. Updates the in-memory worker registry.
func (u *schedulerUseCase) RegisterWorker(ctx context.Context, input RegisterWorkerInput) error {
	u.logger.Info("Executing worker registration usecase",
		"worker_id", input.WorkerID,
		"hostname", input.Hostname,
		"capabilities", input.Capabilities,
		"concurrency", input.Concurrency,
	)

	// 1. Ensure capability Kafka topics exist idempotently
	if u.kafkaBrokers != "" && len(input.Capabilities) > 0 {
		var capabilityTopics []string
		for _, cap := range input.Capabilities {
			capabilityTopics = append(capabilityTopics, kafka.CapabilityTopic(cap))
		}

		topicCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		// Use 3 partitions so multiple workers sharing the same consumer
		// group can each hold a partition and receive messages concurrently.
		if err := kafka.EnsureTopics(topicCtx, u.kafkaBrokers, capabilityTopics, kafka.TopicConfig{
			NumPartitions:     3,
			ReplicationFactor: 1,
		}); err != nil {
			u.logger.Warn("Failed to ensure Kafka topics for capabilities", "error", err, "topics", capabilityTopics)
		} else {
			u.logger.Info("Ensured capability topics exist", "topics", capabilityTopics)
		}
	}

	// 2. Persist worker metadata and capabilities into PostgreSQL in a transaction
	var metadataBytes []byte
	if input.Metadata != nil {
		var err error
		metadataBytes, err = json.Marshal(input.Metadata)
		if err != nil {
			return fmt.Errorf("invalid metadata format: %w", err)
		}
	}

	var versionPtr *string
	if input.Version != "" {
		versionPtr = &input.Version
	}

	workerModel := models.Worker{
		WorkerID:     input.WorkerID,
		Hostname:     input.Hostname,
		Version:      versionPtr,
		Concurrency:  input.Concurrency,
		Status:       "ACTIVE",
		Metadata:     metadataBytes,
		RegisteredAt: time.Now().UTC(),
		UpdatedAt:    time.Now().UTC(),
	}

	err := u.db.ExecTx(ctx, func(tx *sql.Tx) error {
		if err := u.workerRepo.UpsertWorker(ctx, tx, workerModel); err != nil {
			return fmt.Errorf("failed to upsert worker: %w", err)
		}
		if err := u.capabilityRepo.SetWorkerCapabilities(ctx, tx, input.WorkerID, input.Capabilities); err != nil {
			return fmt.Errorf("failed to set worker capabilities: %w", err)
		}
		return nil
	})
	if err != nil {
		u.logger.Error("Failed to persist worker registration in DB", "worker_id", input.WorkerID, "error", err)
		return fmt.Errorf("database error during registration: %w", err)
	}

	// 3. Update in-memory registry
	u.registry.RegisterWorker(worker_registry.WorkerInfo{
		WorkerID:     input.WorkerID,
		Hostname:     input.Hostname,
		Capabilities: input.Capabilities,
		Concurrency:  input.Concurrency,
		Version:      input.Version,
		Metadata:     input.Metadata,
		Status:       "ACTIVE",
		LastSeen:     time.Now().UTC(),
	})

	u.logger.Info("Worker registration usecase completed successfully", "worker_id", input.WorkerID)
	return nil
}

// ProcessJobSubmission validates, persists an incoming job submission as PENDING,
// and dispatches it to the appropriate worker capability topic.
func (u *schedulerUseCase) ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error {
	if err := msg.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}

	createdAt := msg.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	job := models.Job{
		JobID:     msg.JobID,
		JobType:   msg.JobType,
		Payload:   msg.Payload,
		Status:    "PENDING",
		WorkerID:  nil,
		Attempt:   0,
		CreatedAt: createdAt,
		UpdatedAt: time.Now().UTC(),
	}

	created, err := u.jobRepo.CreateJob(ctx, nil, job)
	if err != nil {
		u.logger.Error("Failed to persist job submission in DB", "job_id", msg.JobID, "error", err)
		return fmt.Errorf("failed to persist job: %w", err)
	}

	if !created {
		// Job ID already exists in DB. Inspect existing job state to prevent duplicate dispatch.
		existing, err := u.jobRepo.GetJobByID(ctx, msg.JobID)
		if err != nil {
			return fmt.Errorf("failed to query existing job %s: %w", msg.JobID, err)
		}
		if existing == nil {
			return fmt.Errorf("job %s conflicted on insert but could not be found", msg.JobID)
		}

		if existing.Status != "PENDING" {
			u.logger.Info("Job already created and dispatched; ignoring duplicate submission",
				"job_id", msg.JobID,
				"status", existing.Status,
			)
			return nil
		}

		u.logger.Warn("Job already exists in PENDING state; proceeding to dispatch",
			"job_id", msg.JobID,
		)
		job = *existing
	} else {
		u.logger.Info("Job submission persisted successfully", "job_id", msg.JobID, "job_type", msg.JobType, "status", "PENDING")
	}

	// Dispatch job to capability topic
	if err := u.DispatchJob(ctx, job); err != nil {
		u.logger.Error("Failed to dispatch job", "job_id", msg.JobID, "job_type", msg.JobType, "error", err)
		return fmt.Errorf("failed to dispatch job: %w", err)
	}

	return nil
}

// DispatchJob handles routing and dispatching of a job to its capability topic:
// 1. Determines topic name from job_type (jobs.<job_type>).
// 2. Checks worker capability availability in registry and logs warning if no workers exist.
// 3. Ensures capability Kafka topic exists.
// 4. Atomically updates PostgreSQL state from PENDING to ASSIGNED and queues outbox event in ONE transaction.
func (u *schedulerUseCase) DispatchJob(ctx context.Context, job models.Job) error {
	topic := kafka.CapabilityTopic(job.JobType)

	// Check worker registry for capability availability
	workers := u.registry.GetWorkersByCapability(job.JobType)
	if len(workers) == 0 {
		u.logger.Warn("Dispatching job with no active registered workers for capability",
			"job_id", job.JobID,
			"job_type", job.JobType,
			"topic", topic,
		)
	} else {
		u.logger.Info("Active workers available for job capability",
			"job_id", job.JobID,
			"job_type", job.JobType,
			"topic", topic,
			"active_workers", len(workers),
		)
	}

	// Ensure capability topic exists idempotently in Kafka
	if u.kafkaBrokers != "" {
		topicCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		if err := kafka.EnsureTopics(topicCtx, u.kafkaBrokers, []string{topic}, kafka.TopicConfig{
			NumPartitions:     3,
			ReplicationFactor: 1,
		}); err != nil {
			u.logger.Warn("Failed to ensure Kafka topic before dispatch", "topic", topic, "error", err)
		}
	}

	nextAttempt := job.Attempt + 1
	assignedAt := time.Now().UTC()

	assignment := kafka.JobAssignmentMessage{
		JobID:      job.JobID,
		JobType:    job.JobType,
		Payload:    job.Payload,
		Attempt:    nextAttempt,
		AssignedAt: assignedAt,
	}

	if err := assignment.Validate(); err != nil {
		u.logger.Error("Constructed invalid job assignment message", "job_id", job.JobID, "error", err)
		return fmt.Errorf("invalid assignment message: %w", err)
	}

	assignmentBytes, err := json.Marshal(assignment)
	if err != nil {
		return fmt.Errorf("failed to marshal assignment for outbox: %w", err)
	}

	// Execute BOTH the job status update AND the outbox insert in one atomic DB transaction.
	// We only transition if the job is currently PENDING to ensure concurrent duplicate dispatches
	// cannot create multiple outbox events.
	var dispatched bool
	err = u.db.ExecTx(ctx, func(tx *sql.Tx) error {
		// Step 1: Update job status from PENDING to ASSIGNED in the transaction
		updated, err := u.jobRepo.UpdateJobStatusIf(ctx, tx, job.JobID, "PENDING", "ASSIGNED", nextAttempt, nil)
		if err != nil {
			return fmt.Errorf("failed to update job status to ASSIGNED: %w", err)
		}
		if !updated {
			u.logger.Warn("Job is no longer in PENDING status; skipping duplicate dispatch and outbox event creation",
				"job_id", job.JobID,
			)
			return nil
		}

		// Step 2: Write Kafka message payload to outbox table in the SAME transaction
		if u.outboxRepo != nil {
			if err := u.outboxRepo.CreateEvent(ctx, tx, "job", job.JobID, topic, assignmentBytes); err != nil {
				return fmt.Errorf("failed to insert outbox event: %w", err)
			}
		}

		dispatched = true
		return nil
	})
	if err != nil {
		u.logger.Error("Atomic dispatch transaction failed; no state was changed",
			"job_id", job.JobID,
			"error", err,
		)
		return err
	}

	if !dispatched {
		u.logger.Info("Job dispatch skipped because job was not in PENDING state",
			"job_id", job.JobID,
		)
		return nil
	}

	u.logger.Info("Dispatch transaction committed: job ASSIGNED and outbox event queued",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"topic", topic,
		"attempt", nextAttempt,
	)

	return nil
}

// ProcessJobResult handles worker execution results:
// 1. Validates the result message contract.
// 2. Correlates the result with the stored job in PostgreSQL.
// 3. Handles successful execution or failed-job transition with retry logic:
//   - If SUCCEEDED: updates DB status to SUCCEEDED with worker_id and attempt.
//   - If FAILED and retry is enabled and attempt < MaxAttempts:
//   - Logs retry decision.
//   - Returns job to PENDING in PostgreSQL.
//   - Re-dispatches job via DispatchJob (which increments attempt to attempt+1 and updates DB to ASSIGNED).
//   - If FAILED and retry is disabled or attempt >= MaxAttempts:
//   - Logs terminal failure decision.
//   - Marks job as permanently FAILED in PostgreSQL.
func (u *schedulerUseCase) ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error {
	if err := msg.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}

	u.logger.Info("Processing worker job result",
		"job_id", msg.JobID,
		"job_type", msg.JobType,
		"worker_id", msg.WorkerID,
		"status", msg.Status,
		"attempt", msg.Attempt,
		"started_at", msg.StartedAt,
		"completed_at", msg.CompletedAt,
	)

	// Correlate with existing job in database
	existingJob, err := u.jobRepo.GetJobByID(ctx, msg.JobID)
	if err != nil {
		u.logger.Error("Failed to query job for result correlation", "job_id", msg.JobID, "error", err)
		return fmt.Errorf("failed to correlate job: %w", err)
	}
	if existingJob == nil {
		u.logger.Warn("Received result for unknown job ID", "job_id", msg.JobID, "worker_id", msg.WorkerID)
		return fmt.Errorf("%w: job %s not found for result correlation", ErrInvalidMessage, msg.JobID)
	}

	u.logger.Info("Correlated job result with stored job",
		"job_id", msg.JobID,
		"previous_status", existingJob.Status,
		"previous_attempt", existingJob.Attempt,
		"result_attempt", msg.Attempt,
		"result_status", msg.Status,
		"worker_id", msg.WorkerID,
	)

	// If job has already reached a terminal state, ignore duplicate or out-of-order results
	if existingJob.Status == "SUCCEEDED" || existingJob.Status == "FAILED" {
		u.logger.Warn("Ignoring result for already terminal job",
			"job_id", msg.JobID,
			"job_status", existingJob.Status,
			"result_status", msg.Status,
			"result_attempt", msg.Attempt,
		)
		return nil
	}

	// If result is for an older attempt, ignore it to prevent out-of-order state corruption
	if msg.Attempt < existingJob.Attempt {
		u.logger.Warn("Ignoring result for older attempt",
			"job_id", msg.JobID,
			"result_attempt", msg.Attempt,
			"current_attempt", existingJob.Attempt,
		)
		return nil
	}

	workerID := msg.WorkerID

	// Handle successful execution
	if msg.Status == "SUCCEEDED" {
		if err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, "SUCCEEDED", msg.Attempt, &workerID); err != nil {
			u.logger.Error("Failed to update job status to SUCCEEDED in DB",
				"job_id", msg.JobID,
				"worker_id", workerID,
				"error", err,
			)
			return fmt.Errorf("failed to update job status: %w", err)
		}

		u.logger.Info("Successfully marked job as SUCCEEDED in PostgreSQL",
			"job_id", msg.JobID,
			"status", "SUCCEEDED",
			"worker_id", workerID,
			"attempt", msg.Attempt,
		)
		return nil
	}

	// Handle FAILED execution: evaluate retry policy
	canRetry := u.retryConfig.Enabled && (msg.Attempt < u.retryConfig.MaxAttempts)

	if !canRetry {
		// Retries disabled or max attempts reached -> terminal failure
		if err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, "FAILED", msg.Attempt, &workerID); err != nil {
			u.logger.Error("Failed to update job status to FAILED in DB",
				"job_id", msg.JobID,
				"worker_id", workerID,
				"error", err,
			)
			return fmt.Errorf("failed to update job status: %w", err)
		}

		if !u.retryConfig.Enabled {
			u.logger.Warn("Job execution failed and retries are disabled; marked as terminal FAILED",
				"job_id", msg.JobID,
				"attempt", msg.Attempt,
				"worker_id", workerID,
			)
		} else {
			u.logger.Warn("Job execution failed and exhausted all retry attempts; marked as terminal FAILED",
				"job_id", msg.JobID,
				"attempt", msg.Attempt,
				"max_attempts", u.retryConfig.MaxAttempts,
				"worker_id", workerID,
			)
		}
		return nil
	}

	// Retry is eligible:
	// 1. Log retry decision
	u.logger.Info("Job execution failed but is eligible for retry; returning to PENDING and re-dispatching",
		"job_id", msg.JobID,
		"failed_attempt", msg.Attempt,
		"max_attempts", u.retryConfig.MaxAttempts,
		"last_worker_id", workerID,
	)

	// 2. Return retryable job to PENDING in PostgreSQL (worker_id reset to nil)
	if err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, "PENDING", msg.Attempt, nil); err != nil {
		u.logger.Error("Failed to reset retryable job to PENDING in DB",
			"job_id", msg.JobID,
			"error", err,
		)
		return fmt.Errorf("failed to reset job to PENDING for retry: %w", err)
	}

	u.logger.Info("Job state reset to PENDING in PostgreSQL for retry",
		"job_id", msg.JobID,
		"status", "PENDING",
		"attempt", msg.Attempt,
	)

	// 3. Re-dispatch job to worker capability topic (DispatchJob will increment attempt to msg.Attempt + 1 and set state to ASSIGNED)
	jobToRetry := *existingJob
	jobToRetry.Attempt = msg.Attempt
	jobToRetry.Status = "PENDING"
	jobToRetry.WorkerID = nil

	if err := u.DispatchJob(ctx, jobToRetry); err != nil {
		u.logger.Error("Failed to re-dispatch retryable job",
			"job_id", msg.JobID,
			"job_type", msg.JobType,
			"next_attempt", msg.Attempt+1,
			"error", err,
		)
		return fmt.Errorf("failed to re-dispatch retryable job %s: %w", msg.JobID, err)
	}

	u.logger.Info("Successfully re-dispatched failed job for retry",
		"job_id", msg.JobID,
		"job_type", msg.JobType,
		"attempt", msg.Attempt+1,
		"max_attempts", u.retryConfig.MaxAttempts,
	)

	return nil
}

// RecordHeartbeat updates the in-memory registry with worker heartbeat telemetry.
func (u *schedulerUseCase) RecordHeartbeat(ctx context.Context, input HeartbeatInput) error {
	updated := u.registry.UpdateHeartbeat(
		input.WorkerID,
		input.ActiveJobIDs,
		input.MaxConcurrency,
		input.CurrentConcurrency,
		input.Status,
	)
	if !updated {
		u.logger.Debug("Received heartbeat for unregistered worker", "worker_id", input.WorkerID)
	}
	return nil
}

// MarkWorkerDead removes a worker from the in-memory registry and marks it as DEAD in PostgreSQL.
func (u *schedulerUseCase) MarkWorkerDead(ctx context.Context, workerID string) error {
	u.registry.RemoveWorker(workerID)

	if err := u.workerRepo.UpdateWorkerStatus(ctx, nil, workerID, "DEAD"); err != nil {
		u.logger.Error("Failed to mark worker as DEAD in database", "worker_id", workerID, "error", err)
		return fmt.Errorf("failed to mark worker as DEAD: %w", err)
	}

	u.logger.Warn("Worker marked dead upon disconnect", "worker_id", workerID)
	return nil
}

// ReapStaleWorkers checks for workers exceeding the stale timeout, removes them from the registry,
// and marks them as DEAD in PostgreSQL.
func (u *schedulerUseCase) ReapStaleWorkers(ctx context.Context, timeout time.Duration) ([]worker_registry.WorkerInfo, error) {
	pruned := u.registry.PruneStaleWorkers(timeout)
	if len(pruned) == 0 {
		return nil, nil
	}

	for _, w := range pruned {
		lastSeenAgo := int(time.Since(w.LastSeen).Seconds())
		u.logger.Warn("Pruned stale dead worker from registry",
			"worker_id", w.WorkerID,
			"last_seen_seconds_ago", lastSeenAgo,
		)

		if err := u.workerRepo.UpdateWorkerStatus(ctx, nil, w.WorkerID, "DEAD"); err != nil {
			u.logger.Error("Failed to update status to DEAD for stale worker in database",
				"worker_id", w.WorkerID,
				"error", err,
			)
		}
	}

	return pruned, nil
}

// ClaimJob handles worker requests to claim a job attempt with a lease.
// Safe against concurrent workers claiming the same attempt.
func (u *schedulerUseCase) ClaimJob(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, int, time.Time, error) {
	if jobID == "" || workerID == "" {
		return false, 0, time.Time{}, errors.New("job_id and worker_id are required")
	}
	if leaseDuration <= 0 {
		leaseDuration = 30 * time.Second
	}

	claimed, attempt, leaseExpiry, err := u.jobRepo.ClaimJob(ctx, nil, jobID, workerID, leaseDuration)
	if err != nil {
		u.logger.Error("Error claiming job", "job_id", jobID, "worker_id", workerID, "error", err)
		return false, 0, time.Time{}, err
	}

	if claimed {
		u.logger.Info("Job successfully claimed by worker",
			"job_id", jobID,
			"worker_id", workerID,
			"attempt", attempt,
			"lease_expiry", leaseExpiry,
		)
	} else {
		u.logger.Warn("Claim job denied; job already has active lease or is not in assignable status",
			"job_id", jobID,
			"worker_id", workerID,
		)
	}

	return claimed, attempt, leaseExpiry, nil
}

// RenewJobLease handles periodic lease renewal from the worker currently executing a job.
func (u *schedulerUseCase) RenewJobLease(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, time.Time, error) {
	if jobID == "" || workerID == "" {
		return false, time.Time{}, errors.New("job_id and worker_id are required")
	}
	if leaseDuration <= 0 {
		leaseDuration = 30 * time.Second
	}

	renewed, leaseExpiry, err := u.jobRepo.RenewLease(ctx, nil, jobID, workerID, leaseDuration)
	if err != nil {
		u.logger.Error("Error renewing job lease", "job_id", jobID, "worker_id", workerID, "error", err)
		return false, time.Time{}, err
	}

	if renewed {
		u.logger.Debug("Job lease successfully renewed",
			"job_id", jobID,
			"worker_id", workerID,
			"lease_expiry", leaseExpiry,
		)
	} else {
		u.logger.Warn("Renew lease denied; lease expired or assigned to different worker",
			"job_id", jobID,
			"worker_id", workerID,
		)
	}

	return renewed, leaseExpiry, nil
}

// RecoverExpiredLeases finds jobs with expired leases and retries or fails them.
// Retries are dispatched through the existing transactional outbox pattern.
func (u *schedulerUseCase) RecoverExpiredLeases(ctx context.Context) error {
	now := time.Now().UTC()
	leases, err := u.jobRepo.FetchExpiredLeases(ctx, now, 50)
	if err != nil {
		return fmt.Errorf("failed to fetch expired leases: %w", err)
	}

	for _, l := range leases {
		if l.Attempt >= u.retryConfig.MaxAttempts {
			// Retry limit exhausted: mark job as terminal FAILED
			err := u.db.ExecTx(ctx, func(tx *sql.Tx) error {
				query := `
					UPDATE jobs
					SET status = 'FAILED', assigned_worker = NULL, lease_expiry = NULL, updated_at = $1
					WHERE job_id = $2 AND status = 'ASSIGNED' AND lease_expiry IS NOT NULL AND lease_expiry < $1
				`
				exec := u.db.GetExecutor(tx)
				res, err := exec.ExecContext(ctx, query, time.Now().UTC(), l.JobID)
				if err != nil {
					return err
				}
				rows, _ := res.RowsAffected()
				if rows > 0 {
					u.logger.Warn("Job lease expired and max retry attempts reached; marked job as FAILED",
						"job_id", l.JobID,
						"attempt", l.Attempt,
						"max_attempts", u.retryConfig.MaxAttempts,
						"assigned_worker", l.AssignedWorker,
					)
				}
				return nil
			})
			if err != nil {
				u.logger.Error("Failed to mark expired job as FAILED", "job_id", l.JobID, "error", err)
			}
			continue
		}

		// Retries remaining: retry expired job via transactional outbox
		nextAttempt := l.Attempt + 1
		topic := kafka.CapabilityTopic(l.JobType)
		assignment := kafka.JobAssignmentMessage{
			JobID:      l.JobID,
			JobType:    l.JobType,
			Payload:    l.Payload,
			Attempt:    nextAttempt,
			AssignedAt: time.Now().UTC(),
		}
		if err := assignment.Validate(); err != nil {
			u.logger.Error("Constructed invalid assignment message during lease recovery", "job_id", l.JobID, "error", err)
			continue
		}

		assignmentBytes, err := json.Marshal(assignment)
		if err != nil {
			u.logger.Error("Failed to marshal assignment message during lease recovery", "job_id", l.JobID, "error", err)
			continue
		}

		// Ensure capability topic exists before outbox event
		if u.kafkaBrokers != "" {
			topicCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = kafka.EnsureTopics(topicCtx, u.kafkaBrokers, []string{topic}, kafka.TopicConfig{
				NumPartitions:     3,
				ReplicationFactor: 1,
			})
			cancel()
		}

		recoverNow := time.Now().UTC()
		err = u.db.ExecTx(ctx, func(tx *sql.Tx) error {
			// Conditionally update job for next attempt only if still ASSIGNED with expired lease
			query := `
				UPDATE jobs
				SET status = 'ASSIGNED', attempt = $1, assigned_worker = NULL, worker_id = NULL,
				    attempt_started_at = NULL, lease_expiry = NULL, updated_at = $2
				WHERE job_id = $3 AND status = 'ASSIGNED' AND lease_expiry IS NOT NULL AND lease_expiry < $2
			`
			exec := u.db.GetExecutor(tx)
			res, err := exec.ExecContext(ctx, query, nextAttempt, recoverNow, l.JobID)
			if err != nil {
				return fmt.Errorf("failed to update job state for recovery retry: %w", err)
			}
			rows, _ := res.RowsAffected()
			if rows == 0 {
				// Concurrently claimed, completed, or recovered
				return nil
			}

			// Insert outbox event in the SAME transaction
			if u.outboxRepo != nil {
				if err := u.outboxRepo.CreateEvent(ctx, tx, "job", l.JobID, topic, assignmentBytes); err != nil {
					return fmt.Errorf("failed to create outbox event for recovery retry: %w", err)
				}
			}
			return nil
		})
		if err != nil {
			u.logger.Error("Failed to recover expired job lease", "job_id", l.JobID, "error", err)
		} else {
			u.logger.Info("Successfully recovered expired job lease; re-dispatched via outbox",
				"job_id", l.JobID,
				"previous_attempt", l.Attempt,
				"next_attempt", nextAttempt,
				"topic", topic,
			)
		}
	}

	return nil
}
