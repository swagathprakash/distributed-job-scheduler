package usecase

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

// ErrInvalidMessage indicates an unprocessable poison-pill or invalid message that should not be retried.
var ErrInvalidMessage = errors.New("invalid message")

func isPermanentDBError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "22P02", "23502", "23503", "23514":
			return true
		}
	}
	return false
}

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

// DispatchJobInput holds parameters for an atomic job dispatch/re-dispatch.
type DispatchJobInput struct {
	JobID             string
	JobType           string
	Payload           json.RawMessage
	ExpectedStatus    string
	ExpectedAttempt   int
	NextAttempt       int
	LeaseExpiryBefore *time.Time
}

// SchedulerUseCase defines business logic operations for the scheduler.
type SchedulerUseCase interface {
	RegisterWorker(ctx context.Context, input RegisterWorkerInput) error
	ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error
	DispatchJob(ctx context.Context, input DispatchJobInput) (bool, error)
	ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error
	RecordHeartbeat(ctx context.Context, input HeartbeatInput) error
	MarkWorkerDead(ctx context.Context, workerID string) error
	ReapStaleWorkers(ctx context.Context, timeout time.Duration) ([]worker_registry.WorkerInfo, error)
	ClaimJob(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (claimed bool, attempt int, leaseExpiry time.Time, err error)
	RenewJobLease(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (renewed bool, leaseExpiry time.Time, err error)
	RecoverExpiredLeases(ctx context.Context) error
	DispatchPendingJobs(ctx context.Context) error
}

// RetryConfig holds parameters for scheduler job retry behavior.
type RetryConfig struct {
	Enabled              bool
	MaxAttempts          int
	DispatchClaimTimeout time.Duration
}

type schedulerUseCase struct {
	db             db.DB
	jobRepo        repository.JobRepository
	workerRepo     repository.WorkerRepository
	capabilityRepo repository.CapabilityRepository
	outboxRepo     repository.OutboxRepository
	registry       worker_registry.Registry
	kafkaBrokers    string
	jobStatusTopic  string
	producer        kafka.Producer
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
	KafkaBrokers    string
	JobStatusTopic  string
	Producer        kafka.Producer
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
		kafkaBrokers:    cfg.KafkaBrokers,
		jobStatusTopic:  cfg.JobStatusTopic,
		producer:        producer,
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
		if isPermanentDBError(err) {
			return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
		}
		return fmt.Errorf("failed to persist job: %w", err)
	}

	if !created {
		// Job ID already exists in DB. Inspect existing job state to prevent duplicate dispatch.
		existing, err := u.jobRepo.GetJobByID(ctx, msg.JobID)
		if err != nil {
			if isPermanentDBError(err) {
				return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
			}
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
	dispatched, err := u.DispatchJob(ctx, DispatchJobInput{
		JobID:           job.JobID,
		JobType:         job.JobType,
		Payload:         job.Payload,
		ExpectedStatus:  "PENDING",
		ExpectedAttempt: job.Attempt,
		NextAttempt:     job.Attempt + 1,
	})
	if err != nil {
		u.logger.Error("Failed to dispatch job", "job_id", msg.JobID, "job_type", msg.JobType, "error", err)
		return fmt.Errorf("failed to dispatch job: %w", err)
	}
	if !dispatched {
		u.logger.Info("Job dispatch skipped because job was not in PENDING state", "job_id", msg.JobID)
	}

	return nil
}

func (u *schedulerUseCase) ensureCapabilityTopic(ctx context.Context, topic string) {
	if u.kafkaBrokers == "" {
		return
	}
	topicCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := kafka.EnsureTopics(topicCtx, u.kafkaBrokers, []string{topic}, kafka.TopicConfig{
		NumPartitions:     3,
		ReplicationFactor: 1,
	}); err != nil {
		u.logger.Warn("Failed to ensure Kafka topic before dispatch", "topic", topic, "error", err)
	}
}

func (u *schedulerUseCase) logCapabilityAvailability(jobID, jobType, topic string) {
	workers := u.registry.GetWorkersByCapability(jobType)
	if len(workers) == 0 {
		u.logger.Warn("Dispatching job with no active registered workers for capability",
			"job_id", jobID,
			"job_type", jobType,
			"topic", topic,
		)
		return
	}
	u.logger.Info("Active workers available for job capability",
		"job_id", jobID,
		"job_type", jobType,
		"topic", topic,
		"active_workers", len(workers),
	)
}

// DispatchJob atomically transitions a job to DISPATCHED for the given attempt and
// inserts an outbox assignment event in the same transaction. DISPATCHED means the assignment was
// published/queued for workers to claim; a dispatch claim lease allows recovery if no worker claims it.
func (u *schedulerUseCase) DispatchJob(ctx context.Context, input DispatchJobInput) (bool, error) {
	topic := kafka.CapabilityTopic(input.JobType)
	u.logCapabilityAvailability(input.JobID, input.JobType, topic)
	u.ensureCapabilityTopic(ctx, topic)

	assignment := kafka.JobAssignmentMessage{
		JobID:      input.JobID,
		JobType:    input.JobType,
		Payload:    input.Payload,
		Attempt:    input.NextAttempt,
		AssignedAt: time.Now().UTC(),
	}
	if err := assignment.Validate(); err != nil {
		return false, fmt.Errorf("invalid assignment message: %w", err)
	}
	assignmentBytes, err := json.Marshal(assignment)
	if err != nil {
		return false, fmt.Errorf("failed to marshal assignment for outbox: %w", err)
	}

	dispatchClaimTimeout := u.retryConfig.DispatchClaimTimeout
	if dispatchClaimTimeout <= 0 {
		dispatchClaimTimeout = 30 * time.Second
	}
	dispatchLeaseExpiry := time.Now().UTC().Add(dispatchClaimTimeout)

	var dispatched bool
	err = u.db.ExecTx(ctx, func(tx *sql.Tx) error {
		updated, err := u.jobRepo.UpdateJobStatus(ctx, tx, input.JobID, input.ExpectedStatus, input.ExpectedAttempt, "DISPATCHED", input.NextAttempt, nil, &dispatchLeaseExpiry, input.LeaseExpiryBefore)
		if err != nil {
			return fmt.Errorf("failed to update job status to DISPATCHED: %w", err)
		}
		if !updated {
			return nil
		}
		if u.outboxRepo != nil {
			if err := u.outboxRepo.CreateEvent(ctx, tx, "job", input.JobID, topic, assignmentBytes); err != nil {
				return fmt.Errorf("failed to insert outbox event: %w", err)
			}
		}
		dispatched = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return dispatched, nil
}

// ProcessJobResult handles worker execution results:
// 1. Validates the result message contract.
// 2. Correlates the result with the stored job in PostgreSQL.
// 3. Handles successful execution or failed-job transition with retry logic:
//   - If SUCCEEDED: updates PROCESSING job to SUCCEEDED.
//   - If FAILED and retry is enabled and attempt < MaxAttempts: atomically moves PROCESSING -> DISPATCHED(next attempt) and inserts outbox event.
//   - If FAILED and retry is disabled or attempt >= MaxAttempts: marks PROCESSING job as terminal FAILED.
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
		if isPermanentDBError(err) {
			return fmt.Errorf("%w: %v", ErrInvalidMessage, err)
		}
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

	// Only process results for the current attempt of a PROCESSING job.
	// Reject older, newer, or mismatched-attempt results to prevent state corruption.
	if msg.Attempt != existingJob.Attempt {
		u.logger.Warn("Ignoring result for non-current attempt",
			"job_id", msg.JobID,
			"result_attempt", msg.Attempt,
			"current_attempt", existingJob.Attempt,
			"job_status", existingJob.Status,
		)
		return nil
	}

	if existingJob.Status != "PROCESSING" {
		u.logger.Warn("Ignoring result for job not in PROCESSING state",
			"job_id", msg.JobID,
			"job_status", existingJob.Status,
			"result_status", msg.Status,
			"result_attempt", msg.Attempt,
		)
		return nil
	}

	if existingJob.AssignedWorker == nil || *existingJob.AssignedWorker != msg.WorkerID {
		u.logger.Warn("Ignoring result from worker that does not own the job lease",
			"job_id", msg.JobID,
			"assigned_worker", existingJob.AssignedWorker,
			"result_worker_id", msg.WorkerID,
		)
		return nil
	}

	workerID := msg.WorkerID

	// Handle successful execution
	if msg.Status == "SUCCEEDED" {
		updated, err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, "PROCESSING", msg.Attempt, "SUCCEEDED", msg.Attempt, &workerID, nil, nil)
		if err != nil {
			u.logger.Error("Failed to update job status to SUCCEEDED in DB",
				"job_id", msg.JobID,
				"worker_id", workerID,
				"error", err,
			)
			return fmt.Errorf("failed to update job status: %w", err)
		}
		if !updated {
			u.logger.Warn("Job state changed before SUCCEEDED update; ignoring duplicate/stale result",
				"job_id", msg.JobID,
				"attempt", msg.Attempt,
				"worker_id", workerID,
			)
			return nil
		}

		u.logger.Info("Successfully marked job as SUCCEEDED in PostgreSQL",
			"job_id", msg.JobID,
			"status", "SUCCEEDED",
			"worker_id", workerID,
			"attempt", msg.Attempt,
		)
		if u.producer != nil && u.jobStatusTopic != "" {
			statusMsg := kafka.JobStatusMessage{
				JobID:     msg.JobID,
				VideoID:   videoIDFromPayload(existingJob.Payload),
				Status:    "SUCCEEDED",
				WorkerID:  workerID,
				Attempt:   msg.Attempt,
				UpdatedAt: time.Now().UTC(),
			}
			if err := u.producer.Publish(ctx, u.jobStatusTopic, msg.JobID, statusMsg); err != nil {
				u.logger.Warn("Failed to publish job status update", "job_id", msg.JobID, "error", err)
			}
		}
		return nil
	}

	// Handle FAILED execution: evaluate retry policy
	canRetry := u.retryConfig.Enabled && (msg.Attempt < u.retryConfig.MaxAttempts)

	if !canRetry {
		// Retries disabled or max attempts reached -> terminal failure
		updated, err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, "PROCESSING", msg.Attempt, "FAILED", msg.Attempt, &workerID, nil, nil)
		if err != nil {
			u.logger.Error("Failed to update job status to FAILED in DB",
				"job_id", msg.JobID,
				"worker_id", workerID,
				"error", err,
			)
			return fmt.Errorf("failed to update job status: %w", err)
		}
		if !updated {
			u.logger.Warn("Job state changed before FAILED update; ignoring duplicate/stale result",
				"job_id", msg.JobID,
				"attempt", msg.Attempt,
				"worker_id", workerID,
			)
			return nil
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
		if u.producer != nil && u.jobStatusTopic != "" {
			statusMsg := kafka.JobStatusMessage{
				JobID:     msg.JobID,
				VideoID:   videoIDFromPayload(existingJob.Payload),
				Status:    "FAILED",
				WorkerID:  workerID,
				Attempt:   msg.Attempt,
				UpdatedAt: time.Now().UTC(),
			}
			if err := u.producer.Publish(ctx, u.jobStatusTopic, msg.JobID, statusMsg); err != nil {
				u.logger.Warn("Failed to publish job status update", "job_id", msg.JobID, "error", err)
			}
		}
		return nil
	}

	// Retry is eligible: atomically move PROCESSING(current attempt) -> DISPATCHED(next attempt)
	// and insert the outbox event in the same transaction.

	retried, err := u.DispatchJob(ctx, DispatchJobInput{
		JobID:           msg.JobID,
		JobType:         msg.JobType,
		Payload:         existingJob.Payload,
		ExpectedStatus:  "PROCESSING",
		ExpectedAttempt: msg.Attempt,
		NextAttempt:     msg.Attempt + 1,
	})
	if err != nil {
		u.logger.Error("Atomic retry dispatch transaction failed",
			"job_id", msg.JobID,
			"attempt", msg.Attempt,
			"next_attempt", msg.Attempt+1,
			"error", err,
		)
		return fmt.Errorf("failed to atomically retry job %s: %w", msg.JobID, err)
	}
	if !retried {
		u.logger.Warn("Job state changed before retry dispatch; ignoring duplicate/stale failed result",
			"job_id", msg.JobID,
			"attempt", msg.Attempt,
		)
		return nil
	}

	u.logger.Info("Successfully re-dispatched failed job for retry",
		"job_id", msg.JobID,
		"job_type", msg.JobType,
		"attempt", msg.Attempt+1,
		"max_attempts", u.retryConfig.MaxAttempts,
		"last_worker_id", workerID,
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
// It does not requeue jobs; PROCESSING jobs recover via lease expiry.
func (u *schedulerUseCase) MarkWorkerDead(ctx context.Context, workerID string) error {
	u.registry.RemoveWorker(workerID)

	if err := u.workerRepo.UpdateWorkerStatus(ctx, nil, workerID, "DEAD"); err != nil {
		u.logger.Error("Failed to mark worker as DEAD in database", "worker_id", workerID, "error", err)
		return fmt.Errorf("failed to mark worker as DEAD: %w", err)
	}

	u.logger.Warn("Worker marked dead upon disconnect; processing jobs will recover via lease expiry", "worker_id", workerID)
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
		if u.producer != nil && u.jobStatusTopic != "" {
			if job, err := u.jobRepo.GetJobByID(ctx, jobID); err == nil && job != nil {
				statusMsg := kafka.JobStatusMessage{
					JobID:     jobID,
					VideoID:   videoIDFromPayload(job.Payload),
					Status:    "PROCESSING",
					WorkerID:  workerID,
					Attempt:   attempt,
					UpdatedAt: time.Now().UTC(),
				}
				if err := u.producer.Publish(ctx, u.jobStatusTopic, jobID, statusMsg); err != nil {
					u.logger.Warn("Failed to publish job status update", "job_id", jobID, "error", err)
				}
			}
		}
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

// DispatchPendingJobs reconciles jobs stuck in PENDING by dispatching them through the normal
// conditional DispatchJob path. DispatchJob's PENDING/attempt guard makes this idempotent.
func (u *schedulerUseCase) DispatchPendingJobs(ctx context.Context) error {
	jobs, err := u.jobRepo.FetchPendingJobs(ctx, 50)
	if err != nil {
		return fmt.Errorf("failed to fetch pending jobs: %w", err)
	}

	for _, job := range jobs {
		dispatched, err := u.DispatchJob(ctx, DispatchJobInput{
			JobID:           job.JobID,
			JobType:         job.JobType,
			Payload:         job.Payload,
			ExpectedStatus:  "PENDING",
			ExpectedAttempt: job.Attempt,
			NextAttempt:     job.Attempt + 1,
		})
		if err != nil {
			u.logger.Error("Failed to dispatch pending job during reconciliation",
				"job_id", job.JobID,
				"job_type", job.JobType,
				"attempt", job.Attempt,
				"error", err,
			)
			continue
		}
		if dispatched {
			u.logger.Info("Reconciled pending job via dispatch",
				"job_id", job.JobID,
				"job_type", job.JobType,
				"attempt", job.Attempt+1,
			)
		}
	}

	return nil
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
		expiredBefore := now
		canRetry := u.retryConfig.Enabled && l.Attempt < u.retryConfig.MaxAttempts
		if !canRetry {
			updated, err := u.jobRepo.UpdateJobStatus(ctx, nil, l.JobID, l.Status, l.Attempt, "FAILED", l.Attempt, nil, nil, &expiredBefore)
			if err != nil {
				u.logger.Error("Failed to mark expired leased job as FAILED", "job_id", l.JobID, "status", l.Status, "error", err)
				continue
			}
			if updated {
				reason := "max retry attempts reached"
				if !u.retryConfig.Enabled {
					reason = "retries disabled"
				}
				u.logger.Warn("Job lease expired; marked job as FAILED",
					"job_id", l.JobID,
					"status", l.Status,
					"attempt", l.Attempt,
					"max_attempts", u.retryConfig.MaxAttempts,
					"reason", reason,
					"assigned_worker", l.AssignedWorker,
				)
			}
			continue
		}

		topic := kafka.CapabilityTopic(l.JobType)
		dispatched, err := u.DispatchJob(ctx, DispatchJobInput{
			JobID:             l.JobID,
			JobType:           l.JobType,
			Payload:           l.Payload,
			ExpectedStatus:    l.Status,
			ExpectedAttempt:   l.Attempt,
			NextAttempt:       l.Attempt + 1,
			LeaseExpiryBefore: &expiredBefore,
		})
		if err != nil {
			u.logger.Error("Failed to recover expired job lease", "job_id", l.JobID, "status", l.Status, "error", err)
			continue
		}
		if dispatched {
			u.logger.Info("Successfully recovered expired job lease; re-dispatched via outbox",
				"job_id", l.JobID,
				"previous_status", l.Status,
				"previous_attempt", l.Attempt,
				"next_attempt", l.Attempt+1,
				"topic", topic,
			)
		}
	}

	return nil
}

// videoIDFromPayload extracts the uploader video_id from a scheduler job payload.
func videoIDFromPayload(payload json.RawMessage) string {
	var p struct {
		VideoID string `json:"video_id"`
	}
	_ = json.Unmarshal(payload, &p)
	return p.VideoID
}
