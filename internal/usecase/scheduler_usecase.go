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

// RegisterWorkerInput holds the domain input parameters for registering a worker.
type RegisterWorkerInput struct {
	WorkerID     string
	Hostname     string
	Capabilities []string
	Concurrency  int
	Version      string
	Metadata     map[string]string
}

// SchedulerUseCase defines business logic operations for the scheduler.
type SchedulerUseCase interface {
	RegisterWorker(ctx context.Context, input RegisterWorkerInput) error
	ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error
	DispatchJob(ctx context.Context, job models.Job) error
	ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error
}

type schedulerUseCase struct {
	db             db.DB
	jobRepo        repository.JobRepository
	workerRepo     repository.WorkerRepository
	capabilityRepo repository.CapabilityRepository
	registry       worker_registry.Registry
	kafkaBrokers   string
	producer       kafka.Producer
	logger         logger.Logger
}

// UseCaseConfig holds dependencies for creating a SchedulerUseCase.
type UseCaseConfig struct {
	DB             db.DB
	JobRepo        repository.JobRepository
	WorkerRepo     repository.WorkerRepository
	CapabilityRepo repository.CapabilityRepository
	Registry       worker_registry.Registry
	KafkaBrokers   string
	Producer       kafka.Producer
	Logger         logger.Logger
}

// NewSchedulerUseCase creates a new SchedulerUseCase instance.
func NewSchedulerUseCase(cfg UseCaseConfig) SchedulerUseCase {
	producer := cfg.Producer
	if producer == nil && cfg.KafkaBrokers != "" {
		producer = kafka.NewProducer(cfg.KafkaBrokers)
	}

	return &schedulerUseCase{
		db:             cfg.DB,
		jobRepo:        cfg.JobRepo,
		workerRepo:     cfg.WorkerRepo,
		capabilityRepo: cfg.CapabilityRepo,
		registry:       cfg.Registry,
		kafkaBrokers:   cfg.KafkaBrokers,
		producer:       producer,
		logger:         cfg.Logger,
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

		if err := kafka.EnsureTopics(topicCtx, u.kafkaBrokers, capabilityTopics, kafka.TopicConfig{
			NumPartitions:     1,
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
		return fmt.Errorf("invalid job submission: %w", err)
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

	if err := u.jobRepo.CreateJob(ctx, nil, job); err != nil {
		u.logger.Error("Failed to persist job submission in DB", "job_id", msg.JobID, "error", err)
		return fmt.Errorf("failed to persist job: %w", err)
	}

	u.logger.Info("Job submission persisted successfully", "job_id", msg.JobID, "job_type", msg.JobType, "status", "PENDING")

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
// 4. Updates PostgreSQL state to ASSIGNED and increments attempt.
// 5. Publishes JobAssignmentMessage to Kafka capability topic.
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
			NumPartitions:     1,
			ReplicationFactor: 1,
		}); err != nil {
			u.logger.Warn("Failed to ensure Kafka topic before dispatch", "topic", topic, "error", err)
		}
	}

	nextAttempt := job.Attempt + 1
	assignedAt := time.Now().UTC()

	// Dual-write step 1: Update PostgreSQL state to ASSIGNED with incremented attempt
	if err := u.jobRepo.UpdateJobStatus(ctx, nil, job.JobID, "ASSIGNED", nextAttempt, nil); err != nil {
		u.logger.Error("Failed to update job state to ASSIGNED in database",
			"job_id", job.JobID,
			"attempt", nextAttempt,
			"error", err,
		)
		return fmt.Errorf("failed to update job status: %w", err)
	}

	u.logger.Info("Job state updated to ASSIGNED in PostgreSQL",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"attempt", nextAttempt,
		"status", "ASSIGNED",
	)

	// Dual-write step 2: Publish JobAssignmentMessage to Kafka capability topic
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

	if u.producer == nil {
		u.logger.Error("Kafka producer is not configured; cannot publish job assignment", "job_id", job.JobID)
		return errors.New("kafka producer is not initialized")
	}

	if err := u.producer.Publish(ctx, topic, job.JobID, assignment); err != nil {
		u.logger.Error("Failed to publish job assignment to Kafka capability topic",
			"job_id", job.JobID,
			"job_type", job.JobType,
			"topic", topic,
			"attempt", nextAttempt,
			"error", err,
		)
		return fmt.Errorf("failed to publish job assignment to %s: %w", topic, err)
	}

	u.logger.Info("Successfully dispatched job assignment to Kafka capability topic",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"topic", topic,
		"attempt", nextAttempt,
		"assigned_at", assignedAt,
	)

	return nil
}

// ProcessJobResult handles worker execution results:
// 1. Validates the result message contract.
// 2. Correlates the result with the stored job in PostgreSQL.
// 3. Updates job status to SUCCEEDED or FAILED with worker_id and execution attempt.
func (u *schedulerUseCase) ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error {
	if err := msg.Validate(); err != nil {
		return fmt.Errorf("invalid job result message: %w", err)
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
		return fmt.Errorf("job %s not found for result correlation", msg.JobID)
	}

	u.logger.Info("Correlated job result with stored job",
		"job_id", msg.JobID,
		"previous_status", existingJob.Status,
		"previous_attempt", existingJob.Attempt,
		"result_attempt", msg.Attempt,
		"new_status", msg.Status,
		"worker_id", msg.WorkerID,
	)

	// Update job state in PostgreSQL
	workerID := msg.WorkerID
	if err := u.jobRepo.UpdateJobStatus(ctx, nil, msg.JobID, msg.Status, msg.Attempt, &workerID); err != nil {
		u.logger.Error("Failed to update job status in DB from result",
			"job_id", msg.JobID,
			"status", msg.Status,
			"worker_id", workerID,
			"error", err,
		)
		return fmt.Errorf("failed to update job status: %w", err)
	}

	u.logger.Info("Successfully updated job state from worker result",
		"job_id", msg.JobID,
		"status", msg.Status,
		"worker_id", workerID,
		"attempt", msg.Attempt,
	)

	return nil
}
