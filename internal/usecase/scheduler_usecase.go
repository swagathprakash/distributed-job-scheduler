package usecase

import (
	"context"
	"database/sql"
	"encoding/json"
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
}

type schedulerUseCase struct {
	db             db.DB
	jobRepo        repository.JobRepository
	workerRepo     repository.WorkerRepository
	capabilityRepo repository.CapabilityRepository
	registry       worker_registry.Registry
	kafkaBrokers   string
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
	Logger         logger.Logger
}

// NewSchedulerUseCase creates a new SchedulerUseCase instance.
func NewSchedulerUseCase(cfg UseCaseConfig) SchedulerUseCase {
	return &schedulerUseCase{
		db:             cfg.DB,
		jobRepo:        cfg.JobRepo,
		workerRepo:     cfg.WorkerRepo,
		capabilityRepo: cfg.CapabilityRepo,
		registry:       cfg.Registry,
		kafkaBrokers:   cfg.KafkaBrokers,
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

// ProcessJobSubmission validates and persists an incoming job submission as PENDING.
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
	return nil
}
