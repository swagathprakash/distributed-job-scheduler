package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/go-playground/validator/v10"
)

// SchedulerConfig holds configuration settings for the scheduler service.
// Env vars carry deployment/secrets; config.json carries tunable operational behavior.
type SchedulerConfig struct {
	GRPCPort              int
	HTTPPort              int
	KafkaBrokers          string
	JobSubmissionTopic    string
	JobSubmissionDLQTopic string
	JobResultTopic        string
	JobResultDLQTopic     string
	JobStatusTopic        string
	DatabaseURL           string
	LogLevel              string
	LogFormat             string

	Retry          RetryConfig
	Outbox         OutboxConfig
	Recovery       RecoveryConfig
	CircuitBreaker CircuitBreakerConfig
	Timeouts       TimeoutConfig
}

type RetryConfig struct {
	Enabled                     bool
	MaxJobAttempts              int
	ProcessingMaxAttempts       int
	ProcessingInitialInterval   time.Duration
	ProcessingMaxInterval       time.Duration
	DLQPublishMaxAttempts       int
	DLQPublishInitialInterval   time.Duration
	DLQPublishMaxInterval       time.Duration
	KafkaPublishMaxAttempts     int
	KafkaPublishInitialInterval time.Duration
	KafkaPublishMaxInterval     time.Duration
	Presets                     RetryPresetsConfig
}

type RetryPreset struct {
	MaxAttempts         int
	InitialInterval     time.Duration
	MaxInterval         time.Duration
	Multiplier          float64
	RandomizationFactor float64
}

type RetryPresetsConfig struct {
	Quick            RetryPreset
	Commit           RetryPreset
	FetchBackoff     RetryPreset
	WorkerRegister   RetryPreset
	WorkerReRegister RetryPreset
}

type OutboxConfig struct {
	PollInterval   time.Duration
	BatchSize      int
	MaxRetries     int
	PublishTimeout time.Duration
	MarkTimeout    time.Duration
}

type RecoveryConfig struct {
	DispatchClaimTimeout    time.Duration
	WorkerLeaseDuration     time.Duration
	LeaseRecoveryInterval   time.Duration
	PendingDispatchInterval time.Duration
	ReaperInterval          time.Duration
	ReaperStaleTimeout      time.Duration
}

type CircuitBreakerConfig struct {
	KafkaFailureThreshold uint32
	KafkaSuccessThreshold uint32
	KafkaOpenTimeout      time.Duration
}

type TimeoutConfig struct {
	TopicInit       time.Duration
	StartupRecovery time.Duration
	Shutdown        time.Duration
}

type retryPresetFile struct {
	MaxAttempts         *int     `json:"max_attempts" validate:"required,gt=0"`
	InitialIntervalMS   *int     `json:"initial_interval_ms" validate:"required,gt=0"`
	MaxIntervalMS       *int     `json:"max_interval_ms" validate:"required,gt=0"`
	Multiplier          *float64 `json:"multiplier" validate:"required,gt=1"`
	RandomizationFactor *float64 `json:"randomization_factor" validate:"required,gte=0,lte=1"`
}

type retryPresetBackoffFile struct {
	MaxAttempts         *int     `json:"max_attempts" validate:"omitempty,gt=0"`
	InitialIntervalMS   *int     `json:"initial_interval_ms" validate:"required,gt=0"`
	MaxIntervalMS       *int     `json:"max_interval_ms" validate:"required,gt=0"`
	Multiplier          *float64 `json:"multiplier" validate:"required,gt=1"`
	RandomizationFactor *float64 `json:"randomization_factor" validate:"required,gte=0,lte=1"`
}

type schedulerFileConfig struct {
	Retry          *retryFileConfig          `json:"retry" validate:"required"`
	Outbox         *outboxFileConfig         `json:"outbox" validate:"required"`
	Recovery       *recoveryFileConfig       `json:"recovery" validate:"required"`
	CircuitBreaker *circuitBreakerFileConfig `json:"circuit_breaker" validate:"required"`
	Timeouts       *timeoutsFileConfig       `json:"timeouts" validate:"required"`
}

type retryFileConfig struct {
	Enabled                     *bool             `json:"enabled" validate:"required"`
	MaxJobAttempts              *int              `json:"max_job_attempts" validate:"required,gt=0"`
	ProcessingMaxAttempts       *int              `json:"processing_max_attempts" validate:"required,gt=0"`
	ProcessingInitialIntervalMS *int              `json:"processing_initial_interval_ms" validate:"required,gt=0"`
	ProcessingMaxIntervalMS     *int              `json:"processing_max_interval_ms" validate:"required,gt=0"`
	DLQPublishMaxAttempts       *int              `json:"dlq_publish_max_attempts" validate:"required,gt=0"`
	DLQPublishInitialIntervalMS *int              `json:"dlq_publish_initial_interval_ms" validate:"required,gt=0"`
	DLQPublishMaxIntervalMS     *int              `json:"dlq_publish_max_interval_ms" validate:"required,gt=0"`
	KafkaPublishMaxAttempts     *int              `json:"kafka_publish_max_attempts" validate:"required,gt=0"`
	KafkaPublishInitialMS       *int              `json:"kafka_publish_initial_interval_ms" validate:"required,gt=0"`
	KafkaPublishMaxMS           *int              `json:"kafka_publish_max_interval_ms" validate:"required,gt=0"`
	Presets                     *retryPresetsFile `json:"presets" validate:"required"`
}

type retryPresetsFile struct {
	Quick            *retryPresetFile        `json:"quick" validate:"required"`
	Commit           *retryPresetFile        `json:"commit" validate:"required"`
	FetchBackoff     *retryPresetBackoffFile `json:"fetch_backoff" validate:"required"`
	WorkerRegister   *retryPresetFile        `json:"worker_register" validate:"required"`
	WorkerReRegister *retryPresetFile        `json:"worker_reregister" validate:"required"`
}

type outboxFileConfig struct {
	PollIntervalMS   *int `json:"poll_interval_ms" validate:"required,gt=0"`
	BatchSize        *int `json:"batch_size" validate:"required,gt=0"`
	MaxRetries       *int `json:"max_retries" validate:"required,gt=0"`
	PublishTimeoutMS *int `json:"publish_timeout_ms" validate:"required,gt=0"`
	MarkTimeoutMS    *int `json:"mark_timeout_ms" validate:"required,gt=0"`
}

type recoveryFileConfig struct {
	DispatchClaimTimeoutSec   *int `json:"dispatch_claim_timeout_seconds" validate:"required,gt=0"`
	WorkerLeaseDurationSec    *int `json:"worker_lease_duration_seconds" validate:"required,gt=0"`
	LeaseRecoveryIntervalMS   *int `json:"lease_recovery_interval_ms" validate:"required,gt=0"`
	PendingDispatchIntervalMS *int `json:"pending_dispatch_interval_ms" validate:"required,gt=0"`
	ReaperIntervalMS          *int `json:"reaper_interval_ms" validate:"required,gt=0"`
	ReaperStaleTimeoutSec     *int `json:"reaper_stale_timeout_seconds" validate:"required,gt=0"`
}

type circuitBreakerFileConfig struct {
	KafkaFailureThreshold *uint32 `json:"kafka_failure_threshold" validate:"required,gt=0"`
	KafkaSuccessThreshold *uint32 `json:"kafka_success_threshold" validate:"required,gt=0"`
	KafkaOpenTimeoutMS    *int    `json:"kafka_open_timeout_ms" validate:"required,gt=0"`
}

type timeoutsFileConfig struct {
	TopicInitMS       *int `json:"topic_init_ms" validate:"required,gt=0"`
	StartupRecoveryMS *int `json:"startup_recovery_ms" validate:"required,gt=0"`
	ShutdownMS        *int `json:"shutdown_ms" validate:"required,gt=0"`
}

// WorkerConfig holds configuration settings for the worker service.
type WorkerConfig struct {
	WorkerID        string
	SchedulerTarget string
	KafkaBrokers    string
	JobResultTopic  string
	Capabilities    string
	Concurrency     int
	LogLevel        string
	LogFormat       string
}

// LoadSchedulerConfig loads scheduler configuration from environment variables and required config file.
// Env vars: deployment/secrets/connectivity. Config file: tunable operational behavior (required, strictly validated).
func LoadSchedulerConfig() (*SchedulerConfig, error) {
	cfg := &SchedulerConfig{
		GRPCPort:              getEnvAsInt("SCHEDULER_GRPC_PORT", 50051),
		HTTPPort:              getEnvAsInt("SCHEDULER_HTTP_PORT", 8081),
		KafkaBrokers:          getEnv("KAFKA_BROKERS", "localhost:9092"),
		JobSubmissionTopic:    getEnv("JOB_SUBMISSION_TOPIC", "job-submissions"),
		JobSubmissionDLQTopic: getEnv("JOB_SUBMISSION_DLQ_TOPIC", "job-submissions-dlq"),
		JobResultTopic:        getEnv("JOB_RESULT_TOPIC", "job-results"),
		JobResultDLQTopic:     getEnv("JOB_RESULT_DLQ_TOPIC", "job-results-dlq"),
		JobStatusTopic:        getEnv("JOB_STATUS_TOPIC", "job-status"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable"),
		LogLevel:              getEnv("LOG_LEVEL", "info"),
		LogFormat:             getEnv("LOG_FORMAT", "text"),
	}

	configPath := getEnv("SCHEDULER_CONFIG_PATH", "internal/config/config.json")
	if err := loadSchedulerFileConfig(cfg, configPath); err != nil {
		return nil, fmt.Errorf("load scheduler config %s: %w", configPath, err)
	}
	return cfg, nil
}

func parseRetryPreset(f *retryPresetFile) RetryPreset {
	return RetryPreset{
		MaxAttempts:         *f.MaxAttempts,
		InitialInterval:     time.Duration(*f.InitialIntervalMS) * time.Millisecond,
		MaxInterval:         time.Duration(*f.MaxIntervalMS) * time.Millisecond,
		Multiplier:          *f.Multiplier,
		RandomizationFactor: *f.RandomizationFactor,
	}
}

func parseRetryPresetBackoff(f *retryPresetBackoffFile) RetryPreset {
	p := RetryPreset{
		InitialInterval:     time.Duration(*f.InitialIntervalMS) * time.Millisecond,
		MaxInterval:         time.Duration(*f.MaxIntervalMS) * time.Millisecond,
		Multiplier:          *f.Multiplier,
		RandomizationFactor: *f.RandomizationFactor,
	}
	if f.MaxAttempts != nil {
		p.MaxAttempts = *f.MaxAttempts
	}
	return p
}

func loadSchedulerFileConfig(cfg *SchedulerConfig, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	var f schedulerFileConfig
	if err := json.Unmarshal(data, &f); err != nil {
		return err
	}

	validate := validator.New(validator.WithRequiredStructEnabled())
	if err := validate.Struct(f); err != nil {
		return fmt.Errorf("invalid scheduler config: %w", err)
	}

	r := f.Retry
	cfg.Retry = RetryConfig{
		Enabled:                     *r.Enabled,
		MaxJobAttempts:              *r.MaxJobAttempts,
		ProcessingMaxAttempts:       *r.ProcessingMaxAttempts,
		ProcessingInitialInterval:   time.Duration(*r.ProcessingInitialIntervalMS) * time.Millisecond,
		ProcessingMaxInterval:       time.Duration(*r.ProcessingMaxIntervalMS) * time.Millisecond,
		DLQPublishMaxAttempts:       *r.DLQPublishMaxAttempts,
		DLQPublishInitialInterval:   time.Duration(*r.DLQPublishInitialIntervalMS) * time.Millisecond,
		DLQPublishMaxInterval:       time.Duration(*r.DLQPublishMaxIntervalMS) * time.Millisecond,
		KafkaPublishMaxAttempts:     *r.KafkaPublishMaxAttempts,
		KafkaPublishInitialInterval: time.Duration(*r.KafkaPublishInitialMS) * time.Millisecond,
		KafkaPublishMaxInterval:     time.Duration(*r.KafkaPublishMaxMS) * time.Millisecond,
		Presets: RetryPresetsConfig{
			Quick:            parseRetryPreset(r.Presets.Quick),
			Commit:           parseRetryPreset(r.Presets.Commit),
			FetchBackoff:     parseRetryPresetBackoff(r.Presets.FetchBackoff),
			WorkerRegister:   parseRetryPreset(r.Presets.WorkerRegister),
			WorkerReRegister: parseRetryPreset(r.Presets.WorkerReRegister),
		},
	}

	o := f.Outbox
	cfg.Outbox = OutboxConfig{
		PollInterval:   time.Duration(*o.PollIntervalMS) * time.Millisecond,
		BatchSize:      *o.BatchSize,
		MaxRetries:     *o.MaxRetries,
		PublishTimeout: time.Duration(*o.PublishTimeoutMS) * time.Millisecond,
		MarkTimeout:    time.Duration(*o.MarkTimeoutMS) * time.Millisecond,
	}

	rec := f.Recovery
	cfg.Recovery = RecoveryConfig{
		DispatchClaimTimeout:    time.Duration(*rec.DispatchClaimTimeoutSec) * time.Second,
		WorkerLeaseDuration:     time.Duration(*rec.WorkerLeaseDurationSec) * time.Second,
		LeaseRecoveryInterval:   time.Duration(*rec.LeaseRecoveryIntervalMS) * time.Millisecond,
		PendingDispatchInterval: time.Duration(*rec.PendingDispatchIntervalMS) * time.Millisecond,
		ReaperInterval:          time.Duration(*rec.ReaperIntervalMS) * time.Millisecond,
		ReaperStaleTimeout:      time.Duration(*rec.ReaperStaleTimeoutSec) * time.Second,
	}

	cb := f.CircuitBreaker
	cfg.CircuitBreaker = CircuitBreakerConfig{
		KafkaFailureThreshold: *cb.KafkaFailureThreshold,
		KafkaSuccessThreshold: *cb.KafkaSuccessThreshold,
		KafkaOpenTimeout:      time.Duration(*cb.KafkaOpenTimeoutMS) * time.Millisecond,
	}

	t := f.Timeouts
	cfg.Timeouts = TimeoutConfig{
		TopicInit:       time.Duration(*t.TopicInitMS) * time.Millisecond,
		StartupRecovery: time.Duration(*t.StartupRecoveryMS) * time.Millisecond,
		Shutdown:        time.Duration(*t.ShutdownMS) * time.Millisecond,
	}

	return nil
}

// LoadWorkerConfig loads worker configuration from environment variables with defaults.
func LoadWorkerConfig() *WorkerConfig {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-default"
	}

	return &WorkerConfig{
		WorkerID:        getEnv("WORKER_ID", hostname),
		SchedulerTarget: getEnv("SCHEDULER_TARGET", "localhost:50051"),
		KafkaBrokers:    getEnv("KAFKA_BROKERS", "localhost:9092"),
		JobResultTopic:  getEnv("JOB_RESULT_TOPIC", "job-results"),
		Capabilities:    getEnv("WORKER_CAPABILITIES", "video_processing"),
		Concurrency:     getEnvAsInt("WORKER_CONCURRENCY", 2),
		LogLevel:        getEnv("LOG_LEVEL", "info"),
		LogFormat:       getEnv("LOG_FORMAT", "text"),
	}
}

func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return defaultVal
}

func getEnvAsInt(key string, defaultVal int) int {
	valStr := getEnv(key, "")
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}

func getEnvAsBool(key string, defaultVal bool) bool {
	valStr := getEnv(key, "")
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.ParseBool(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}
