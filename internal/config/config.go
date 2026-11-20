package config

import (
	"os"
	"strconv"
)

// SchedulerConfig holds configuration settings for the scheduler service.
type SchedulerConfig struct {
	GRPCPort              int
	HTTPPort              int
	KafkaBrokers          string
	JobSubmissionTopic    string
	JobSubmissionDLQTopic string
	JobResultTopic        string
	JobResultDLQTopic     string
	DatabaseURL           string
	LogLevel              string
	LogFormat             string
	RetryEnabled          bool
	MaxRetryAttempts      int
	OutboxMaxRetries      int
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

// LoadSchedulerConfig loads scheduler configuration from environment variables with defaults.
func LoadSchedulerConfig() *SchedulerConfig {
	return &SchedulerConfig{
		GRPCPort:              getEnvAsInt("SCHEDULER_GRPC_PORT", 50051),
		HTTPPort:              getEnvAsInt("SCHEDULER_HTTP_PORT", 8081),
		KafkaBrokers:          getEnv("KAFKA_BROKERS", "localhost:9092"),
		JobSubmissionTopic:    getEnv("JOB_SUBMISSION_TOPIC", "job-submissions"),
		JobSubmissionDLQTopic: getEnv("JOB_SUBMISSION_DLQ_TOPIC", "job-submissions-dlq"),
		JobResultTopic:        getEnv("JOB_RESULT_TOPIC", "job-results"),
		JobResultDLQTopic:     getEnv("JOB_RESULT_DLQ_TOPIC", "job-results-dlq"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable"),
		LogLevel:              getEnv("LOG_LEVEL", "info"),
		LogFormat:             getEnv("LOG_FORMAT", "text"),
		RetryEnabled:          getEnvAsBool("RETRY_ENABLED", true),
		MaxRetryAttempts:      getEnvAsInt("MAX_RETRY_ATTEMPTS", 3),
		OutboxMaxRetries:      getEnvAsInt("OUTBOX_MAX_RETRIES", 5),
	}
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
