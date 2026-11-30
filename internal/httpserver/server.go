package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
	"github.com/swagathprakash/distributed-job-scheduler/ui"
)

// Server defines methods for the HTTP server lifecycle.
type Server interface {
	Start() error
	Stop(ctx context.Context) error
}

// Config holds configuration parameters for initializing the HTTP status server.
type Config struct {
	Port         int
	DB           db.DB
	KafkaBrokers string
	Registry     worker_registry.Registry
	OutboxRepo   repository.OutboxRepository
	Config       *config.SchedulerConfig
	Logger       logger.Logger
	StartTime    time.Time
}

type httpServer struct {
	server     *http.Server
	listener   net.Listener
	port       int
	db         db.DB
	brokers    string
	registry   worker_registry.Registry
	outboxRepo repository.OutboxRepository
	cfg        *config.SchedulerConfig
	logger     logger.Logger
	startTime  time.Time
}

// StatusResponse is the payload returned by the /status endpoint.
type StatusResponse struct {
	Service       string              `json:"service"`
	Status        string              `json:"status"` // "healthy", "degraded", "unhealthy"
	Version       string              `json:"version"`
	Uptime        string              `json:"uptime"`
	StartedAt     string              `json:"started_at"`
	Timestamp     string              `json:"timestamp"`
	Database      DatabaseStatus      `json:"database"`
	Kafka         KafkaStatus         `json:"kafka"`
	Workers       WorkersStatus       `json:"workers"`
	Outbox        OutboxStatus        `json:"outbox"`
	Configuration ConfigurationStatus `json:"configuration"`
	AWSFreeTier   AWSFreeTierStatus   `json:"aws_free_tier"`
}

// OutboxStatus reports stranded events exceeding max retry attempts for manual investigation.
type OutboxStatus struct {
	StrandedCount int                 `json:"stranded_count"`
	Stranded      []StrandedEventInfo `json:"stranded,omitempty"`
}

// StrandedEventInfo summarizes an outbox event that exceeded retry limits.
type StrandedEventInfo struct {
	ID          string `json:"id"`
	AggregateID string `json:"aggregate_id"`
	Topic       string `json:"topic"`
	RetryCount  int    `json:"retry_count"`
	LastError   string `json:"last_error,omitempty"`
}

// DatabaseStatus contains connection and health information for PostgreSQL.
type DatabaseStatus struct {
	Status          string  `json:"status"` // "healthy" or "unhealthy"
	LatencyMs       float64 `json:"latency_ms"`
	OpenConnections int     `json:"open_connections"`
	InUse           int     `json:"in_use"`
	Idle            int     `json:"idle"`
	Error           string  `json:"error,omitempty"`
}

// KafkaStatus contains reachability information for Kafka brokers.
type KafkaStatus struct {
	Status    string  `json:"status"` // "healthy" or "unhealthy"
	Brokers   string  `json:"brokers"`
	LatencyMs float64 `json:"latency_ms"`
	Error     string  `json:"error,omitempty"`
}

// WorkersStatus contains registered worker counts and metadata.
type WorkersStatus struct {
	ActiveCount int                          `json:"active_count"`
	Workers     []worker_registry.WorkerInfo `json:"workers"`
}

// ConfigurationStatus summarizes essential scheduler configurations.
type ConfigurationStatus struct {
	GRPCPort           int    `json:"grpc_port"`
	HTTPPort           int    `json:"http_port"`
	RetryEnabled       bool   `json:"retry_enabled"`
	MaxRetryAttempts   int    `json:"max_retry_attempts"`
	JobSubmissionTopic string `json:"job_submission_topic"`
	JobResultTopic     string `json:"job_result_topic"`
}

// AWSFreeTierStatus provides information regarding AWS Free Tier tracking.
type AWSFreeTierStatus struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

// New creates and configures a new HTTP Server for public status monitoring.
func New(cfg Config) (Server, error) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
	if err != nil {
		return nil, fmt.Errorf("failed to listen on HTTP port %d: %w", cfg.Port, err)
	}

	s := &httpServer{
		listener:   lis,
		port:       cfg.Port,
		db:         cfg.DB,
		brokers:    cfg.KafkaBrokers,
		registry:   cfg.Registry,
		outboxRepo: cfg.OutboxRepo,
		cfg:        cfg.Config,
		logger:     cfg.Logger,
		startTime:  cfg.StartTime,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/health", s.handleStatus)

	// Read-only web UI, mounted on the existing HTTP status server at /ui/.
	// All UI code lives in the separate ui package; the scheduler's domain
	// functionality is untouched.
	uiHandler, err := ui.New(ui.Config{
		DB:        cfg.DB,
		Registry:  cfg.Registry,
		Scheduler: cfg.Config,
		StatusURL: fmt.Sprintf("http://127.0.0.1:%d/status", cfg.Port),
		Logger:    cfg.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize UI: %w", err)
	}
	mux.Handle("/ui/", http.StripPrefix("/ui", uiHandler))
	mux.HandleFunc("/ui", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusTemporaryRedirect)
	})

	mux.HandleFunc("/", s.handleRoot)

	s.server = &http.Server{
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	return s, nil
}

// Start runs the HTTP server listener.
func (s *httpServer) Start() error {
	s.logger.Info("HTTP status server listening", "port", s.port)
	if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("HTTP status server failed: %w", err)
	}
	return nil
}

// Stop gracefully shuts down the HTTP server.
func (s *httpServer) Stop(ctx context.Context) error {
	s.logger.Info("Stopping HTTP status server gracefully...")
	return s.server.Shutdown(ctx)
}

func (s *httpServer) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	s.handleStatus(w, r)
}

func (s *httpServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	uptime := now.Sub(s.startTime).Truncate(time.Second)

	// 1. Check Database Status
	dbStart := time.Now()
	dbCtx, cancelDB := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancelDB()

	dbErr := s.db.Ping(dbCtx)
	dbLatency := float64(time.Since(dbStart).Microseconds()) / 1000.0

	dbStats := s.db.Stats()
	dbStatus := DatabaseStatus{
		Status:          "healthy",
		LatencyMs:       dbLatency,
		OpenConnections: dbStats.OpenConnections,
		InUse:           dbStats.InUse,
		Idle:            dbStats.Idle,
	}
	if dbErr != nil {
		dbStatus.Status = "unhealthy"
		dbStatus.Error = dbErr.Error()
	}

	// 2. Check Kafka Status
	kafkaStart := time.Now()
	kafkaCtx, cancelKafka := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancelKafka()

	kafkaErr := kafka.Ping(kafkaCtx, s.brokers)
	kafkaLatency := float64(time.Since(kafkaStart).Microseconds()) / 1000.0

	kafkaStatus := KafkaStatus{
		Status:    "healthy",
		Brokers:   s.brokers,
		LatencyMs: kafkaLatency,
	}
	if kafkaErr != nil {
		kafkaStatus.Status = "unhealthy"
		kafkaStatus.Error = kafkaErr.Error()
	}

	// 3. Workers Status
	workers := s.registry.ListWorkers()
	workersStatus := WorkersStatus{
		ActiveCount: len(workers),
		Workers:     workers,
	}

	// 4. Outbox Stranded Events Status
	outboxStatus := OutboxStatus{}
	if s.outboxRepo != nil {
		outboxCtx, cancelOutbox := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancelOutbox()
		maxRetries := 5
		if s.cfg != nil && s.cfg.Outbox.MaxRetries > 0 {
			maxRetries = s.cfg.Outbox.MaxRetries
		}
		if count, err := s.outboxRepo.CountStranded(outboxCtx, maxRetries); err == nil {
			outboxStatus.StrandedCount = count
			if count > 0 {
				if events, err := s.outboxRepo.FetchStranded(outboxCtx, maxRetries, 10); err == nil {
					for _, e := range events {
						lastErr := ""
						if e.LastError != nil {
							lastErr = *e.LastError
						}
						outboxStatus.Stranded = append(outboxStatus.Stranded, StrandedEventInfo{
							ID:          e.ID,
							AggregateID: e.AggregateID,
							Topic:       e.Topic,
							RetryCount:  e.RetryCount,
							LastError:   lastErr,
						})
					}
				}
			}
		}
	}

	// 5. Determine overall service status and HTTP response code
	overallStatus := "healthy"
	statusCode := http.StatusOK
	if dbErr != nil && kafkaErr != nil {
		overallStatus = "unhealthy"
		statusCode = http.StatusServiceUnavailable
	} else if dbErr != nil || kafkaErr != nil {
		overallStatus = "degraded"
		statusCode = http.StatusServiceUnavailable
	}

	resp := StatusResponse{
		Service:   "scheduler",
		Status:    overallStatus,
		Version:   "1.0.0",
		Uptime:    uptime.String(),
		StartedAt: s.startTime.Format(time.RFC3339),
		Timestamp: now.Format(time.RFC3339),
		Database:  dbStatus,
		Kafka:     kafkaStatus,
		Workers:   workersStatus,
		Outbox:    outboxStatus,
		Configuration: ConfigurationStatus{
			GRPCPort:           s.cfg.GRPCPort,
			HTTPPort:           s.cfg.HTTPPort,
			RetryEnabled:       s.cfg.Retry.Enabled,
			MaxRetryAttempts:   s.cfg.Retry.MaxJobAttempts,
			JobSubmissionTopic: s.cfg.JobSubmissionTopic,
			JobResultTopic:     s.cfg.JobResultTopic,
		},
		AWSFreeTier: AWSFreeTierStatus{
			Status:  "unavailable",
			Message: "AWS Free Tier API requires freetier:GetFreeTierUsage IAM permission (monitoring via AWS Console recommended)",
		},
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(resp)
}
