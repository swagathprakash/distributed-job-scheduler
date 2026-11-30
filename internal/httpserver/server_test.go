package httpserver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

type mockDB struct {
	pingErr error
}

func (m *mockDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return nil, nil
}
func (m *mockDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return nil, nil
}
func (m *mockDB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return nil
}
func (m *mockDB) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return nil, nil
}
func (m *mockDB) GetExecutor(tx *sql.Tx) db.DBExecutor {
	return m
}
func (m *mockDB) Ping(ctx context.Context) error {
	return m.pingErr
}
func (m *mockDB) ExecTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return nil
}
func (m *mockDB) Close() error {
	return nil
}
func (m *mockDB) Stats() sql.DBStats {
	return sql.DBStats{
		OpenConnections: 5,
		InUse:           2,
		Idle:            3,
	}
}

func TestHandleStatus_HealthyDB_KafkaDown(t *testing.T) {
	reg := worker_registry.NewRegistry()
	reg.RegisterWorker(worker_registry.WorkerInfo{
		WorkerID:     "worker-1",
		Hostname:     "worker-host-1",
		Capabilities: []string{"video_processing"},
		Concurrency:  2,
		Status:       "READY",
	})

	cfg := &config.SchedulerConfig{
		GRPCPort:           50051,
		HTTPPort:           8081,
		KafkaBrokers:       "127.0.0.1:59999", // Unreachable port for test
		JobSubmissionTopic: "job-submissions",
		JobResultTopic:     "job-results",
		Retry: config.RetryConfig{
			Enabled:        true,
			MaxJobAttempts: 3,
		},
		Outbox: config.OutboxConfig{MaxRetries: 5},
	}

	mockDatabase := &mockDB{pingErr: nil}
	server := &httpServer{
		port:      8081,
		db:        mockDatabase,
		brokers:   cfg.KafkaBrokers,
		registry:  reg,
		cfg:       cfg,
		logger:    logger.New(logger.Config{Level: "error", Format: "text"}),
		startTime: time.Now().UTC().Add(-10 * time.Minute),
	}

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rr := httptest.NewRecorder()

	server.handleStatus(rr, req)

	// Kafka is unreachable on 127.0.0.1:59999, so overall status should be "degraded" and HTTP 503
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP status 503, got %d", rr.Code)
	}

	var resp StatusResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to parse JSON response: %v", err)
	}

	if resp.Service != "scheduler" {
		t.Errorf("expected service 'scheduler', got %s", resp.Service)
	}
	if resp.Status != "degraded" {
		t.Errorf("expected status 'degraded', got %s", resp.Status)
	}
	if resp.Database.Status != "healthy" {
		t.Errorf("expected DB status 'healthy', got %s", resp.Database.Status)
	}
	if resp.Database.OpenConnections != 5 {
		t.Errorf("expected DB OpenConnections 5, got %d", resp.Database.OpenConnections)
	}
	if resp.Kafka.Status != "unhealthy" {
		t.Errorf("expected Kafka status 'unhealthy', got %s", resp.Kafka.Status)
	}
	if resp.Workers.ActiveCount != 1 {
		t.Errorf("expected 1 active worker, got %d", resp.Workers.ActiveCount)
	}
	if resp.Configuration.HTTPPort != 8081 {
		t.Errorf("expected HTTPPort 8081, got %d", resp.Configuration.HTTPPort)
	}
	if resp.AWSFreeTier.Status != "unavailable" {
		t.Errorf("expected AWSFreeTier status 'unavailable', got %s", resp.AWSFreeTier.Status)
	}
}

func TestHandleStatus_BothUnhealthy(t *testing.T) {
	reg := worker_registry.NewRegistry()
	cfg := &config.SchedulerConfig{
		GRPCPort:           50051,
		HTTPPort:           8081,
		KafkaBrokers:       "127.0.0.1:59999",
		JobSubmissionTopic: "job-submissions",
		JobResultTopic:     "job-results",
	}

	mockDatabase := &mockDB{pingErr: errors.New("connection refused")}
	server := &httpServer{
		port:      8081,
		db:        mockDatabase,
		brokers:   cfg.KafkaBrokers,
		registry:  reg,
		cfg:       cfg,
		logger:    logger.New(logger.Config{Level: "error", Format: "text"}),
		startTime: time.Now().UTC(),
	}

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rr := httptest.NewRecorder()

	server.handleStatus(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP status 503, got %d", rr.Code)
	}

	var resp StatusResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to parse JSON response: %v", err)
	}

	if resp.Status != "unhealthy" {
		t.Errorf("expected overall status 'unhealthy', got %s", resp.Status)
	}
	if resp.Database.Status != "unhealthy" {
		t.Errorf("expected DB status 'unhealthy', got %s", resp.Database.Status)
	}
	if resp.Database.Error == "" {
		t.Errorf("expected non-empty DB error message")
	}
}
