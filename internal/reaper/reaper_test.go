package reaper_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/reaper"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

type mockReaperUseCase struct {
	mu          sync.Mutex
	reapCalls   int
	lastTimeout time.Duration
}

func (m *mockReaperUseCase) RegisterWorker(ctx context.Context, input usecase.RegisterWorkerInput) error {
	return nil
}

func (m *mockReaperUseCase) ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error {
	return nil
}

func (m *mockReaperUseCase) DispatchJob(ctx context.Context, input usecase.DispatchJobInput) (bool, error) {
	return true, nil
}

func (m *mockReaperUseCase) ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error {
	return nil
}

func (m *mockReaperUseCase) RecordHeartbeat(ctx context.Context, input usecase.HeartbeatInput) error {
	return nil
}

func (m *mockReaperUseCase) MarkWorkerDead(ctx context.Context, workerID string) error {
	return nil
}

func (m *mockReaperUseCase) ReapStaleWorkers(ctx context.Context, timeout time.Duration) ([]worker_registry.WorkerInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapCalls++
	m.lastTimeout = timeout
	return nil, nil
}

func (m *mockReaperUseCase) ClaimJob(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, int, time.Time, error) {
	return false, 0, time.Time{}, nil
}

func (m *mockReaperUseCase) RenewJobLease(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, time.Time, error) {
	return false, time.Time{}, nil
}

func (m *mockReaperUseCase) RecoverExpiredLeases(ctx context.Context) error {
	return nil
}

func (m *mockReaperUseCase) DispatchPendingJobs(ctx context.Context) error {
	return nil
}

func TestReaper_PeriodicCycle(t *testing.T) {
	mockUC := &mockReaperUseCase{}
	log := logger.New(logger.Config{Level: "error", Format: "text"})

	r := reaper.New(reaper.ReaperConfig{
		SchedulerUseCase: mockUC,
		CheckInterval:    20 * time.Millisecond,
		StaleTimeout:     15 * time.Second,
		Logger:           log,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go r.Start(ctx)

	// Wait for at least 2 ticks
	time.Sleep(60 * time.Millisecond)
	cancel()

	mockUC.mu.Lock()
	defer mockUC.mu.Unlock()

	if mockUC.reapCalls < 2 {
		t.Fatalf("expected at least 2 reap calls, got %d", mockUC.reapCalls)
	}
	if mockUC.lastTimeout != 15*time.Second {
		t.Errorf("expected stale timeout 15s, got %v", mockUC.lastTimeout)
	}
}
