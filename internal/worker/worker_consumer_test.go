package worker_test

import (
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker"
)

func TestConsumerManager_GetStatsInitial(t *testing.T) {
	log := logger.New(logger.Config{Level: "error", Format: "text"})
	cm := worker.NewConsumerManager(worker.ConsumerManagerConfig{
		WorkerID:              "worker-test",
		Capabilities:          []string{"test_cap"},
		Concurrency:           5,
		MockExecutionDuration: 10 * time.Millisecond,
		Logger:                log,
	})

	activeJobs, maxConc, currConc := cm.GetStats()
	if maxConc != 5 {
		t.Errorf("expected max concurrency 5, got %d", maxConc)
	}
	if currConc != 0 {
		t.Errorf("expected current concurrency 0, got %d", currConc)
	}
	if len(activeJobs) != 0 {
		t.Errorf("expected empty active jobs, got %v", activeJobs)
	}
}
