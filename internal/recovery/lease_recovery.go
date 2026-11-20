package recovery

import (
	"context"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// Config holds configuration parameters for the background lease recovery service.
type Config struct {
	SchedulerUseCase usecase.SchedulerUseCase
	CheckInterval    time.Duration // Default: 5s
	Logger           logger.Logger
}

// LeaseRecovery periodically scans for expired job leases and recovers them via outbox retry or fails them.
type LeaseRecovery struct {
	schedulerUseCase usecase.SchedulerUseCase
	checkInterval    time.Duration
	logger           logger.Logger
}

// New creates a new LeaseRecovery instance.
func New(cfg Config) *LeaseRecovery {
	checkInterval := cfg.CheckInterval
	if checkInterval <= 0 {
		checkInterval = 5 * time.Second
	}

	return &LeaseRecovery{
		schedulerUseCase: cfg.SchedulerUseCase,
		checkInterval:    checkInterval,
		logger:           cfg.Logger,
	}
}

// Start runs the periodic lease recovery loop until ctx is canceled.
func (r *LeaseRecovery) Start(ctx context.Context) {
	r.logger.Info("Starting job lease recovery background service",
		"check_interval", r.checkInterval,
	)

	ticker := time.NewTicker(r.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("Job lease recovery background service stopped")
			return
		case <-ticker.C:
			r.recoverOnce(ctx)
		}
	}
}

func (r *LeaseRecovery) recoverOnce(ctx context.Context) {
	recoverCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := r.schedulerUseCase.RecoverExpiredLeases(recoverCtx); err != nil {
		r.logger.Error("Error executing periodic lease recovery cycle", "error", err)
	}
}
