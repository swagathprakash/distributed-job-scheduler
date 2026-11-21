package recovery

import (
	"context"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// PendingDispatchConfig holds configuration for pending job reconciliation.
type PendingDispatchConfig struct {
	SchedulerUseCase usecase.SchedulerUseCase
	CheckInterval    time.Duration
	Logger           logger.Logger
}

// PendingDispatch periodically dispatches jobs stuck in PENDING.
type PendingDispatch struct {
	schedulerUseCase usecase.SchedulerUseCase
	checkInterval    time.Duration
	logger           logger.Logger
}

// NewPendingDispatch creates a new PendingDispatch instance.
func NewPendingDispatch(cfg PendingDispatchConfig) *PendingDispatch {
	checkInterval := cfg.CheckInterval
	if checkInterval <= 0 {
		checkInterval = 5 * time.Second
	}
	return &PendingDispatch{
		schedulerUseCase: cfg.SchedulerUseCase,
		checkInterval:    checkInterval,
		logger:           cfg.Logger,
	}
}

// Start runs the pending dispatch loop until ctx is canceled.
func (p *PendingDispatch) Start(ctx context.Context) {
	p.logger.Info("Starting pending job dispatch background service", "check_interval", p.checkInterval)
	ticker := time.NewTicker(p.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("Pending job dispatch background service stopped")
			return
		case <-ticker.C:
			p.dispatchOnce(ctx)
		}
	}
}

func (p *PendingDispatch) dispatchOnce(ctx context.Context) {
	dispatchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := p.schedulerUseCase.DispatchPendingJobs(dispatchCtx); err != nil {
		p.logger.Error("Error executing pending job dispatch cycle", "error", err)
	}
}
