package reaper

import (
	"context"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// ReaperConfig holds configuration parameters for the background worker reaper.
type ReaperConfig struct {
	SchedulerUseCase usecase.SchedulerUseCase
	CheckInterval    time.Duration // Default: 5s
	StaleTimeout     time.Duration // Default: 15s
	Logger           logger.Logger
}

// Reaper periodically scans the worker registry and reaps dead/stale workers.
type Reaper struct {
	schedulerUseCase usecase.SchedulerUseCase
	checkInterval    time.Duration
	staleTimeout     time.Duration
	logger           logger.Logger
}

// New creates a new Reaper instance.
func New(cfg ReaperConfig) *Reaper {
	checkInterval := cfg.CheckInterval
	if checkInterval <= 0 {
		checkInterval = 5 * time.Second
	}
	staleTimeout := cfg.StaleTimeout
	if staleTimeout <= 0 {
		staleTimeout = 15 * time.Second
	}

	return &Reaper{
		schedulerUseCase: cfg.SchedulerUseCase,
		checkInterval:    checkInterval,
		staleTimeout:     staleTimeout,
		logger:           cfg.Logger,
	}
}

// Start runs the reaper ticker loop until ctx is canceled.
func (r *Reaper) Start(ctx context.Context) {
	r.logger.Info("Starting worker reaper background service",
		"check_interval", r.checkInterval,
		"stale_timeout", r.staleTimeout,
	)

	ticker := time.NewTicker(r.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("Worker reaper background service stopped")
			return
		case <-ticker.C:
			r.reapOnce(ctx)
		}
	}
}

func (r *Reaper) reapOnce(ctx context.Context) {
	reapCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if _, err := r.schedulerUseCase.ReapStaleWorkers(reapCtx, r.staleTimeout); err != nil {
		r.logger.Error("Error executing worker reap cycle", "error", err)
	}
}
