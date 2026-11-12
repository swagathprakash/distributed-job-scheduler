package resilience

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"time"
)

// RetryConfig holds parameters for exponential backoff retry execution.
type RetryConfig struct {
	MaxAttempts         int                  // Maximum attempts. If <= 0, retries indefinitely until ctx is canceled.
	InitialInterval     time.Duration        // Initial delay before first retry (default: 500ms).
	MaxInterval         time.Duration        // Maximum delay between retries (default: 30s).
	Multiplier          float64              // Backoff multiplier (default: 1.5).
	RandomizationFactor float64              // Jitter factor [0.0, 1.0] (default: 0.2 for +/- 20%).
	Retryable           func(err error) bool // Optional predicate. If false, stop retrying.
}

func (c RetryConfig) withDefaults() RetryConfig {
	cfg := c
	if cfg.InitialInterval <= 0 {
		cfg.InitialInterval = 500 * time.Millisecond
	}
	if cfg.MaxInterval <= 0 {
		cfg.MaxInterval = 30 * time.Second
	}
	if cfg.Multiplier <= 1.0 {
		cfg.Multiplier = 1.5
	}
	if cfg.RandomizationFactor < 0 || cfg.RandomizationFactor > 1.0 {
		cfg.RandomizationFactor = 0.2
	}
	return cfg
}

// ExponentialBackoff computes backoff intervals with jitter across retries.
type ExponentialBackoff struct {
	cfg             RetryConfig
	currentInterval time.Duration
	mu              sync.Mutex
}

// NewExponentialBackoff creates a new ExponentialBackoff instance.
func NewExponentialBackoff(cfg RetryConfig) *ExponentialBackoff {
	validCfg := cfg.withDefaults()
	return &ExponentialBackoff{
		cfg:             validCfg,
		currentInterval: validCfg.InitialInterval,
	}
}

// NextBackoff calculates the next backoff duration with jitter and updates internal state.
func (b *ExponentialBackoff) NextBackoff() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	current := b.currentInterval

	// Advance interval for the subsequent iteration
	next := time.Duration(float64(b.currentInterval) * b.cfg.Multiplier)
	if next > b.cfg.MaxInterval {
		next = b.cfg.MaxInterval
	}
	b.currentInterval = next

	// Apply randomization jitter: current +/- (current * RandomizationFactor * rand[-1, 1])
	if b.cfg.RandomizationFactor > 0 {
		delta := float64(current) * b.cfg.RandomizationFactor
		minInterval := float64(current) - delta
		maxInterval := float64(current) + delta
		jittered := minInterval + (rand.Float64() * (maxInterval - minInterval))
		if jittered > float64(b.cfg.MaxInterval) {
			jittered = float64(b.cfg.MaxInterval)
		}
		if jittered < float64(b.cfg.InitialInterval/2) {
			jittered = float64(b.cfg.InitialInterval / 2)
		}
		return time.Duration(jittered)
	}

	return current
}

// CurrentInterval returns the current unjittered interval.
func (b *ExponentialBackoff) CurrentInterval() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.currentInterval
}

// Reset resets backoff interval to initial value.
func (b *ExponentialBackoff) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.currentInterval = b.cfg.InitialInterval
}

// Sleep sleeps for duration d or returns early if context is canceled.
func (b *ExponentialBackoff) Sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// Retry executes the given operation with exponential backoff and jitter.
func Retry(ctx context.Context, cfg RetryConfig, op func(ctx context.Context) error) error {
	validCfg := cfg.withDefaults()
	backoff := NewExponentialBackoff(validCfg)

	var attempt int
	for {
		attempt++
		if err := ctx.Err(); err != nil {
			return err
		}

		err := op(ctx)
		if err == nil {
			return nil
		}

		// Don't retry if context is done or EOF
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
			return err
		}

		if validCfg.Retryable != nil && !validCfg.Retryable(err) {
			return err
		}

		if validCfg.MaxAttempts > 0 && attempt >= validCfg.MaxAttempts {
			return err
		}

		delay := backoff.NextBackoff()
		if sleepErr := backoff.Sleep(ctx, delay); sleepErr != nil {
			return sleepErr
		}
	}
}

// WithRetry wraps an operation function with retry logic.
func WithRetry(cfg RetryConfig, op func(ctx context.Context) error) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return Retry(ctx, cfg, op)
	}
}

// WithRetryResult wraps an operation returning (T, error) with retry logic.
func WithRetryResult[T any](cfg RetryConfig, op func(ctx context.Context) (T, error)) func(ctx context.Context) (T, error) {
	return func(ctx context.Context) (T, error) {
		var res T
		err := Retry(ctx, cfg, func(ctx context.Context) error {
			var opErr error
			res, opErr = op(ctx)
			return opErr
		})
		return res, err
	}
}
