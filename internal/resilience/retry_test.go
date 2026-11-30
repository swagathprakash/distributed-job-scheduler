package resilience_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

func init() {
	resilience.ConfigurePresets(resilience.PresetConfig{
		Quick:            resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		Commit:           resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		FetchBackoff:     resilience.RetryConfig{InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 1.5, RandomizationFactor: 0.1},
		WorkerRegister:   resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		WorkerReRegister: resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
	})
}

func TestExponentialBackoff_GrowthAndReset(t *testing.T) {
	bo := resilience.NewExponentialBackoff(resilience.RetryConfig{
		InitialInterval:     10 * time.Millisecond,
		MaxInterval:         100 * time.Millisecond,
		Multiplier:          2.0,
		RandomizationFactor: 0.0, // disable jitter for deterministic math
	})

	d1 := bo.NextBackoff()
	if d1 != 10*time.Millisecond {
		t.Errorf("expected 10ms, got %v", d1)
	}

	d2 := bo.NextBackoff()
	if d2 != 20*time.Millisecond {
		t.Errorf("expected 20ms, got %v", d2)
	}

	d3 := bo.NextBackoff()
	if d3 != 40*time.Millisecond {
		t.Errorf("expected 40ms, got %v", d3)
	}

	bo.Reset()
	dReset := bo.NextBackoff()
	if dReset != 10*time.Millisecond {
		t.Errorf("expected 10ms after reset, got %v", dReset)
	}
}

func TestRetry_SucceedsAfterRetries(t *testing.T) {
	var attempts int
	cfg := resilience.RetryConfig{
		MaxAttempts:     4,
		InitialInterval: 5 * time.Millisecond,
		MaxInterval:     20 * time.Millisecond,
		Multiplier:      1.5,
	}

	err := resilience.Retry(context.Background(), cfg, func(ctx context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("temporary error")
		}
		return nil
	})

	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}

func TestRetry_ExhaustsMaxAttempts(t *testing.T) {
	var attempts int
	cfg := resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 5 * time.Millisecond,
		MaxInterval:     15 * time.Millisecond,
		Multiplier:      2.0,
	}

	expectedErr := errors.New("permanent failure")
	err := resilience.Retry(context.Background(), cfg, func(ctx context.Context) error {
		attempts++
		return expectedErr
	})

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}

func TestWithRetry_Wrapper(t *testing.T) {
	var attempts int
	cfg := resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 5 * time.Millisecond,
		MaxInterval:     20 * time.Millisecond,
		Multiplier:      2.0,
	}

	wrapped := resilience.WithRetry(cfg, func(ctx context.Context) error {
		attempts++
		if attempts < 2 {
			return errors.New("transient")
		}
		return nil
	})

	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts)
	}
}
