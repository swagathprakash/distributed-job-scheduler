package resilience_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

func TestCircuitBreaker_TripsAndRecovers(t *testing.T) {
	stateChanges := make([]string, 0)
	cb := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		Name:             "test-breaker",
		FailureThreshold: 3,
		SuccessThreshold: 1,
		OpenTimeout:      50 * time.Millisecond,
		OnStateChange: func(name string, from, to resilience.State) {
			stateChanges = append(stateChanges, from.String()+"->"+to.String())
		},
	})

	ctx := context.Background()
	failErr := errors.New("backend error")

	// 1. Initial state is CLOSED
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected state CLOSED, got %s", cb.State())
	}

	// 2. Trigger 2 failures (threshold is 3)
	for i := 0; i < 2; i++ {
		_ = cb.Execute(ctx, func(ctx context.Context) error {
			return failErr
		})
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected state CLOSED after 2 failures, got %s", cb.State())
	}

	// 3. 3rd failure trips the breaker to OPEN
	_ = cb.Execute(ctx, func(ctx context.Context) error {
		return failErr
	})
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected state OPEN after 3 failures, got %s", cb.State())
	}

	// 4. Calls while OPEN fail fast with ErrCircuitOpen without executing op
	opExecuted := false
	err := cb.Execute(ctx, func(ctx context.Context) error {
		opExecuted = true
		return nil
	})
	if !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if opExecuted {
		t.Fatalf("op should NOT have executed while circuit was OPEN")
	}

	// 5. Wait for OpenTimeout (50ms) to transition to HALF_OPEN
	time.Sleep(60 * time.Millisecond)

	// 6. Next call in HALF_OPEN succeeds -> trips back to CLOSED
	err = cb.Execute(ctx, func(ctx context.Context) error {
		return nil
	})
	if err != nil {
		t.Fatalf("expected success in HALF_OPEN, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected state CLOSED after successful probe, got %s", cb.State())
	}
}

func TestWithCircuitBreaker_Wrapper(t *testing.T) {
	cb := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		Name:             "wrapped-breaker",
		FailureThreshold: 2,
		OpenTimeout:      100 * time.Millisecond,
	})

	wrapped := resilience.WithCircuitBreaker(cb, func(ctx context.Context) error {
		return errors.New("boom")
	})

	ctx := context.Background()
	_ = wrapped(ctx)
	_ = wrapped(ctx)

	// Circuit should now be open
	err := wrapped(ctx)
	if !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
}
