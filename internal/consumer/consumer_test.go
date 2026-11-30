package consumer_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
	"github.com/swagathprakash/distributed-job-scheduler/internal/consumer"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

type mockKafkaConsumer struct {
	mu           sync.Mutex
	fetchCalls   int
	fetchReturns []fetchResult
	commitCalls  int
}

type fetchResult struct {
	msg kafkaGo.Message
	err error
}

func (m *mockKafkaConsumer) FetchMessage(ctx context.Context) (kafkaGo.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchCalls++

	if len(m.fetchReturns) > 0 {
		res := m.fetchReturns[0]
		m.fetchReturns = m.fetchReturns[1:]
		return res.msg, res.err
	}
	return kafkaGo.Message{}, context.Canceled
}

func (m *mockKafkaConsumer) CommitMessages(ctx context.Context, msgs ...kafkaGo.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commitCalls++
	return nil
}

func (m *mockKafkaConsumer) ReadMessage(ctx context.Context) (kafkaGo.Message, error) {
	return kafkaGo.Message{}, nil
}

func (m *mockKafkaConsumer) Close() error {
	return nil
}

type mockSchedulerUseCase struct {
	mu          sync.Mutex
	submissions []kafka.JobSubmissionMessage
	results     []kafka.JobResultMessage
}

func (m *mockSchedulerUseCase) RegisterWorker(ctx context.Context, input usecase.RegisterWorkerInput) error {
	return nil
}
func (m *mockSchedulerUseCase) ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.submissions = append(m.submissions, msg)
	return nil
}
func (m *mockSchedulerUseCase) DispatchJob(ctx context.Context, input usecase.DispatchJobInput) (bool, error) {
	return true, nil
}
func (m *mockSchedulerUseCase) ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results = append(m.results, msg)
	return nil
}
func (m *mockSchedulerUseCase) RecordHeartbeat(ctx context.Context, input usecase.HeartbeatInput) error {
	return nil
}
func (m *mockSchedulerUseCase) MarkWorkerDead(ctx context.Context, workerID string) error {
	return nil
}
func (m *mockSchedulerUseCase) ReapStaleWorkers(ctx context.Context, timeout time.Duration) ([]worker_registry.WorkerInfo, error) {
	return nil, nil
}
func (m *mockSchedulerUseCase) ClaimJob(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, int, time.Time, error) {
	return false, 0, time.Time{}, nil
}
func (m *mockSchedulerUseCase) RenewJobLease(ctx context.Context, jobID, workerID string, leaseDuration time.Duration) (bool, time.Time, error) {
	return false, time.Time{}, nil
}
func (m *mockSchedulerUseCase) RecoverExpiredLeases(ctx context.Context) error {
	return nil
}

func (m *mockSchedulerUseCase) DispatchPendingJobs(ctx context.Context) error {
	return nil
}

func init() {
	resilience.ConfigurePresets(resilience.PresetConfig{
		Quick:            resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		Commit:           resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		FetchBackoff:     resilience.RetryConfig{InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 1.5, RandomizationFactor: 0.1},
		WorkerRegister:   resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		WorkerReRegister: resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
	})
}

func TestSubmissionConsumer_RecoversAfterTransientFetchErrors(t *testing.T) {
	mockC := &mockKafkaConsumer{
		fetchReturns: []fetchResult{
			{err: errors.New("network timeout")},
			{msg: kafkaGo.Message{
				Topic: "job-submissions",
				Key:   []byte("job-1"),
				Value: []byte(`{"job_id":"job-1","job_type":"video_processing"}`),
			}},
		},
	}

	mockUC := &mockSchedulerUseCase{}
	log := logger.New(logger.Config{Level: "error", Format: "text"})

	sc := consumer.NewSubmissionConsumer(consumer.SubmissionConsumerConfig{
		Topic:            "job-submissions",
		Consumer:         mockC,
		SchedulerUseCase: mockUC,
		Logger:           log,
	})

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(600 * time.Millisecond)
		cancel()
	}()

	_ = sc.Start(ctx)

	mockUC.mu.Lock()
	defer mockUC.mu.Unlock()
	if len(mockUC.submissions) != 1 {
		t.Fatalf("expected 1 submission processed after transient error, got %d", len(mockUC.submissions))
	}
	if mockUC.submissions[0].JobID != "job-1" {
		t.Errorf("expected job-1, got %s", mockUC.submissions[0].JobID)
	}

	mockC.mu.Lock()
	defer mockC.mu.Unlock()
	if mockC.commitCalls != 1 {
		t.Errorf("expected 1 commit call, got %d", mockC.commitCalls)
	}
}

func TestResultConsumer_RecoversAfterTransientFetchErrors(t *testing.T) {
	mockC := &mockKafkaConsumer{
		fetchReturns: []fetchResult{
			{err: errors.New("network partition")},
			{msg: kafkaGo.Message{
				Topic: "job-results",
				Key:   []byte("job-2"),
				Value: []byte(`{"job_id":"job-2","job_type":"audio_transcription","worker_id":"w-1","status":"SUCCEEDED"}`),
			}},
		},
	}

	mockUC := &mockSchedulerUseCase{}
	log := logger.New(logger.Config{Level: "error", Format: "text"})

	rc := consumer.NewResultConsumer(consumer.ResultConsumerConfig{
		Topic:            "job-results",
		Consumer:         mockC,
		SchedulerUseCase: mockUC,
		Logger:           log,
	})

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(600 * time.Millisecond)
		cancel()
	}()

	_ = rc.Start(ctx)

	mockUC.mu.Lock()
	defer mockUC.mu.Unlock()
	if len(mockUC.results) != 1 {
		t.Fatalf("expected 1 result processed after transient error, got %d", len(mockUC.results))
	}
	if mockUC.results[0].JobID != "job-2" {
		t.Errorf("expected job-2, got %s", mockUC.results[0].JobID)
	}

	mockC.mu.Lock()
	defer mockC.mu.Unlock()
	if mockC.commitCalls != 1 {
		t.Errorf("expected 1 commit call, got %d", mockC.commitCalls)
	}
}
