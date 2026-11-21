package handlers_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/handlers"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type mockSchedulerUseCase struct {
	registerWorkerCalled bool
	recordHeartbeatCalls []usecase.HeartbeatInput
	markWorkerDeadCalls  []string
}

func (m *mockSchedulerUseCase) RegisterWorker(ctx context.Context, input usecase.RegisterWorkerInput) error {
	m.registerWorkerCalled = true
	return nil
}

func (m *mockSchedulerUseCase) ProcessJobSubmission(ctx context.Context, msg kafka.JobSubmissionMessage) error {
	return nil
}

func (m *mockSchedulerUseCase) DispatchJob(ctx context.Context, input usecase.DispatchJobInput) (bool, error) {
	return true, nil
}

func (m *mockSchedulerUseCase) ProcessJobResult(ctx context.Context, msg kafka.JobResultMessage) error {
	return nil
}

func (m *mockSchedulerUseCase) RecordHeartbeat(ctx context.Context, input usecase.HeartbeatInput) error {
	m.recordHeartbeatCalls = append(m.recordHeartbeatCalls, input)
	return nil
}

func (m *mockSchedulerUseCase) MarkWorkerDead(ctx context.Context, workerID string) error {
	m.markWorkerDeadCalls = append(m.markWorkerDeadCalls, workerID)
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

type mockHeartbeatStream struct {
	grpc.ServerStream
	ctx         context.Context
	requests    []*pb.HeartbeatRequest
	reqIdx      int
	terminalErr error
	closedResp  *pb.HeartbeatResponse
}

func (s *mockHeartbeatStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *mockHeartbeatStream) Recv() (*pb.HeartbeatRequest, error) {
	if s.reqIdx < len(s.requests) {
		req := s.requests[s.reqIdx]
		s.reqIdx++
		return req, nil
	}
	if s.terminalErr != nil {
		return nil, s.terminalErr
	}
	return nil, io.EOF
}

func (s *mockHeartbeatStream) SendAndClose(resp *pb.HeartbeatResponse) error {
	s.closedResp = resp
	return nil
}

func (s *mockHeartbeatStream) SetHeader(metadata.MD) error  { return nil }
func (s *mockHeartbeatStream) SendHeader(metadata.MD) error { return nil }
func (s *mockHeartbeatStream) SetTrailer(metadata.MD)       {}

func TestStreamHeartbeat_ReceivesHeartbeatsAndMarksDeadOnDisconnect(t *testing.T) {
	mockUC := &mockSchedulerUseCase{}
	log := logger.New(logger.Config{Level: "error", Format: "text"})
	handler := handlers.NewSchedulerHandler(handlers.HandlerConfig{
		SchedulerUseCase: mockUC,
		Logger:           log,
	})

	stream := &mockHeartbeatStream{
		requests: []*pb.HeartbeatRequest{
			{
				WorkerId:           "worker-test-1",
				Timestamp:          time.Now().Unix(),
				ActiveJobIds:       []string{"job-abc"},
				MaxConcurrency:     4,
				CurrentConcurrency: 1,
				Status:             "HEALTHY",
			},
		},
		terminalErr: errors.New("connection reset by peer"),
	}

	err := handler.StreamHeartbeat(stream)
	if err == nil || err.Error() != "connection reset by peer" {
		t.Fatalf("expected error 'connection reset by peer', got %v", err)
	}

	// Verify heartbeat was recorded
	if len(mockUC.recordHeartbeatCalls) != 1 {
		t.Fatalf("expected 1 heartbeat call, got %d", len(mockUC.recordHeartbeatCalls))
	}
	hb := mockUC.recordHeartbeatCalls[0]
	if hb.WorkerID != "worker-test-1" || len(hb.ActiveJobIDs) != 1 || hb.ActiveJobIDs[0] != "job-abc" {
		t.Errorf("unexpected heartbeat data: %+v", hb)
	}

	// Verify worker was marked dead upon disconnect
	if len(mockUC.markWorkerDeadCalls) != 1 {
		t.Fatalf("expected 1 MarkWorkerDead call, got %d", len(mockUC.markWorkerDeadCalls))
	}
	if mockUC.markWorkerDeadCalls[0] != "worker-test-1" {
		t.Errorf("expected worker-test-1 to be marked dead, got %s", mockUC.markWorkerDeadCalls[0])
	}
}

func TestStreamHeartbeat_MarksDeadOnEOF(t *testing.T) {
	mockUC := &mockSchedulerUseCase{}
	log := logger.New(logger.Config{Level: "error", Format: "text"})
	handler := handlers.NewSchedulerHandler(handlers.HandlerConfig{
		SchedulerUseCase: mockUC,
		Logger:           log,
	})

	stream := &mockHeartbeatStream{
		requests: []*pb.HeartbeatRequest{
			{
				WorkerId:           "worker-clean-exit",
				Timestamp:          time.Now().Unix(),
				ActiveJobIds:       nil,
				MaxConcurrency:     2,
				CurrentConcurrency: 0,
				Status:             "HEALTHY",
			},
		},
		terminalErr: io.EOF,
	}

	err := handler.StreamHeartbeat(stream)
	if err != nil {
		t.Fatalf("expected nil error on clean EOF, got %v", err)
	}

	// Verify worker was marked dead on EOF termination
	if len(mockUC.markWorkerDeadCalls) != 1 {
		t.Fatalf("expected 1 MarkWorkerDead call, got %d", len(mockUC.markWorkerDeadCalls))
	}
	if mockUC.markWorkerDeadCalls[0] != "worker-clean-exit" {
		t.Errorf("expected worker-clean-exit to be marked dead, got %s", mockUC.markWorkerDeadCalls[0])
	}

	if stream.closedResp == nil || !stream.closedResp.Acknowledged {
		t.Errorf("expected SendAndClose response to be acknowledged")
	}
}
