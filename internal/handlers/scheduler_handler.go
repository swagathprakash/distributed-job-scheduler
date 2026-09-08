package handlers

import (
	"context"
	"strings"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SchedulerHandler implements the gRPC WorkerRegistryServer.
type SchedulerHandler interface {
	pb.WorkerRegistryServer
}

type schedulerHandler struct {
	pb.UnimplementedWorkerRegistryServer
	schedulerUseCase usecase.SchedulerUseCase
	logger           logger.Logger
}

// HandlerConfig holds dependencies for creating a SchedulerHandler.
type HandlerConfig struct {
	SchedulerUseCase usecase.SchedulerUseCase
	Logger           logger.Logger
}

// NewSchedulerHandler creates a new SchedulerHandler instance.
func NewSchedulerHandler(cfg HandlerConfig) SchedulerHandler {
	return &schedulerHandler{
		schedulerUseCase: cfg.SchedulerUseCase,
		logger:           cfg.Logger,
	}
}

// RegisterWorker parses, validates, and delegates worker registration to the usecase layer.
func (h *schedulerHandler) RegisterWorker(ctx context.Context, req *pb.RegisterWorkerRequest) (*pb.RegisterWorkerResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	workerID := strings.TrimSpace(req.GetWorkerId())
	if workerID == "" {
		return nil, status.Error(codes.InvalidArgument, "worker_id is required")
	}

	hostname := strings.TrimSpace(req.GetHostname())
	if hostname == "" {
		return nil, status.Error(codes.InvalidArgument, "hostname is required")
	}

	rawCapabilities := req.GetCapabilities()
	var capabilities []string
	for _, cap := range rawCapabilities {
		trimmed := strings.TrimSpace(cap)
		if trimmed != "" {
			capabilities = append(capabilities, trimmed)
		}
	}

	if len(capabilities) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one valid capability is required")
	}

	concurrency := int(req.GetConcurrency())
	if concurrency <= 0 {
		return nil, status.Error(codes.InvalidArgument, "concurrency must be greater than 0")
	}

	h.logger.Info("Handling worker registration request",
		"worker_id", workerID,
		"hostname", hostname,
		"capabilities", capabilities,
		"concurrency", concurrency,
	)

	input := usecase.RegisterWorkerInput{
		WorkerID:     workerID,
		Hostname:     hostname,
		Capabilities: capabilities,
		Concurrency:  concurrency,
		Version:      req.GetVersion(),
		Metadata:     req.GetMetadata(),
	}

	if err := h.schedulerUseCase.RegisterWorker(ctx, input); err != nil {
		h.logger.Error("Failed to register worker in usecase", "worker_id", workerID, "error", err)
		return nil, status.Errorf(codes.Internal, "worker registration failed: %v", err)
	}

	return &pb.RegisterWorkerResponse{
		Success: true,
		Message: "Worker registered successfully",
	}, nil
}
