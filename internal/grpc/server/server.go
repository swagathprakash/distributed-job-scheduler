package server

import (
	"fmt"
	"net"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/handlers"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
	"google.golang.org/grpc"
)

// Server encapsulates the gRPC server instance and its listener.
type Server interface {
	Start() error
	Stop()
}

type grpcServer struct {
	server   *grpc.Server
	listener net.Listener
	port     int
	logger   logger.Logger
}

// Config holds options for the gRPC server.
type Config struct {
	Port    int
	Handler handlers.SchedulerHandler
	Logger  logger.Logger
}

// New creates and configures a new gRPC Server.
func New(cfg Config) (Server, error) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
	if err != nil {
		return nil, fmt.Errorf("failed to listen on port %d: %w", cfg.Port, err)
	}

	s := grpc.NewServer()
	pb.RegisterWorkerRegistryServer(s, cfg.Handler)

	return &grpcServer{
		server:   s,
		listener: lis,
		port:     cfg.Port,
		logger:   cfg.Logger,
	}, nil
}

// Start runs the gRPC server in a blocking manner.
func (s *grpcServer) Start() error {
	s.logger.Info("gRPC server listening", "port", s.port)
	if err := s.server.Serve(s.listener); err != nil && err != grpc.ErrServerStopped {
		return fmt.Errorf("gRPC server failed: %w", err)
	}
	return nil
}

// Stop gracefully stops the gRPC server, forcing stop after timeout.
func (s *grpcServer) Stop() {
	s.logger.Info("Stopping gRPC server gracefully...")
	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("gRPC server stopped gracefully")
	case <-time.After(5 * time.Second):
		s.logger.Warn("gRPC graceful stop timed out; forcing stop")
		s.server.Stop()
		<-done
	}
}
