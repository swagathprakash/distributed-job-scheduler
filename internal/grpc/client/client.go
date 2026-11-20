package client

import (
	"context"
	"fmt"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client defines methods to interact with the scheduler gRPC server.
type Client interface {
	RegisterWorker(ctx context.Context, req *pb.RegisterWorkerRequest) (*pb.RegisterWorkerResponse, error)
	StreamHeartbeat(ctx context.Context) (pb.WorkerRegistry_StreamHeartbeatClient, error)
	ClaimJob(ctx context.Context, req *pb.ClaimJobRequest) (*pb.ClaimJobResponse, error)
	RenewJobLease(ctx context.Context, req *pb.RenewJobLeaseRequest) (*pb.RenewJobLeaseResponse, error)
	Close() error
}

type grpcClient struct {
	conn   *grpc.ClientConn
	client pb.WorkerRegistryClient
	logger logger.Logger
}

// Config holds options for the gRPC client.
type Config struct {
	Target string
	Logger logger.Logger
}

// New creates and connects a new gRPC Client.
func New(cfg Config) (Client, error) {
	conn, err := grpc.NewClient(
		cfg.Target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to scheduler at %s: %w", cfg.Target, err)
	}

	client := pb.NewWorkerRegistryClient(conn)
	return &grpcClient{
		conn:   conn,
		client: client,
		logger: cfg.Logger,
	}, nil
}

// RegisterWorker sends a registration request to the scheduler.
func (c *grpcClient) RegisterWorker(ctx context.Context, req *pb.RegisterWorkerRequest) (*pb.RegisterWorkerResponse, error) {
	resp, err := c.client.RegisterWorker(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to register worker via gRPC: %w", err)
	}
	return resp, nil
}

// StreamHeartbeat opens a client streaming RPC for sending periodic heartbeats.
func (c *grpcClient) StreamHeartbeat(ctx context.Context) (pb.WorkerRegistry_StreamHeartbeatClient, error) {
	stream, err := c.client.StreamHeartbeat(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open heartbeat stream via gRPC: %w", err)
	}
	return stream, nil
}

// ClaimJob sends a request to claim a job attempt with a lease.
func (c *grpcClient) ClaimJob(ctx context.Context, req *pb.ClaimJobRequest) (*pb.ClaimJobResponse, error) {
	resp, err := c.client.ClaimJob(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to claim job via gRPC: %w", err)
	}
	return resp, nil
}

// RenewJobLease sends a request to renew the lease for an active job attempt.
func (c *grpcClient) RenewJobLease(ctx context.Context, req *pb.RenewJobLeaseRequest) (*pb.RenewJobLeaseResponse, error) {
	resp, err := c.client.RenewJobLease(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to renew job lease via gRPC: %w", err)
	}
	return resp, nil
}

// Close closes the underlying gRPC connection.
func (c *grpcClient) Close() error {
	return c.conn.Close()
}
