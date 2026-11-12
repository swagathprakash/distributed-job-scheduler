package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/grpc/client"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
)

func main() {
	cfg := config.LoadWorkerConfig()

	log := logger.New(logger.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})

	log.Info("Starting Worker service...", "worker_id", cfg.WorkerID, "capabilities", cfg.Capabilities, "concurrency", cfg.Concurrency)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Connect to Scheduler gRPC service
	grpcClient, err := client.New(client.Config{
		Target: cfg.SchedulerTarget,
		Logger: log,
	})
	if err != nil {
		log.Error("Failed to initialize gRPC client", "error", err)
		os.Exit(1)
	}
	defer grpcClient.Close()

	// 2. Parse capabilities
	rawCaps := strings.Split(cfg.Capabilities, ",")
	var capabilities []string
	for _, c := range rawCaps {
		trimmed := strings.TrimSpace(c)
		if trimmed != "" {
			capabilities = append(capabilities, trimmed)
		}
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = cfg.WorkerID
	}

	// 3. Register worker with scheduler (using retry with backoff)
	var resp *pb.RegisterWorkerResponse
	err = resilience.Retry(ctx, resilience.RetryConfig{
		MaxAttempts:     5,
		InitialInterval: 1 * time.Second,
		MaxInterval:     5 * time.Second,
		Multiplier:      1.5,
	}, func(rCtx context.Context) error {
		regCtx, cancel := context.WithTimeout(rCtx, 5*time.Second)
		defer cancel()

		var regErr error
		resp, regErr = grpcClient.RegisterWorker(regCtx, &pb.RegisterWorkerRequest{
			WorkerId:     cfg.WorkerID,
			Hostname:     hostname,
			Capabilities: capabilities,
			Concurrency:  int32(cfg.Concurrency),
			Version:      "v1.0.0",
			Metadata: map[string]string{
				"environment": "local",
			},
		})
		return regErr
	})
	if err != nil {
		log.Error("Failed to register worker with scheduler after retries", "error", err)
		os.Exit(1)
	}

	if !resp.GetSuccess() {
		log.Error("Scheduler rejected worker registration", "message", resp.GetMessage())
		os.Exit(1)
	}

	log.Info("Worker successfully registered with scheduler", "message", resp.GetMessage())

	// 4. Start Kafka consumption for worker capabilities
	consumerMgr := worker.NewConsumerManager(worker.ConsumerManagerConfig{
		WorkerID:              cfg.WorkerID,
		Brokers:               cfg.KafkaBrokers,
		ResultTopic:           cfg.JobResultTopic,
		Capabilities:          capabilities,
		Concurrency:           cfg.Concurrency,
		MockExecutionDuration: 1 * time.Second,
		Logger:                log,
	})

	go func() {
		if err := consumerMgr.Start(ctx); err != nil {
			log.Error("Worker consumer manager encountered an error", "error", err)
		}
	}()

	// 5. Start periodic gRPC client streaming heartbeats (every 5 seconds)
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		var stream pb.WorkerRegistry_StreamHeartbeatClient
		var streamCancel context.CancelFunc

		openStream := func() error {
			if streamCancel != nil {
				streamCancel()
			}
			var sCtx context.Context
			sCtx, streamCancel = context.WithCancel(ctx)
			s, err := grpcClient.StreamHeartbeat(sCtx)
			if err != nil {
				return err
			}
			stream = s
			return nil
		}

		if err := openStream(); err != nil {
			log.Warn("Initial heartbeat stream connection failed, will retry", "error", err)
		} else {
			log.Info("Worker heartbeat stream established successfully")
		}

		for {
			select {
			case <-ctx.Done():
				if stream != nil {
					_, _ = stream.CloseAndRecv()
				}
				if streamCancel != nil {
					streamCancel()
				}
				return
			case <-ticker.C:
				activeJobs, maxConc, currConc := consumerMgr.GetStats()

				if stream == nil {
					// Re-register first to ensure ACTIVE status in DB and scheduler registry
					reRegErr := resilience.Retry(ctx, resilience.RetryConfig{
						MaxAttempts:     3,
						InitialInterval: 500 * time.Millisecond,
						MaxInterval:     2 * time.Second,
					}, func(rCtx context.Context) error {
						reRegCtx, cancelReReg := context.WithTimeout(rCtx, 3*time.Second)
						defer cancelReReg()
						_, rErr := grpcClient.RegisterWorker(reRegCtx, &pb.RegisterWorkerRequest{
							WorkerId:     cfg.WorkerID,
							Hostname:     hostname,
							Capabilities: capabilities,
							Concurrency:  int32(cfg.Concurrency),
							Version:      "v1.0.0",
							Metadata: map[string]string{
								"environment": "local",
							},
						})
						return rErr
					})
					if reRegErr != nil {
						log.Warn("Failed to re-register worker with scheduler", "error", reRegErr)
					}

					if err := openStream(); err != nil {
						log.Warn("Failed to reconnect heartbeat stream", "error", err)
						continue
					}
					log.Info("Reconnected heartbeat stream successfully")
				}

				req := &pb.HeartbeatRequest{
					WorkerId:           cfg.WorkerID,
					Timestamp:          time.Now().Unix(),
					ActiveJobIds:       activeJobs,
					MaxConcurrency:     int32(maxConc),
					CurrentConcurrency: int32(currConc),
					Status:             "HEALTHY",
				}

				if err := stream.Send(req); err != nil {
					log.Warn("Failed to send heartbeat, resetting stream", "error", err)
					stream = nil
					if streamCancel != nil {
						streamCancel()
					}
				} else {
					log.Debug("Sent heartbeat ping to scheduler",
						"worker_id", cfg.WorkerID,
						"active_jobs", len(activeJobs),
						"current_concurrency", currConc,
						"max_concurrency", maxConc,
					)
				}
			}
		}
	}()

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down worker gracefully...")

	if err := consumerMgr.Stop(5 * time.Second); err != nil {
		log.Warn("Error stopping consumer manager", "error", err)
	}

	log.Info("Worker stopped successfully.")
}
