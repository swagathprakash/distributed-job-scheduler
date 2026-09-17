package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
)

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // Version 4
	b[8] = (b[8] & 0x3f) | 0x80 // Variant RFC 4122
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return defaultVal
}

func main() {
	defaultBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	defaultTopic := getEnv("JOB_SUBMISSION_TOPIC", "job-submissions")

	brokersFlag := flag.String("brokers", defaultBrokers, "Kafka brokers separated by commas")
	topicFlag := flag.String("topic", defaultTopic, "Job submissions topic")
	typeFlag := flag.String("type", "video_processing", "Type/capability of the job")
	payloadFlag := flag.String("payload", `{"video_url": "https://example.com/demo.mp4", "resolution": "1080p"}`, "Job payload JSON string")
	countFlag := flag.Int("count", 1, "Number of jobs to submit")
	idFlag := flag.String("id", "", "Optional explicit Job ID (generates UUID by default)")
	failFlag := flag.Bool("fail", false, "Simulate worker execution failure for all attempts")
	failUntilAttemptFlag := flag.Int("fail-until-attempt", 0, "Simulate worker failure until this attempt number is reached (e.g. 1 to fail attempt 1 and succeed on attempt 2)")

	flag.Parse()

	log := logger.New(logger.Config{
		Level:  "info",
		Format: "text",
	})

	payloadStr := *payloadFlag
	if *failFlag && payloadStr == `{"video_url": "https://example.com/demo.mp4", "resolution": "1080p"}` {
		payloadStr = `{"video_url": "https://example.com/demo.mp4", "resolution": "1080p", "simulate_failure": true, "error_message": "test simulated execution failure"}`
	} else if *failUntilAttemptFlag > 0 && payloadStr == `{"video_url": "https://example.com/demo.mp4", "resolution": "1080p"}` {
		payloadStr = fmt.Sprintf(`{"video_url": "https://example.com/demo.mp4", "resolution": "1080p", "fail_until_attempt": %d, "error_message": "test simulated retryable failure"}`, *failUntilAttemptFlag)
	}

	log.Info("Starting test-client job publisher...",
		"brokers", *brokersFlag,
		"topic", *topicFlag,
		"job_type", *typeFlag,
		"count", *countFlag,
		"simulate_failure", *failFlag,
		"fail_until_attempt", *failUntilAttemptFlag,
	)

	// Validate payload as valid JSON
	var dummy any
	if err := json.Unmarshal([]byte(payloadStr), &dummy); err != nil {
		log.Error("Invalid JSON provided for -payload flag", "error", err)
		os.Exit(1)
	}

	producer := kafka.NewProducer(*brokersFlag)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Warn("Failed to close Kafka producer", "error", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for i := 1; i <= *countFlag; i++ {
		jobID := *idFlag
		if jobID == "" || *countFlag > 1 {
			jobID = newUUID()
		}

		submission := kafka.JobSubmissionMessage{
			JobID:     jobID,
			JobType:   *typeFlag,
			Payload:   json.RawMessage(payloadStr),
			CreatedAt: time.Now().UTC(),
		}

		if err := submission.Validate(); err != nil {
			log.Error("Validation failed for job submission", "error", err)
			os.Exit(1)
		}

		if err := producer.Publish(ctx, *topicFlag, submission.JobID, submission); err != nil {
			log.Error("Failed to publish job submission", "index", i, "job_id", submission.JobID, "error", err)
			os.Exit(1)
		}

		log.Info("Successfully published job submission",
			"index", fmt.Sprintf("%d/%d", i, *countFlag),
			"job_id", submission.JobID,
			"job_type", submission.JobType,
			"topic", *topicFlag,
		)
	}

	log.Info("All job submissions published successfully.")
}
