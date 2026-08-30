package kafka

import (
	"encoding/json"
	"time"
)

// JobSubmissionMessage represents a job submission from client to scheduler.
type JobSubmissionMessage struct {
	JobID     string          `json:"job_id"`
	JobType   string          `json:"job_type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// JobAssignmentMessage represents a job dispatched by scheduler to worker capability topics.
type JobAssignmentMessage struct {
	JobID      string          `json:"job_id"`
	JobType    string          `json:"job_type"`
	Payload    json.RawMessage `json:"payload"`
	Attempt    int             `json:"attempt"`
	AssignedAt time.Time       `json:"assigned_at"`
}

// JobResultMessage represents the outcome reported by a worker to the scheduler.
type JobResultMessage struct {
	JobID       string          `json:"job_id"`
	JobType     string          `json:"job_type"`
	WorkerID    string          `json:"worker_id"`
	Attempt     int             `json:"attempt"`
	Status      string          `json:"status"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       *string         `json:"error,omitempty"`
	StartedAt   time.Time       `json:"started_at"`
	CompletedAt time.Time       `json:"completed_at"`
}
