package kafka

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// JobSubmissionMessage represents a job submission from client to scheduler.
type JobSubmissionMessage struct {
	JobID     string          `json:"job_id"`
	JobType   string          `json:"job_type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// Validate checks that required fields are present and valid.
func (m *JobSubmissionMessage) Validate() error {
	if strings.TrimSpace(m.JobID) == "" {
		return errors.New("job_id is required")
	}
	if strings.TrimSpace(m.JobType) == "" {
		return errors.New("job_type is required")
	}
	if len(m.Payload) == 0 || string(m.Payload) == "null" {
		return errors.New("payload cannot be empty")
	}
	return nil
}

// JobAssignmentMessage represents a job dispatched by scheduler to worker capability topics.
type JobAssignmentMessage struct {
	JobID      string          `json:"job_id"`
	JobType    string          `json:"job_type"`
	Payload    json.RawMessage `json:"payload"`
	Attempt    int             `json:"attempt"`
	AssignedAt time.Time       `json:"assigned_at"`
}

// Validate checks that required fields in JobAssignmentMessage are present.
func (m *JobAssignmentMessage) Validate() error {
	if strings.TrimSpace(m.JobID) == "" {
		return errors.New("job_id is required")
	}
	if strings.TrimSpace(m.JobType) == "" {
		return errors.New("job_type is required")
	}
	if m.Attempt < 0 {
		return errors.New("attempt must be non-negative")
	}
	return nil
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
