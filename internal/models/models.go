package models

import (
	"encoding/json"
	"time"
)

// Job represents a record from the jobs table.
type Job struct {
	JobID     string          `json:"job_id"`
	JobType   string          `json:"job_type"`
	Payload   json.RawMessage `json:"payload"`
	Status    string          `json:"status"`
	WorkerID  *string         `json:"worker_id,omitempty"`
	Attempt   int             `json:"attempt"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// Worker represents a record from the workers table.
type Worker struct {
	WorkerID     string          `json:"worker_id"`
	Hostname     string          `json:"hostname"`
	Version      *string         `json:"version,omitempty"`
	Concurrency  int             `json:"concurrency"`
	Status       string          `json:"status"`
	Metadata     json.RawMessage `json:"metadata,omitempty"`
	RegisteredAt time.Time       `json:"registered_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

// WorkerCapability represents a record from the worker_capabilities table.
type WorkerCapability struct {
	WorkerID string `json:"worker_id"`
	JobType  string `json:"job_type"`
}
