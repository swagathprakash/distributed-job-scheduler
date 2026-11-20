package models

import (
	"encoding/json"
	"time"
)

// Job represents a record from the jobs table.
type Job struct {
	JobID    string          `json:"job_id"`
	JobType  string          `json:"job_type"`
	Payload  json.RawMessage `json:"payload"`
	Status   string          `json:"status"`
	WorkerID *string         `json:"worker_id,omitempty"`
	Attempt  int             `json:"attempt"`
	// Lease tracking fields for worker disappearance recovery.
	AssignedWorker   *string    `json:"assigned_worker,omitempty"`
	AttemptStartedAt *time.Time `json:"attempt_started_at,omitempty"`
	LeaseExpiry      *time.Time `json:"lease_expiry,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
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

// JobLease represents the lease tracking state for a job attempt.
// A worker claims a job for a limited time and periodically renews the lease.
// If the lease expires, the scheduler recovery loop can detect that the
// attempt was abandoned and either retry the job or mark it FAILED when
// retries are exhausted.
type JobLease struct {
	JobID            string    `json:"job_id"`
	AssignedWorker   string    `json:"assigned_worker"`
	Attempt          int       `json:"attempt"`
	AttemptStartedAt time.Time `json:"attempt_started_at"`
	LeaseExpiry      time.Time `json:"lease_expiry"`
	JobType          string    `json:"job_type"`
	Status           string    `json:"status"`
	Payload          []byte    `json:"payload"`
}
