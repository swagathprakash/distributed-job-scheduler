package worker_registry

import (
	"sync"
	"time"
)

// WorkerInfo represents the in-memory representation of an active worker.
type WorkerInfo struct {
	WorkerID           string            `json:"worker_id"`
	Hostname           string            `json:"hostname"`
	Capabilities       []string          `json:"capabilities"`
	Concurrency        int               `json:"concurrency"`
	Version            string            `json:"version"`
	Metadata           map[string]string `json:"metadata"`
	Status             string            `json:"status"`
	LastSeen           time.Time         `json:"last_seen"`
	ActiveJobIDs       []string          `json:"active_job_ids,omitempty"`
	CurrentConcurrency int               `json:"current_concurrency"`
}

// Registry defines methods for managing worker state in-memory.
type Registry interface {
	RegisterWorker(info WorkerInfo)
	GetWorker(workerID string) (WorkerInfo, bool)
	ListWorkers() []WorkerInfo
	GetWorkersByCapability(capability string) []WorkerInfo
	RemoveWorker(workerID string)
	UpdateHeartbeat(workerID string, activeJobIDs []string, maxConcurrency int, currentConcurrency int, status string) bool
	PruneStaleWorkers(timeout time.Duration) []WorkerInfo
}

// workerRegistry implements Registry with a thread-safe map.
type workerRegistry struct {
	mu      sync.RWMutex
	workers map[string]WorkerInfo
}

// NewRegistry creates a new in-memory worker registry.
func NewRegistry() Registry {
	return &workerRegistry{
		workers: make(map[string]WorkerInfo),
	}
}

// RegisterWorker adds or updates worker info in the registry.
func (r *workerRegistry) RegisterWorker(info WorkerInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if info.LastSeen.IsZero() {
		info.LastSeen = time.Now().UTC()
	}
	r.workers[info.WorkerID] = info
}

// GetWorker retrieves worker info by ID.
func (r *workerRegistry) GetWorker(workerID string) (WorkerInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	info, exists := r.workers[workerID]
	return info, exists
}

// ListWorkers returns a list of all registered workers.
func (r *workerRegistry) ListWorkers() []WorkerInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]WorkerInfo, 0, len(r.workers))
	for _, w := range r.workers {
		result = append(result, w)
	}
	return result
}

// GetWorkersByCapability returns workers that have the specified capability.
func (r *workerRegistry) GetWorkersByCapability(capability string) []WorkerInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []WorkerInfo
	for _, w := range r.workers {
		for _, cap := range w.Capabilities {
			if cap == capability {
				result = append(result, w)
				break
			}
		}
	}
	return result
}

// RemoveWorker removes a worker from the registry.
func (r *workerRegistry) RemoveWorker(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.workers, workerID)
}

// UpdateHeartbeat updates the last seen timestamp, active jobs, and concurrency stats for an existing worker.
func (r *workerRegistry) UpdateHeartbeat(workerID string, activeJobIDs []string, maxConcurrency int, currentConcurrency int, status string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	info, exists := r.workers[workerID]
	if !exists {
		return false
	}

	info.LastSeen = time.Now().UTC()
	info.ActiveJobIDs = activeJobIDs
	if maxConcurrency > 0 {
		info.Concurrency = maxConcurrency
	}
	info.CurrentConcurrency = currentConcurrency
	if status != "" {
		info.Status = status
	}
	r.workers[workerID] = info
	return true
}

// PruneStaleWorkers removes workers that have not sent a heartbeat within the specified timeout
// and returns the list of pruned workers.
func (r *workerRegistry) PruneStaleWorkers(timeout time.Duration) []WorkerInfo {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now().UTC()
	var pruned []WorkerInfo

	for id, worker := range r.workers {
		if now.Sub(worker.LastSeen) > timeout {
			pruned = append(pruned, worker)
			delete(r.workers, id)
		}
	}

	return pruned
}
