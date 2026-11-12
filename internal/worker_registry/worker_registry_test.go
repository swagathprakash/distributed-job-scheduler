package worker_registry_test

import (
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

func TestWorkerRegistry_LifecycleAndHeartbeat(t *testing.T) {
	reg := worker_registry.NewRegistry()

	worker1 := worker_registry.WorkerInfo{
		WorkerID:     "worker-1",
		Hostname:     "host-1",
		Capabilities: []string{"video_processing", "audio_transcription"},
		Concurrency:  4,
		Version:      "v1.0.0",
		Status:       "ACTIVE",
		LastSeen:     time.Now().UTC(),
	}

	reg.RegisterWorker(worker1)

	// Verify GetWorker
	info, exists := reg.GetWorker("worker-1")
	if !exists {
		t.Fatalf("expected worker-1 to exist")
	}
	if info.WorkerID != "worker-1" || info.Concurrency != 4 {
		t.Fatalf("unexpected worker info: %+v", info)
	}

	// Verify UpdateHeartbeat
	activeJobs := []string{"job-101", "job-102"}
	updated := reg.UpdateHeartbeat("worker-1", activeJobs, 8, 2, "HEALTHY")
	if !updated {
		t.Fatalf("expected UpdateHeartbeat to succeed for worker-1")
	}

	info, _ = reg.GetWorker("worker-1")
	if info.Concurrency != 8 {
		t.Errorf("expected concurrency 8, got %d", info.Concurrency)
	}
	if info.CurrentConcurrency != 2 {
		t.Errorf("expected current concurrency 2, got %d", info.CurrentConcurrency)
	}
	if len(info.ActiveJobIDs) != 2 || info.ActiveJobIDs[0] != "job-101" {
		t.Errorf("expected active jobs [job-101 job-102], got %+v", info.ActiveJobIDs)
	}
	if info.Status != "HEALTHY" {
		t.Errorf("expected status HEALTHY, got %s", info.Status)
	}

	// Verify UpdateHeartbeat for nonexistent worker
	if reg.UpdateHeartbeat("nonexistent", nil, 1, 0, "HEALTHY") {
		t.Errorf("expected UpdateHeartbeat for nonexistent worker to return false")
	}
}

func TestWorkerRegistry_PruneStaleWorkers(t *testing.T) {
	reg := worker_registry.NewRegistry()

	now := time.Now().UTC()

	// Worker 1: seen 5 seconds ago (fresh)
	reg.RegisterWorker(worker_registry.WorkerInfo{
		WorkerID:     "fresh-worker",
		Hostname:     "host-fresh",
		Capabilities: []string{"video_processing"},
		Concurrency:  2,
		Status:       "ACTIVE",
		LastSeen:     now.Add(-5 * time.Second),
	})

	// Worker 2: seen 20 seconds ago (stale)
	reg.RegisterWorker(worker_registry.WorkerInfo{
		WorkerID:     "stale-worker",
		Hostname:     "host-stale",
		Capabilities: []string{"video_processing"},
		Concurrency:  2,
		Status:       "ACTIVE",
		LastSeen:     now.Add(-20 * time.Second),
	})

	pruned := reg.PruneStaleWorkers(15 * time.Second)
	if len(pruned) != 1 {
		t.Fatalf("expected 1 pruned worker, got %d", len(pruned))
	}
	if pruned[0].WorkerID != "stale-worker" {
		t.Errorf("expected stale-worker to be pruned, got %s", pruned[0].WorkerID)
	}

	// Stale worker should no longer exist in registry
	if _, exists := reg.GetWorker("stale-worker"); exists {
		t.Errorf("stale-worker still exists in registry")
	}

	// Fresh worker should still exist
	if _, exists := reg.GetWorker("fresh-worker"); !exists {
		t.Errorf("fresh-worker was incorrectly pruned")
	}
}

func TestWorkerRegistry_RemoveWorker(t *testing.T) {
	reg := worker_registry.NewRegistry()

	reg.RegisterWorker(worker_registry.WorkerInfo{
		WorkerID:     "worker-removable",
		Hostname:     "host-removable",
		Capabilities: []string{"audio_transcription"},
		Concurrency:  1,
		Status:       "ACTIVE",
		LastSeen:     time.Now().UTC(),
	})

	reg.RemoveWorker("worker-removable")
	if _, exists := reg.GetWorker("worker-removable"); exists {
		t.Errorf("expected worker-removable to be removed")
	}
}
