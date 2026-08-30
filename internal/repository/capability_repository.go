package repository

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
)

// CapabilityRepository handles database operations for worker capabilities.
type CapabilityRepository interface {
	SetWorkerCapabilities(ctx context.Context, tx *sql.Tx, workerID string, capabilities []string) error
}

// capabilityRepository implements CapabilityRepository.
type capabilityRepository struct {
	db db.DB
}

// NewCapabilityRepository creates a new CapabilityRepository instance.
func NewCapabilityRepository(d db.DB) CapabilityRepository {
	return &capabilityRepository{db: d}
}

// SetWorkerCapabilities replaces all capabilities for a given worker.
// It deletes previous capabilities and inserts the new ones within the given transaction (or creates one if tx is nil).
func (r *capabilityRepository) SetWorkerCapabilities(ctx context.Context, tx *sql.Tx, workerID string, capabilities []string) error {
	execFn := func(activeTx *sql.Tx) error {
		// Delete existing capabilities for the worker
		deleteQuery := `DELETE FROM worker_capabilities WHERE worker_id = $1`
		if _, err := activeTx.ExecContext(ctx, deleteQuery, workerID); err != nil {
			return fmt.Errorf("failed to delete existing capabilities: %w", err)
		}

		if len(capabilities) == 0 {
			return nil
		}

		// Insert new capabilities
		insertQuery := `
			INSERT INTO worker_capabilities (worker_id, job_type)
			VALUES ($1, $2)
			ON CONFLICT (worker_id, job_type) DO NOTHING
		`
		stmt, err := activeTx.PrepareContext(ctx, insertQuery)
		if err != nil {
			return fmt.Errorf("failed to prepare insert capability statement: %w", err)
		}
		defer stmt.Close()

		for _, cap := range capabilities {
			if cap == "" {
				continue
			}
			if _, err := stmt.ExecContext(ctx, workerID, cap); err != nil {
				return fmt.Errorf("failed to insert capability %q: %w", cap, err)
			}
		}

		return nil
	}

	if tx != nil {
		return execFn(tx)
	}
	return r.db.ExecTx(ctx, execFn)
}
