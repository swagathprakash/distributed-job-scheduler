package ui

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// API view models
// ---------------------------------------------------------------------------

type jobView struct {
	JobID            string     `json:"job_id"`
	JobType          string     `json:"job_type"`
	Status           string     `json:"status"`
	WorkerID         *string    `json:"worker_id,omitempty"`
	Attempt          int        `json:"attempt"`
	MaxAttempts      int        `json:"max_attempts"`
	RetriesRemaining int        `json:"retries_remaining"`
	AssignedWorker   *string    `json:"assigned_worker,omitempty"`
	AttemptStartedAt *time.Time `json:"attempt_started_at,omitempty"`
	LeaseExpiry      *time.Time `json:"lease_expiry,omitempty"`
	LeaseExpired     bool       `json:"lease_expired"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	Payload          string     `json:"payload,omitempty"`
	PayloadPreview   string     `json:"payload_preview,omitempty"`
}

type outboxView struct {
	ID              string     `json:"id"`
	AggregateType   string     `json:"aggregate_type"`
	AggregateID     string     `json:"aggregate_id"`
	Topic           string     `json:"topic"`
	Status          string     `json:"status"`
	RetryCount      int        `json:"retry_count"`
	MaxRetries      int        `json:"max_retries"`
	IsStranded      bool       `json:"is_stranded"`
	LastError       *string    `json:"last_error,omitempty"`
	NextRetryAt     *time.Time `json:"next_retry_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	PublishedAt     *time.Time `json:"published_at,omitempty"`
	PublishLatency  *int64     `json:"publish_latency_ms,omitempty"`
	Payload         string     `json:"payload,omitempty"`
	PayloadPreview  string     `json:"payload_preview,omitempty"`
	RelatedJobState *string    `json:"related_job_status,omitempty"`
}

type workerView struct {
	WorkerID           string         `json:"worker_id"`
	Hostname           string         `json:"hostname"`
	Version            string         `json:"version,omitempty"`
	Concurrency        int            `json:"concurrency"`
	Status             string         `json:"status"`
	Metadata           string         `json:"metadata,omitempty"`
	RegisteredAt       time.Time      `json:"registered_at"`
	UpdatedAt          time.Time      `json:"updated_at"`
	Capabilities       []string       `json:"capabilities"`
	Live               bool           `json:"live"`
	RegistryStatus     string         `json:"registry_status,omitempty"`
	LastSeen           *time.Time     `json:"last_seen,omitempty"`
	ActiveJobIDs       []string       `json:"active_job_ids,omitempty"`
	CurrentConcurrency int            `json:"current_concurrency"`
	JobCounts          map[string]int `json:"job_counts,omitempty"`
	RecentJobs         []jobView      `json:"recent_jobs,omitempty"`
}

type jobDetail struct {
	Job    jobView      `json:"job"`
	Outbox []outboxView `json:"outbox"`
	Worker *workerView  `json:"worker,omitempty"`
	Notes  []string     `json:"notes,omitempty"`
}

type outboxDetail struct {
	Event outboxView `json:"event"`
}

type leaseIssue struct {
	JobID            string     `json:"job_id"`
	JobType          string     `json:"job_type"`
	Status           string     `json:"status"`
	AssignedWorker   *string    `json:"assigned_worker,omitempty"`
	Attempt          int        `json:"attempt"`
	AttemptStartedAt *time.Time `json:"attempt_started_at,omitempty"`
	LeaseExpiry      *time.Time `json:"lease_expiry,omitempty"`
	UpdatedAt        time.Time  `json:"updated_at"`
	OverdueSeconds   int64      `json:"overdue_seconds"`
}

type typeCount struct {
	JobType string `json:"job_type"`
	Count   int    `json:"count"`
}

// ---------------------------------------------------------------------------
// Shared SQL helpers
// ---------------------------------------------------------------------------

// argBuilder builds a parameterised WHERE clause and remembers the argument
// order. It uses '?' as an internal marker so callers do not have to track
// PostgreSQL placeholder numbers by hand.
type argBuilder struct {
	args  []any
	parts []string
}

func (b *argBuilder) add(condition string, values ...any) {
	base := len(b.args)
	b.args = append(b.args, values...)

	var sb strings.Builder
	n := 0
	for i := 0; i < len(condition); i++ {
		if condition[i] == '?' {
			n++
			sb.WriteString(fmt.Sprintf("$%d", base+n))
			continue
		}
		sb.WriteByte(condition[i])
	}
	b.parts = append(b.parts, sb.String())
}

func (b *argBuilder) where() string {
	if len(b.parts) == 0 {
		return "1=1"
	}
	return strings.Join(b.parts, " AND ")
}

func (b *argBuilder) argsWith(values ...any) []any {
	out := make([]any, 0, len(b.args)+len(values))
	out = append(out, b.args...)
	out = append(out, values...)
	return out
}

// ---------------------------------------------------------------------------
// Job queries
// ---------------------------------------------------------------------------

type jobFilters struct {
	Status   string
	JobType  string
	Worker   string
	Query    string
	Sort     string
	Dir      string
	Limit    int
	Offset   int
	FullLoad bool
}

var jobSortColumns = map[string]string{
	"updated_at": "updated_at",
	"created_at": "created_at",
	"attempt":    "attempt",
	"status":     "status",
	"job_type":   "job_type",
	"job_id":     "job_id",
}

func (a *app) fetchJobs(ctx context.Context, f jobFilters) ([]jobView, int, error) {
	if a.db == nil {
		return nil, 0, errors.New("database pool is not initialised")
	}

	where := &argBuilder{}
	if f.Status != "" {
		where.add("status = ?", f.Status)
	}
	if f.JobType != "" {
		where.add("job_type = ?", f.JobType)
	}
	if f.Worker != "" {
		where.add("(worker_id = ? OR assigned_worker = ?)", f.Worker, f.Worker)
	}
	if f.Query != "" {
		like := "%" + f.Query + "%"
		where.add("(job_id::text ILIKE ? OR job_type ILIKE ? OR payload::text ILIKE ?)", like, like, like)
	}

	var total int
	countQuery := "SELECT COUNT(*) FROM jobs WHERE " + where.where()
	if err := a.db.QueryRowContext(ctx, countQuery, where.args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}

	sortColumn := jobSortColumns[strings.ToLower(strings.TrimSpace(f.Sort))]
	if sortColumn == "" {
		sortColumn = "updated_at"
	}
	direction := "DESC"
	if strings.EqualFold(f.Dir, "asc") {
		direction = "ASC"
	}

	limit := f.Limit
	if limit <= 0 {
		limit = a.pageSize
	}
	if limit > 500 {
		limit = 500
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	payloadExpr := "COALESCE(LEFT(payload::text, 240), 'null')"
	if f.FullLoad {
		payloadExpr = "COALESCE(payload::text, 'null')"
	}

	query := fmt.Sprintf(`
		SELECT job_id::text, job_type, status, COALESCE(worker_id, ''), attempt,
		       COALESCE(assigned_worker, ''), attempt_started_at, lease_expiry,
		       created_at, updated_at, %s
		FROM jobs
		WHERE %s
		ORDER BY %s %s
		LIMIT $%d OFFSET $%d`,
		payloadExpr, where.where(), sortColumn, direction, len(where.args)+1, len(where.args)+2)

	rows, err := a.db.QueryContext(ctx, query, where.argsWith(limit, offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("query jobs: %w", err)
	}
	defer rows.Close()

	jobs, _, err := a.scanJobs(rows, f.FullLoad, limit)
	if err != nil {
		return nil, 0, err
	}
	return jobs, total, nil
}

func (a *app) scanJobs(rows *sql.Rows, full bool, capacity int) ([]jobView, int, error) {
	jobs := make([]jobView, 0, capacity)
	for rows.Next() {
		j, err := a.scanJobRow(rows, full)
		if err != nil {
			return nil, 0, err
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return jobs, len(jobs), nil
}

func (a *app) scanJobRow(rows *sql.Rows, full bool) (jobView, error) {
	var (
		j             jobView
		workerID      string
		assigned      string
		attemptStart  sql.NullTime
		leaseExpiry   sql.NullTime
		payloadString string
	)

	if err := rows.Scan(
		&j.JobID, &j.JobType, &j.Status, &workerID, &j.Attempt,
		&assigned, &attemptStart, &leaseExpiry,
		&j.CreatedAt, &j.UpdatedAt, &payloadString,
	); err != nil {
		return jobView{}, fmt.Errorf("scan job row: %w", err)
	}

	if workerID != "" {
		j.WorkerID = &workerID
	}
	if assigned != "" {
		j.AssignedWorker = &assigned
	}
	j.AttemptStartedAt = nullableTime(attemptStart)
	j.LeaseExpiry = nullableTime(leaseExpiry)
	j.MaxAttempts = a.maxJobAttempts
	j.RetriesRemaining = a.maxJobAttempts - j.Attempt
	if j.RetriesRemaining < 0 {
		j.RetriesRemaining = 0
	}
	if j.LeaseExpiry != nil && j.LeaseExpiry.Before(time.Now().UTC()) &&
		(j.Status == "DISPATCHED" || j.Status == "PROCESSING") {
		j.LeaseExpired = true
	}

	if full {
		j.Payload = payloadString
	} else {
		j.PayloadPreview = preview(payloadString, 240)
	}
	return j, nil
}

func (a *app) fetchJob(ctx context.Context, jobID string, full bool) (*jobView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}

	payloadExpr := "COALESCE(LEFT(payload::text, 240), 'null')"
	if full {
		payloadExpr = "COALESCE(payload::text, 'null')"
	}

	query := fmt.Sprintf(`
		SELECT job_id::text, job_type, status, COALESCE(worker_id, ''), attempt,
		       COALESCE(assigned_worker, ''), attempt_started_at, lease_expiry,
		       created_at, updated_at, %s
		FROM jobs
		WHERE job_id::text = $1`, payloadExpr)

	rows, err := a.db.QueryContext(ctx, query, jobID)
	if err != nil {
		return nil, fmt.Errorf("query job %s: %w", jobID, err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	j, err := a.scanJobRow(rows, full)
	if err != nil {
		return nil, err
	}
	return &j, nil
}

func (a *app) fetchJobsForWorker(ctx context.Context, workerID string, limit int) ([]jobView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}
	if limit <= 0 || limit > 500 {
		limit = 50
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT job_id::text, job_type, status, COALESCE(worker_id, ''), attempt,
		       COALESCE(assigned_worker, ''), attempt_started_at, lease_expiry,
		       created_at, updated_at, COALESCE(LEFT(payload::text, 240), 'null')
		FROM jobs
		WHERE worker_id = $1 OR assigned_worker = $1
		ORDER BY updated_at DESC
		LIMIT $2`, workerID, limit)
	if err != nil {
		return nil, fmt.Errorf("query jobs for worker %s: %w", workerID, err)
	}
	defer rows.Close()

	jobs, _, err := a.scanJobs(rows, false, limit)
	return jobs, err
}

// ---------------------------------------------------------------------------
// Outbox queries
// ---------------------------------------------------------------------------

type outboxFilters struct {
	Status string
	Topic  string
	Query  string
	Limit  int
	Offset int
	Full   bool
}

func (a *app) fetchOutboxEvents(ctx context.Context, f outboxFilters) ([]outboxView, int, error) {
	if a.db == nil {
		return nil, 0, errors.New("database pool is not initialised")
	}

	where := &argBuilder{}

	switch strings.ToUpper(strings.TrimSpace(f.Status)) {
	case "":
		// no status filter
	case "STRANDED":
		where.args = append(where.args, a.outboxMaxRetry)
		where.parts = append(where.parts,
			fmt.Sprintf("(status = 'FAILED' AND retry_count >= $%d)", len(where.args)))
	case "PENDING", "PUBLISHED", "FAILED":
		where.add("status = ?", strings.ToUpper(f.Status))
	default:
		where.add("status = ?", f.Status)
	}

	if f.Topic != "" {
		where.add("topic = ?", f.Topic)
	}
	if f.Query != "" {
		like := "%" + f.Query + "%"
		where.add("(aggregate_id ILIKE ? OR id::text ILIKE ? OR COALESCE(last_error,'') ILIKE ?)",
			like, like, like)
	}

	var total int
	countQuery := "SELECT COUNT(*) FROM outbox WHERE " + where.where()
	if err := a.db.QueryRowContext(ctx, countQuery, where.args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count outbox events: %w", err)
	}

	limit := f.Limit
	if limit <= 0 {
		limit = a.pageSize
	}
	if limit > 500 {
		limit = 500
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	payloadExpr := "COALESCE(LEFT(payload::text, 240), 'null')"
	if f.Full {
		payloadExpr = "COALESCE(payload::text, 'null')"
	}

	query := fmt.Sprintf(`
		SELECT id::text, aggregate_type, aggregate_id, topic, status, retry_count,
		       last_error, next_retry_at, created_at, published_at, %s,
		       COALESCE((SELECT j.status FROM jobs j WHERE j.job_id::text = outbox.aggregate_id), '')
		FROM outbox
		WHERE %s
		ORDER BY created_at DESC
		LIMIT $%d OFFSET $%d`,
		payloadExpr, where.where(), len(where.args)+1, len(where.args)+2)

	rows, err := a.db.QueryContext(ctx, query, where.argsWith(limit, offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("query outbox events: %w", err)
	}
	defer rows.Close()

	events := make([]outboxView, 0, limit)
	for rows.Next() {
		e, err := a.scanOutboxRow(rows, f.Full)
		if err != nil {
			return nil, 0, err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return events, total, nil
}

func (a *app) scanOutboxRow(rows *sql.Rows, full bool) (outboxView, error) {
	var (
		e            outboxView
		lastError    sql.NullString
		nextRetry    sql.NullTime
		publishedAt  sql.NullTime
		payload      string
		relatedState string
	)

	if err := rows.Scan(
		&e.ID, &e.AggregateType, &e.AggregateID, &e.Topic, &e.Status, &e.RetryCount,
		&lastError, &nextRetry, &e.CreatedAt, &publishedAt, &payload, &relatedState,
	); err != nil {
		return outboxView{}, fmt.Errorf("scan outbox row: %w", err)
	}

	e.LastError = nullableString(lastError)
	e.NextRetryAt = nullableTime(nextRetry)
	e.PublishedAt = nullableTime(publishedAt)
	e.MaxRetries = a.outboxMaxRetry
	e.IsStranded = e.Status == "FAILED" && e.RetryCount >= a.outboxMaxRetry
	if e.PublishedAt != nil {
		latency := e.PublishedAt.Sub(e.CreatedAt).Milliseconds()
		e.PublishLatency = &latency
	}
	if relatedState != "" {
		e.RelatedJobState = &relatedState
	}

	if full {
		e.Payload = payload
	} else {
		e.PayloadPreview = preview(payload, 240)
	}
	return e, nil
}

func (a *app) fetchOutboxForJob(ctx context.Context, jobID string) ([]outboxView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT id::text, aggregate_type, aggregate_id, topic, status, retry_count,
		       last_error, next_retry_at, created_at, published_at,
		       COALESCE(payload::text, 'null'),
		       COALESCE((SELECT j.status FROM jobs j WHERE j.job_id::text = outbox.aggregate_id), '')
		FROM outbox
		WHERE aggregate_id = $1
		ORDER BY created_at DESC
		LIMIT 100`, jobID)
	if err != nil {
		return nil, fmt.Errorf("query outbox for job %s: %w", jobID, err)
	}
	defer rows.Close()

	events := []outboxView{}
	for rows.Next() {
		e, err := a.scanOutboxRow(rows, true)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (a *app) fetchOutboxErrors(ctx context.Context, limit int) ([]outboxView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT id::text, aggregate_type, aggregate_id, topic, status, retry_count,
		       last_error, next_retry_at, created_at, published_at,
		       COALESCE(LEFT(payload::text, 240), 'null'),
		       COALESCE((SELECT j.status FROM jobs j WHERE j.job_id::text = outbox.aggregate_id), '')
		FROM outbox
		WHERE status = 'FAILED' OR last_error IS NOT NULL
		ORDER BY created_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := []outboxView{}
	for rows.Next() {
		e, err := a.scanOutboxRow(rows, false)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (a *app) fetchOutboxEvent(ctx context.Context, id string) (*outboxView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT id::text, aggregate_type, aggregate_id, topic, status, retry_count,
		       last_error, next_retry_at, created_at, published_at,
		       COALESCE(payload::text, 'null'),
		       COALESCE((SELECT j.status FROM jobs j WHERE j.job_id::text = outbox.aggregate_id), '')
		FROM outbox
		WHERE id::text = $1`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	e, err := a.scanOutboxRow(rows, true)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// ---------------------------------------------------------------------------
// Worker queries
// ---------------------------------------------------------------------------

func (a *app) fetchWorkers(ctx context.Context) ([]workerView, error) {
	return a.fetchWorkersFiltered(ctx, "", 1000)
}

func (a *app) fetchWorkersByStatus(ctx context.Context, status string, limit int) ([]workerView, error) {
	return a.fetchWorkersFiltered(ctx, status, limit)
}

func (a *app) fetchWorkersFiltered(ctx context.Context, status string, limit int) ([]workerView, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}

	query := `
		SELECT w.worker_id, w.hostname, COALESCE(w.version, ''), w.concurrency, w.status,
		       COALESCE(w.metadata::text, 'null'), w.registered_at, w.updated_at,
		       COALESCE(string_agg(wc.job_type, ',' ORDER BY wc.job_type), '')
		FROM workers w
		LEFT JOIN worker_capabilities wc ON wc.worker_id = w.worker_id`
	args := []any{}

	if status != "" {
		query += " WHERE w.status = $1"
		args = append(args, status)
	}
	query += `
		GROUP BY w.worker_id
		ORDER BY w.updated_at DESC
		LIMIT $` + fmt.Sprintf("%d", len(args)+1)
	args = append(args, limit)

	rows, err := a.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query workers: %w", err)
	}
	defer rows.Close()

	workers := []workerView{}
	for rows.Next() {
		var w workerView
		var capabilities string
		if err := rows.Scan(
			&w.WorkerID, &w.Hostname, &w.Version, &w.Concurrency, &w.Status,
			&w.Metadata, &w.RegisteredAt, &w.UpdatedAt, &capabilities,
		); err != nil {
			return nil, fmt.Errorf("scan worker: %w", err)
		}
		w.Capabilities = splitCapabilities(capabilities)
		w.JobCounts = map[string]int{}
		workers = append(workers, w)
	}
	return workers, rows.Err()
}

func (a *app) fetchWorkerJobCounts(ctx context.Context) (map[string]map[string]int, error) {
	if a.db == nil {
		return nil, errors.New("database pool is not initialised")
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT COALESCE(worker_id, assigned_worker) AS wid, status, COUNT(*)
		FROM jobs
		WHERE COALESCE(worker_id, assigned_worker) IS NOT NULL
		GROUP BY wid, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]map[string]int{}
	for rows.Next() {
		var workerID, status string
		var count int
		if err := rows.Scan(&workerID, &status, &count); err != nil {
			return nil, err
		}
		if out[workerID] == nil {
			out[workerID] = map[string]int{}
		}
		out[workerID][status] = count
	}
	return out, rows.Err()
}

func (a *app) fetchWorker(ctx context.Context, workerID string, withJobs bool) (*workerView, map[string]int, error) {
	if a.db == nil {
		return nil, nil, errors.New("database pool is not initialised")
	}

	rows, err := a.db.QueryContext(ctx, `
		SELECT w.worker_id, w.hostname, COALESCE(w.version, ''), w.concurrency, w.status,
		       COALESCE(w.metadata::text, 'null'), w.registered_at, w.updated_at,
		       COALESCE(string_agg(wc.job_type, ',' ORDER BY wc.job_type), '')
		FROM workers w
		LEFT JOIN worker_capabilities wc ON wc.worker_id = w.worker_id
		WHERE w.worker_id = $1
		GROUP BY w.worker_id`, workerID)
	if err != nil {
		return nil, nil, fmt.Errorf("query worker %s: %w", workerID, err)
	}

	var w workerView
	var capabilities string
	if rows.Next() {
		if err := rows.Scan(
			&w.WorkerID, &w.Hostname, &w.Version, &w.Concurrency, &w.Status,
			&w.Metadata, &w.RegisteredAt, &w.UpdatedAt, &capabilities,
		); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
	} else {
		_ = rows.Close()
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		return nil, nil, nil
	}
	_ = rows.Close()

	w.Capabilities = splitCapabilities(capabilities)
	w.JobCounts = map[string]int{}

	countsRows, err := a.db.QueryContext(ctx, `
		SELECT status, COUNT(*)
		FROM jobs
		WHERE worker_id = $1 OR assigned_worker = $1
		GROUP BY status`, workerID)
	if err != nil {
		return nil, nil, err
	}
	for countsRows.Next() {
		var status string
		var count int
		if err := countsRows.Scan(&status, &count); err != nil {
			_ = countsRows.Close()
			return nil, nil, err
		}
		w.JobCounts[status] = count
	}
	_ = countsRows.Close()
	if err := countsRows.Err(); err != nil {
		return nil, nil, err
	}

	if withJobs {
		jobs, err := a.fetchJobsForWorker(ctx, workerID, 50)
		if err != nil {
			return nil, nil, err
		}
		w.RecentJobs = jobs
	}

	return &w, w.JobCounts, nil
}

func applyRegistry(w *workerView, rw registryWorker) {
	w.Live = true
	w.RegistryStatus = rw.Status
	lastSeen := rw.LastSeen
	w.LastSeen = &lastSeen
	w.ActiveJobIDs = rw.ActiveJobIDs
	w.CurrentConcurrency = rw.CurrentConcurrency
	if rw.Concurrency > 0 {
		w.Concurrency = rw.Concurrency
	}
	if len(rw.Capabilities) > 0 {
		w.Capabilities = rw.Capabilities
	}
	if rw.Hostname != "" {
		w.Hostname = rw.Hostname
	}
	if rw.Version != "" {
		w.Version = rw.Version
	}
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

func (a *app) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	if a.db == nil {
		dbError(w, errors.New("database pool is not initialised"))
		return
	}

	jobsByStatus, err := a.countBy(ctx, "SELECT status, COUNT(*) FROM jobs GROUP BY status")
	if err != nil {
		dbError(w, fmt.Errorf("jobs: %w", err))
		return
	}
	workersByStatus, err := a.countBy(ctx, "SELECT status, COUNT(*) FROM workers GROUP BY status")
	if err != nil {
		dbError(w, fmt.Errorf("workers: %w", err))
		return
	}
	outboxByStatus, err := a.countBy(ctx, "SELECT status, COUNT(*) FROM outbox GROUP BY status")
	if err != nil {
		dbError(w, fmt.Errorf("outbox: %w", err))
		return
	}

	var stranded, lastErrors int
	if err := a.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox WHERE status = 'FAILED' AND retry_count >= $1`,
		a.outboxMaxRetry,
	).Scan(&stranded); err != nil {
		dbError(w, fmt.Errorf("stranded outbox events: %w", err))
		return
	}
	if err := a.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox WHERE last_error IS NOT NULL`,
	).Scan(&lastErrors); err != nil {
		dbError(w, fmt.Errorf("outbox errors: %w", err))
		return
	}

	var expiredDispatched, expiredProcessing, stalePending int
	if err := a.db.QueryRowContext(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE status = 'DISPATCHED' AND lease_expiry IS NOT NULL AND lease_expiry < NOW()),
			COUNT(*) FILTER (WHERE status = 'PROCESSING' AND lease_expiry IS NOT NULL AND lease_expiry < NOW()),
			COUNT(*) FILTER (WHERE status = 'PENDING' AND created_at < NOW() - INTERVAL '2 minutes')
		FROM jobs`,
	).Scan(&expiredDispatched, &expiredProcessing, &stalePending); err != nil {
		dbError(w, fmt.Errorf("lease summary: %w", err))
		return
	}

	typeRows, err := a.db.QueryContext(ctx, `
		SELECT job_type, COUNT(*) AS c
		FROM jobs
		GROUP BY job_type
		ORDER BY c DESC, job_type ASC
		LIMIT 12`)
	if err != nil {
		dbError(w, fmt.Errorf("job types: %w", err))
		return
	}
	var byType []typeCount
	for typeRows.Next() {
		var tc typeCount
		if err := typeRows.Scan(&tc.JobType, &tc.Count); err != nil {
			_ = typeRows.Close()
			dbError(w, err)
			return
		}
		byType = append(byType, tc)
	}
	_ = typeRows.Close()
	if err := typeRows.Err(); err != nil {
		dbError(w, err)
		return
	}

	recent, _, err := a.fetchJobs(ctx, jobFilters{Limit: 8})
	if err != nil {
		dbError(w, err)
		return
	}

	status, statusErr := a.status.fetch(ctx)

	resp := map[string]any{
		"generated_at": time.Now().UTC(),
		"jobs": map[string]any{
			"total":     sumCounts(jobsByStatus),
			"by_status": jobsByStatus,
			"by_type":   byType,
			"recent":    recent,
		},
		"workers": map[string]any{
			"total":            sumCounts(workersByStatus),
			"by_status":        workersByStatus,
			"in_memory_active": a.activeWorkerCount(),
		},
		"outbox": map[string]any{
			"total":       sumCounts(outboxByStatus),
			"by_status":   outboxByStatus,
			"stranded":    stranded,
			"last_errors": lastErrors,
		},
		"leases": map[string]any{
			"expired_dispatched": expiredDispatched,
			"expired_processing": expiredProcessing,
			"stale_pending":      stalePending,
		},
		"retry": map[string]any{
			"enabled":            a.retryEnabled,
			"max_job_attempts":   a.maxJobAttempts,
			"outbox_max_retries": a.outboxMaxRetry,
		},
	}
	if statusErr != nil {
		resp["scheduler_error"] = statusErr.Error()
	} else {
		resp["scheduler"] = status
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *app) handleFacets(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	if a.db == nil {
		dbError(w, errors.New("database pool is not initialised"))
		return
	}

	jobTypes, err := a.distinct(ctx, "SELECT DISTINCT job_type FROM jobs ORDER BY job_type")
	if err != nil {
		dbError(w, err)
		return
	}
	workers, err := a.distinct(ctx, "SELECT worker_id FROM workers ORDER BY worker_id")
	if err != nil {
		dbError(w, err)
		return
	}
	topics, err := a.distinct(ctx, "SELECT DISTINCT topic FROM outbox ORDER BY topic")
	if err != nil {
		dbError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"job_types":       jobTypes,
		"workers":         workers,
		"outbox_topics":   topics,
		"job_statuses":    []string{"PENDING", "DISPATCHED", "PROCESSING", "SUCCEEDED", "FAILED"},
		"outbox_statuses": []string{"PENDING", "PUBLISHED", "FAILED", "STRANDED"},
	})
}

func (a *app) handleJobs(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	page := queryInt(r, "page", 1, 1, 1_000_000)
	pageSize := queryInt(r, "page_size", a.pageSize, 1, 200)

	jobs, total, err := a.fetchJobs(ctx, jobFilters{
		Status:  queryString(r, "status"),
		JobType: queryString(r, "job_type"),
		Worker:  queryString(r, "worker"),
		Query:   queryString(r, "q"),
		Sort:    queryString(r, "sort"),
		Dir:     queryString(r, "dir"),
		Limit:   pageSize,
		Offset:  (page - 1) * pageSize,
	})
	if err != nil {
		dbError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"items":     jobs,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (a *app) handleJobDetail(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	jobID := strings.TrimSpace(r.PathValue("id"))
	if jobID == "" {
		writeError(w, http.StatusBadRequest, "job id is required", "")
		return
	}

	job, err := a.fetchJob(ctx, jobID, true)
	if err != nil {
		dbError(w, err)
		return
	}
	if job == nil {
		writeError(w, http.StatusNotFound, "job not found",
			"Check the job ID. Jobs are stored in the PostgreSQL jobs table.")
		return
	}

	events, err := a.fetchOutboxForJob(ctx, jobID)
	if err != nil {
		dbError(w, err)
		return
	}

	detail := jobDetail{Job: *job, Outbox: events}

	if job.WorkerID != nil && *job.WorkerID != "" {
		worker, counts, err := a.fetchWorker(ctx, *job.WorkerID, false)
		if err == nil && worker != nil {
			worker.JobCounts = counts
			detail.Worker = worker
		}
	}

	if job.Status == "FAILED" {
		detail.Notes = append(detail.Notes,
			"The scheduler persists the FAILED status and attempt count, but not the worker's execution error text. Check the scheduler logs or the job-results DLQ for the original error message.")
	}
	if job.LeaseExpired {
		detail.Notes = append(detail.Notes,
			"The job lease has expired. The lease recovery loop will retry the job or mark it FAILED depending on the configured retry limit.")
	}

	writeJSON(w, http.StatusOK, detail)
}

func (a *app) handleWorkers(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	workers, err := a.fetchWorkers(ctx)
	if err != nil {
		dbError(w, err)
		return
	}

	jobCounts, err := a.fetchWorkerJobCounts(ctx)
	if err != nil {
		dbError(w, err)
		return
	}

	registryMap := a.liveWorkers()

	for i := range workers {
		workers[i].JobCounts = jobCounts[workers[i].WorkerID]
		if workers[i].JobCounts == nil {
			workers[i].JobCounts = map[string]int{}
		}
		if rw, ok := registryMap[workers[i].WorkerID]; ok {
			applyRegistry(&workers[i], rw)
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"items":                 workers,
		"total":                 len(workers),
		"registry_live":         a.registry != nil,
		"registry_active_count": a.activeWorkerCount(),
	})
}

func (a *app) handleWorkerDetail(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	workerID := strings.TrimSpace(r.PathValue("id"))
	if workerID == "" {
		writeError(w, http.StatusBadRequest, "worker id is required", "")
		return
	}

	worker, counts, err := a.fetchWorker(ctx, workerID, true)
	if err != nil {
		dbError(w, err)
		return
	}
	if worker == nil {
		writeError(w, http.StatusNotFound, "worker not found",
			"The worker may never have registered, or the ID is incorrect.")
		return
	}
	worker.JobCounts = counts

	if rw, ok := a.liveWorkers()[workerID]; ok {
		applyRegistry(worker, rw)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"worker":        worker,
		"registry_live": a.registry != nil,
	})
}

func (a *app) handleOutbox(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	page := queryInt(r, "page", 1, 1, 1_000_000)
	pageSize := queryInt(r, "page_size", a.pageSize, 1, 200)

	events, total, err := a.fetchOutboxEvents(ctx, outboxFilters{
		Status: queryString(r, "status"),
		Topic:  queryString(r, "topic"),
		Query:  queryString(r, "q"),
		Limit:  pageSize,
		Offset: (page - 1) * pageSize,
	})
	if err != nil {
		dbError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"items":     events,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (a *app) handleOutboxDetail(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "outbox event id is required", "")
		return
	}

	event, err := a.fetchOutboxEvent(ctx, id)
	if err != nil {
		dbError(w, err)
		return
	}
	if event == nil {
		writeError(w, http.StatusNotFound, "outbox event not found",
			"Check the event ID from the Publishing page.")
		return
	}

	writeJSON(w, http.StatusOK, outboxDetail{Event: *event})
}

func (a *app) handleErrors(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	if a.db == nil {
		dbError(w, errors.New("database pool is not initialised"))
		return
	}

	limit := queryInt(r, "limit", 100, 1, 500)

	publicationErrors, err := a.fetchOutboxErrors(ctx, limit)
	if err != nil {
		dbError(w, fmt.Errorf("outbox errors: %w", err))
		return
	}

	var errorEventCount, strandedCount int
	if err := a.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox WHERE status = 'FAILED' OR last_error IS NOT NULL`,
	).Scan(&errorEventCount); err != nil {
		dbError(w, err)
		return
	}
	if err := a.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox WHERE status = 'FAILED' AND retry_count >= $1`,
		a.outboxMaxRetry,
	).Scan(&strandedCount); err != nil {
		dbError(w, err)
		return
	}

	expiredLeases, err := a.fetchExpiredLeases(ctx, limit)
	if err != nil {
		dbError(w, fmt.Errorf("expired leases: %w", err))
		return
	}

	failedJobs, _, err := a.fetchJobs(ctx, jobFilters{Status: "FAILED", Limit: limit})
	if err != nil {
		dbError(w, fmt.Errorf("failed jobs: %w", err))
		return
	}

	deadWorkers, err := a.fetchWorkersByStatus(ctx, "DEAD", limit)
	if err != nil {
		dbError(w, fmt.Errorf("dead workers: %w", err))
		return
	}

	stalePending, err := a.fetchStalePending(ctx, limit)
	if err != nil {
		dbError(w, fmt.Errorf("stale pending jobs: %w", err))
		return
	}

	missingLeases, err := a.fetchMissingLeases(ctx, limit)
	if err != nil {
		dbError(w, fmt.Errorf("missing leases: %w", err))
		return
	}

	status, statusErr := a.status.fetch(ctx)
	report := map[string]any{
		"generated_at":            time.Now().UTC(),
		"publication_errors":      publicationErrors,
		"publication_error_count": errorEventCount,
		"stranded_count":          strandedCount,
		"expired_leases":          expiredLeases,
		"failed_jobs":             failedJobs,
		"dead_workers":            deadWorkers,
		"stale_pending":           stalePending,
		"missing_leases":          missingLeases,
	}
	if statusErr != nil {
		report["scheduler_error"] = statusErr.Error()
	} else {
		report["scheduler"] = status
	}
	writeJSON(w, http.StatusOK, report)
}

func (a *app) fetchExpiredLeases(ctx context.Context, limit int) ([]leaseIssue, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT job_id::text, job_type, status, COALESCE(assigned_worker, ''), attempt,
		       attempt_started_at, lease_expiry, updated_at
		FROM jobs
		WHERE lease_expiry IS NOT NULL AND lease_expiry < NOW()
		  AND status IN ('DISPATCHED', 'PROCESSING')
		ORDER BY lease_expiry ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	now := time.Now().UTC()
	out := []leaseIssue{}
	for rows.Next() {
		var (
			l            leaseIssue
			assigned     string
			attemptStart sql.NullTime
			leaseExpiry  sql.NullTime
		)
		if err := rows.Scan(&l.JobID, &l.JobType, &l.Status, &assigned, &l.Attempt,
			&attemptStart, &leaseExpiry, &l.UpdatedAt); err != nil {
			return nil, err
		}
		if assigned != "" {
			l.AssignedWorker = &assigned
		}
		l.AttemptStartedAt = nullableTime(attemptStart)
		l.LeaseExpiry = nullableTime(leaseExpiry)
		if l.LeaseExpiry != nil {
			l.OverdueSeconds = int64(now.Sub(*l.LeaseExpiry).Seconds())
			if l.OverdueSeconds < 0 {
				l.OverdueSeconds = 0
			}
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (a *app) fetchStalePending(ctx context.Context, limit int) ([]jobView, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT job_id::text, job_type, status, COALESCE(worker_id, ''), attempt,
		       COALESCE(assigned_worker, ''), attempt_started_at, lease_expiry,
		       created_at, updated_at, COALESCE(LEFT(payload::text, 240), 'null')
		FROM jobs
		WHERE status = 'PENDING' AND created_at < NOW() - INTERVAL '2 minutes'
		ORDER BY created_at ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs, _, err := a.scanJobs(rows, false, limit)
	return jobs, err
}

func (a *app) fetchMissingLeases(ctx context.Context, limit int) ([]jobView, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT job_id::text, job_type, status, COALESCE(worker_id, ''), attempt,
		       COALESCE(assigned_worker, ''), attempt_started_at, lease_expiry,
		       created_at, updated_at, COALESCE(LEFT(payload::text, 240), 'null')
		FROM jobs
		WHERE status IN ('DISPATCHED', 'PROCESSING') AND lease_expiry IS NULL
		ORDER BY updated_at ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs, _, err := a.scanJobs(rows, false, limit)
	return jobs, err
}

func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	now := time.Now().UTC()
	dbReport := map[string]any{"status": "unhealthy"}
	if a.db != nil {
		start := time.Now()
		err := a.db.Ping(ctx)
		stats := a.db.Stats()
		dbReport = map[string]any{
			"status":           "healthy",
			"latency_ms":       float64(time.Since(start).Microseconds()) / 1000.0,
			"open_connections": stats.OpenConnections,
			"in_use":           stats.InUse,
			"idle":             stats.Idle,
		}
		if err != nil {
			dbReport["status"] = "unhealthy"
			dbReport["error"] = err.Error()
		}
	} else {
		dbReport["error"] = "database pool is not initialised"
	}

	status, statusErr := a.status.fetch(ctx)

	resp := map[string]any{
		"generated_at": now,
		"ui": map[string]any{
			"version":              uiVersion,
			"read_only":            true,
			"database_url":         redactURL(a.databaseURL),
			"scheduler_status_url": a.schedulerStatus,
			"config_path":          a.configPath,
			"port":                 a.port,
		},
		"database": dbReport,
	}
	if statusErr != nil {
		resp["scheduler_error"] = statusErr.Error()
	} else {
		resp["scheduler"] = status
	}

	writeJSON(w, http.StatusOK, resp)
}

func (a *app) handleConfig(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()

	status, statusErr := a.status.fetch(ctx)

	config := map[string]any{
		"generated_at": time.Now().UTC(),
		"ui": map[string]any{
			"version":               uiVersion,
			"read_only":             true,
			"port":                  a.port,
			"page_size":             a.pageSize,
			"database_url":          redactURL(a.databaseURL),
			"scheduler_status_url":  a.schedulerStatus,
			"scheduler_config_path": a.configPath,
		},
		"retry": map[string]any{
			"enabled":            a.retryEnabled,
			"max_job_attempts":   a.maxJobAttempts,
			"outbox_max_retries": a.outboxMaxRetry,
		},
		"job_statuses":    []string{"PENDING", "DISPATCHED", "PROCESSING", "SUCCEEDED", "FAILED"},
		"outbox_statuses": []string{"PENDING", "PUBLISHED", "FAILED"},
	}
	if statusErr != nil {
		config["scheduler_error"] = statusErr.Error()
	} else {
		config["scheduler"] = status
	}
	writeJSON(w, http.StatusOK, config)
}

// ---------------------------------------------------------------------------
// Small shared helpers
// ---------------------------------------------------------------------------

func (a *app) countBy(ctx context.Context, query string) (map[string]int, error) {
	rows, err := a.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]int{}
	for rows.Next() {
		var key string
		var count int
		if err := rows.Scan(&key, &count); err != nil {
			return nil, err
		}
		out[key] = count
	}
	return out, rows.Err()
}

func (a *app) distinct(ctx context.Context, query string) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []string{}
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		if value != "" {
			out = append(out, value)
		}
	}
	return out, rows.Err()
}

func sumCounts(m map[string]int) int {
	total := 0
	for _, v := range m {
		total += v
	}
	return total
}
