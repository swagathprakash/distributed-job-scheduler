# Scheduler Web UI

A small, read-only dashboard for the distributed job scheduler, served by the
scheduler's **existing HTTP server** at:

```
http://localhost:8081/ui/
```

No separate process, port, database, package manager, frontend build, or
additional dependency is required. All UI code lives in this `ui/` directory.
The scheduler's domain code, Kafka flows, gRPC API, and migrations are
untouched.

---

## 1. What the UI shows

### Overview
- Total jobs and counts by status (`PENDING`, `DISPATCHED`, `PROCESSING`,
  `SUCCEEDED`, `FAILED`).
- Job-type distribution.
- Active in-memory workers and persisted worker counts.
- Outbox (Kafka publishing) status counts: pending, published, failed.
- Attention counters: stranded outbox events, publish errors, expired
  dispatch/processing leases, stale pending jobs, dead workers.
- Scheduler `/status` health (database, Kafka, uptime, in-memory workers).
- Latest 8 jobs.

### Jobs
- Paginated, filterable job list:
  - filter by status, job type, worker
  - search by job ID, job type, or payload text
  - sort by updated/created/attempt/status/job type
  - page size 25/50/100
- Columns show status, job ID, type, worker, attempt vs. max attempts,
  retries remaining, lease state, created, updated.
- Job detail page:
  - full job information and lease timestamps
  - attempt / max attempts / retries remaining
  - worker details (if the worker still exists)
  - full job payload (pretty-printed JSON)
  - all related outbox/Kafka publish events, including retry count,
    next retry time, publish latency, and the full `last_error`
  - warnings when a lease expired or the job failed

### Workers
- Persisted worker registrations merged with the scheduler's live in-memory
  registry:
  - live/offline indicator and DB status
  - hostname, version, concurrency (current / max)
  - capabilities
  - job counts per status
  - last seen and updated timestamps
- Worker detail page:
  - full registration metadata
  - current live registry status and active job IDs
  - recent jobs handled by the worker
  - worker metadata JSON

### Publishing (transactional outbox)
- Paginated outbox events with filters for status (`PENDING`, `PUBLISHED`,
  `FAILED`, `STRANDED`), topic, and free-text search.
- Shows retry count vs. max retries, last error, created/published times,
  and publish latency.
- Outbox event detail page with the full error and published Kafka message
  payload.

### Errors & Alerts
A single page for operational problems:
- Outbox publish errors and stranded events (`last_error` is shown in full).
- Jobs with expired `DISPATCHED` / `PROCESSING` leases, including overdue time.
- Terminal `FAILED` jobs.
- `DEAD` workers.
- `PENDING` jobs older than 2 minutes.
- `DISPATCHED` / `PROCESSING` jobs with no lease.
- Scheduler-reported database/Kafka errors and unreachable `/status`.

> **Limitation:** the scheduler currently stores only the `FAILED` status and
> attempt count for worker execution failures. It does **not** persist the
> worker's execution error text. For those errors, check the scheduler logs or
> the `job-results-dlq` Kafka topic. Publish errors *are* persisted and are
> shown in the UI (`outbox.last_error`).

### Health & Config
- UI database health and connection pool stats.
- Scheduler `/status` (service status, uptime, DB/Kafka latency, ports).
- Effective retry configuration (`retry.enabled`, `max_job_attempts`,
  `outbox.max_retries`).
- Read-only UI runtime configuration (redacted DB URL, status URL, config path).
- Raw health/config JSON for debugging.

All data views auto-refresh on demand. An optional **Auto 15s** toggle
refreshes the current page every 15 seconds.

---

## 2. Tools and technology

| Concern | Choice | Why |
|---|---|---|
| Language | Go | Same language/module as the scheduler; no new runtime |
| HTTP | Go standard library `net/http` | No framework needed |
| Database | `database/sql` + existing `pgx/v5` driver | Reuses the scheduler's existing DB pool and dependency |
| API | Read-only JSON endpoints under `/ui/api/...` | Contained in the `ui` package |
| Frontend | Plain HTML + CSS + vanilla JavaScript | No npm, no bundler, no build step |
| Assets | Go `embed` | Single binary; assets served directly from the scheduler |
| Styling | Hand-written Jenkins-inspired CSS | Minimal, compact, familiar operations look |

There are **no new Go module dependencies** and **no frontend dependencies**.

---

## 3. Directory layout and integration

```
distributed-job-scheduler/
├── internal/httpserver/server.go   # existing server: mounts the UI at /ui/
├── ui/
│   ├── ui.go                       # UI config, routes, status client, mounting
│   ├── api.go                      # read-only JSON API handlers + SQL queries
│   ├── web/
│   │   ├── index.html              # dashboard shell
│   │   ├── styles.css              # Jenkins-inspired styling
│   │   └── app.js                  # hash-routed SPA, no build step
│   └── README.md                   # this document
```

The only change outside `ui/` is a small integration block in
`internal/httpserver/server.go`:

```go
uiHandler, err := ui.New(ui.Config{
    DB:        cfg.DB,
    Registry:  cfg.Registry,
    Scheduler: cfg.Config,
    StatusURL: fmt.Sprintf("http://127.0.0.1:%d/status", cfg.Port),
    Logger:    cfg.Logger,
})
mux.Handle("/ui/", http.StripPrefix("/ui", uiHandler))
```

`cmd/scheduler/main.go` is unchanged.

The UI:
- reuses the scheduler's existing PostgreSQL connection pool
- reads the existing in-memory worker registry
- proxies the existing `GET /status` endpoint for health display
- performs **no writes** and never mutates scheduler state

---

## 4. API reference (read-only)

All endpoints are relative to `/ui/api`. Only `GET` is allowed. Non-GET
requests return HTTP 405 with a JSON error.

| Endpoint | Description |
|---|---|
| `GET /ui/api/overview` | Dashboard summary: job/worker/outbox counts, leases, retry config, health |
| `GET /ui/api/facets` | Distinct job types, workers, outbox topics; known statuses |
| `GET /ui/api/jobs?status=&job_type=&worker=&q=&sort=&dir=&page=&page_size=` | Paginated jobs |
| `GET /ui/api/jobs/{job_id}` | Job detail + related outbox events + worker summary |
| `GET /ui/api/workers` | Workers from PostgreSQL merged with in-memory registry |
| `GET /ui/api/workers/{worker_id}` | Worker detail, job counts, active jobs, recent jobs |
| `GET /ui/api/outbox?status=&topic=&q=&page=&page_size=` | Paginated outbox events; `status=STRANDED` is supported |
| `GET /ui/api/outbox/{event_id}` | Outbox event detail with full error and payload |
| `GET /ui/api/errors?limit=100` | Publication errors, expired leases, failed jobs, dead workers, stale/missing leases |
| `GET /ui/api/health` | UI DB health + scheduler `/status` |
| `GET /ui/api/config` | UI config + effective retry limits + scheduler config |

Errors always use a JSON body:

```json
{
  "error": "human readable message",
  "hint": "what to check next"
}
```

The UI surfaces both fields in an error banner, and also displays operational
errors inline (outbox `last_error`, expired leases, dead workers, health errors).

---

## 5. Run it locally — step by step

### Prerequisites
- Go 1.27+ (same as the scheduler)
- Docker (for PostgreSQL and Kafka) or an existing local PostgreSQL/Kafka
- `goose` for migrations, if the database is not migrated yet

### Step 1 — Start PostgreSQL and Kafka

From the repository root:

```bash
cd distributed-job-scheduler
docker compose up -d postgres kafka
```

Or, for PostgreSQL only:

```bash
make db-up
```

### Step 2 — Apply migrations

```bash
make migrate-up
```

Equivalent:

```bash
goose -dir migrations postgres \
  "postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable" up
```

### Step 3 — Start the scheduler (this also starts the UI)

```bash
cd distributed-job-scheduler

DATABASE_URL="postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable" \
KAFKA_BROKERS="localhost:9094" \
SCHEDULER_CONFIG_PATH="internal/config/config.json" \
go run ./cmd/scheduler
```

Or use `make run-scheduler`, which includes `local.env` and points at the
checked-in `internal/config/config.json`.

Wait until you see:

```text
Scheduler UI enabled  path=/ui/  read_only=true
HTTP status server listening  port=8081
```

### Step 4 — Open the UI

```
http://localhost:8081/ui/
```

The raw scheduler status endpoint remains available at
`http://localhost:8081/status`.

### Step 5 (optional) — Generate data

Start one or more workers:

```bash
SCHEDULER_TARGET="localhost:50051" \
KAFKA_BROKERS="localhost:9094" \
WORKER_ID="worker-1" \
WORKER_CAPABILITIES="video_processing" \
WORKER_CONCURRENCY=2 \
go run ./cmd/worker
```

Submit jobs:

```bash
go run ./cmd/test-client -brokers "localhost:9094" -type video_processing -count 3
```

Then refresh the UI. Scheduled jobs move through `PENDING` → `DISPATCHED` →
`PROCESSING` → `SUCCEEDED`/`FAILED`; the Publishing tab shows the matching
outbox rows.

### Docker Compose variant

The existing compose file already exposes the scheduler's HTTP port 8081:

```bash
docker compose up -d --build postgres kafka scheduler
# open http://localhost:8081/ui/
```

The UI assets are embedded into the scheduler binary at build time.

---

## 6. Configuration

The UI reuses the scheduler's configuration. Extra knobs:

| Variable | Default | Description |
|---|---|---|
| `UI_PAGE_SIZE` | `25` | Default page size for Jobs and Publishing (clamped to 5–200) |
| `UI_CORS_ALLOWED_ORIGINS` | empty | Comma-separated exact origins allowed to call `/ui/api/*` from a different origin (e.g. GitHub Pages). Empty means same-origin only. |
| `UI_CORS_ALLOW_CREDENTIALS` | `false` | Add `Access-Control-Allow-Credentials: true` for cookie/basic-auth proxies. Requires explicit origins, never `*`. |

For static hosting (GitHub Pages), asset URLs are relative and the backend
base URL comes from `ui/web/config.js`, `?apiBase=`/`?statusUrl=` query
parameters, or the **Backend connection** form on the Health & Config tab
(browser localStorage). Same-origin defaults are used when served by the
scheduler itself.

It also displays (does not modify) these scheduler values:
- `DATABASE_URL`
- `SCHEDULER_CONFIG_PATH`
- `retry.enabled`, `retry.max_job_attempts`, `outbox.max_retries`
- scheduler HTTP/gRPC ports and Kafka brokers

The UI health page calls the scheduler's own
`http://127.0.0.1:<SCHEDULER_HTTP_PORT>/status` endpoint.

---

## 7. Read-only design and security notes

- The UI is intentionally read-only. The only `POST`/`PUT` future candidates
  (manual job retry, manual outbox republish) are not implemented.
- Non-GET requests to `/ui/api/*` return `405 Method Not Allowed`.
- There is no authentication. The UI is intended for local development or a
  trusted internal network. Do not expose port 8081 publicly without adding
  authentication/authorization at a reverse proxy.
- The database URL shown in the UI is redacted (password removed).
- All dynamic values are HTML-escaped in the frontend before rendering.

---

## 8. Troubleshooting

| Symptom | Check |
|---|---|
| `http://localhost:8081/ui/` shows connection refused | Scheduler is not running or port 8081 is blocked |
| Page loads but shows a database error banner | PostgreSQL is down, `DATABASE_URL` is wrong, or migrations were not applied |
| Scheduler exits with `load scheduler config ... no such file` | `SCHEDULER_CONFIG_PATH` must point to an existing file; the checked-in value is `internal/config/config.json` |
| Top-right health says `Degraded` | Usually Kafka is down; jobs can still be viewed from PostgreSQL |
| Workers show `offline` | Worker is not in the scheduler's in-memory registry; the persisted row still appears |
| Operating system view has no jobs | Submit jobs via `cmd/test-client` and make sure a worker is registered for the job type |
| Job is `FAILED` but no error text appears | The scheduler does not persist execution error text; check scheduler logs or `job-results-dlq` |
| Outbox event is `STRANDED` | It exceeded `outbox.max_retries`; check Kafka connectivity and scheduler outbox logs |

---

## 9. Future POST/PUT work

When manual actions are added later, keep them inside this `ui` package and
remove the read-only middleware only for the specific new routes. Suggested
endpoints:

- `POST /ui/api/jobs/{job_id}/retry` — re-dispatch a terminal `FAILED` job
  through the existing transactional outbox path.
- `POST /ui/api/outbox/{event_id}/republish` — reset a stranded outbox event
  for normal publisher retry.

These should call existing scheduler use cases instead of writing SQL directly,
so state transitions, leases, and retry semantics stay consistent.
