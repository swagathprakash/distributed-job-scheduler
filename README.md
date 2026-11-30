# Distributed Job Scheduler

A simple, learning-first distributed job scheduler written in Go.

## Architecture Overview

- **Kafka**: Asynchronous communication backbone for job submissions (`job-submissions`), job assignments (`jobs.<job_type>`), and job outcomes (`job-results`). Ran in KRaft mode.
- **PostgreSQL**: Authoritative state store for jobs, workers, and capability mappings (using `database/sql` and `pgx` driver).
- **gRPC**: Synchronous unary control-plane for worker registration.

## Project Layout

- `cmd/scheduler`: Scheduler entrypoint.
- `cmd/worker`: Mock worker entrypoint.
- `internal/config`: Environment and application configuration handling.
- `internal/logger`: Structured logging interface wrapping `log/slog`.
- `ui/`: Read-only operations dashboard, served by the scheduler's HTTP server
  at `/ui/` (see `ui/README.md` for features, APIs, and local setup).
- `proto/`: Protocol Buffer definitions for gRPC communication.

## CI/CD

- `jenkins/Jenkinsfile`: application pipeline. Runs `gofmt`, `go vet`, and
  `go test ./...`, builds and pushes the scheduler image to ECR, deploys to
  EC2, verifies `/health`, and rolls back to the previous image on failure.
- `jenkins/Jenkinsfile.migrate`: migration-only pipeline. Applies pending
  Goose migrations through the `scheduler-migrations` Jenkins job without
  rebuilding or redeploying the scheduler.

See `docs/JENKINS_VERIFICATION.md` for the step-by-step verification guide
and `.guide/DEPLOYMENT_GUIDE.md` for the full deployment procedure.
