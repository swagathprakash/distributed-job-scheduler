# Load environment variables from local.env if it exists
-include local.env
export $(shell sed 's/=.*//' local.env 2>/dev/null)

DATABASE_URL ?= postgres://postgres:postgres@localhost:5432/scheduler?sslmode=disable
MIGRATIONS_DIR := migrations

.PHONY: help db-up db-down migrate-up migrate-down migrate-status migrate-create proto run-scheduler run-worker

help:
	@echo "Available commands:"
	@echo "  db-up          - Start postgres container via docker-compose"
	@echo "  db-down        - Stop postgres container"
	@echo "  migrate-up     - Run all up migrations"
	@echo "  migrate-down   - Rollback 1 migration"
	@echo "  migrate-status - Check goose migration status"
	@echo "  migrate-create - Create a new migration file (usage: make migrate-create name=migration_name)"
	@echo "  proto          - Generate Go code from protobuf files"
	@echo "  run-scheduler  - Run scheduler service"
	@echo "  run-worker     - Run worker service"

db-up:
	docker compose up -d postgres

db-down:
	docker compose down

migrate-up:
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" up

migrate-down:
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down

migrate-status:
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" status

migrate-create:
	goose -dir $(MIGRATIONS_DIR) create $(name) sql

proto:
	PATH=$$PATH:$(HOME)/.local/bin:$(HOME)/go/bin:$(HOME)/sdk/go1.27.0/bin protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/*.proto

run-scheduler:
	go run cmd/scheduler/main.go

run-worker:
	go run cmd/worker/main.go
