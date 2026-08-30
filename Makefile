include local.env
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
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down-to 0 || goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down 1

migrate-down-1:
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down

migrate-status:
	goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" status

migrate-create:
	@if [ -z "$(name)" ]; then echo "Error: 'name' is required. Example: make migrate-create name=add_column"; exit 1; fi
	goose -dir $(MIGRATIONS_DIR) create $(name) sql

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/*.proto

run-scheduler:
	go run cmd/scheduler/main.go

run-worker:
	go run cmd/worker/main.go
