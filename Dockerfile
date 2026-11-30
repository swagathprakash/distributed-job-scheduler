FROM golang:1.27.1-alpine AS builder
RUN apk add --no-cache git

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-s -w" \
    -o /scheduler \
    ./cmd/scheduler/main.go

FROM alpine:3.24
RUN apk add --no-cache ca-certificates tzdata
RUN addgroup -S scheduler && adduser -S scheduler -G scheduler

WORKDIR /app
COPY --from=builder /scheduler /app/scheduler
COPY --from=builder --chown=scheduler:scheduler /app/internal/config/config.json /app/internal/config/config.json
RUN chown scheduler:scheduler /app/scheduler
USER scheduler
EXPOSE 50051 8081

ENTRYPOINT ["/app/scheduler"]