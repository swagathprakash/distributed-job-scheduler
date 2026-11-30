// Package ui provides a small, read-only web UI for the distributed job
// scheduler.
//
// The package is intentionally separate from the scheduler's domain code: it
// only reads the existing PostgreSQL tables and the in-memory worker registry,
// and it is mounted on the scheduler's existing HTTP server at /ui/.
//
// It does not write to the database. POST/PUT actions (manual retry, manual
// publish) are intentionally out of scope for now.
package ui

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

//go:embed web/*
var embeddedWeb embed.FS

const uiVersion = "1.0.0"

// PathPrefix is where the UI is mounted by the scheduler HTTP server.
const PathPrefix = "/ui"

// Config is the only coupling point between the scheduler and the UI.
// The scheduler's HTTP server passes its existing dependencies here.
type Config struct {
	DB        db.DB
	Registry  worker_registry.Registry
	Scheduler *config.SchedulerConfig
	StatusURL string
	Logger    logger.Logger
}

type app struct {
	db       db.DB
	registry worker_registry.Registry
	status   *statusClient

	databaseURL     string
	configPath      string
	port            int
	maxJobAttempts  int
	outboxMaxRetry  int
	retryEnabled    bool
	pageSize        int
	schedulerStatus string
}

// New creates the UI HTTP handler. It is mounted by the scheduler's existing
// HTTP server, for example:
//
//	uiHandler, err := ui.New(ui.Config{DB: db, Registry: reg, Scheduler: cfg})
//	mux.Handle("/ui/", http.StripPrefix("/ui", uiHandler))
func New(cfg Config) (http.Handler, error) {
	appCfg := &app{
		db:              cfg.DB,
		registry:        cfg.Registry,
		pageSize:        envInt("UI_PAGE_SIZE", 25),
		maxJobAttempts:  3,
		outboxMaxRetry:  5,
		retryEnabled:    true,
		configPath:      env("SCHEDULER_CONFIG_PATH", "internal/config/config.json"),
		schedulerStatus: strings.TrimSpace(cfg.StatusURL),
	}

	if cfg.Scheduler != nil {
		appCfg.port = cfg.Scheduler.HTTPPort
		appCfg.databaseURL = cfg.Scheduler.DatabaseURL
		if cfg.Scheduler.Retry.MaxJobAttempts > 0 {
			appCfg.maxJobAttempts = cfg.Scheduler.Retry.MaxJobAttempts
		}
		if cfg.Scheduler.Outbox.MaxRetries > 0 {
			appCfg.outboxMaxRetry = cfg.Scheduler.Outbox.MaxRetries
		}
		appCfg.retryEnabled = cfg.Scheduler.Retry.Enabled
	}
	if appCfg.port <= 0 {
		appCfg.port = 8081
	}
	if appCfg.schedulerStatus == "" {
		appCfg.schedulerStatus = fmt.Sprintf("http://127.0.0.1:%d/status", appCfg.port)
	}
	if appCfg.pageSize < 5 {
		appCfg.pageSize = 5
	}
	if appCfg.pageSize > 200 {
		appCfg.pageSize = 200
	}

	appCfg.status = &statusClient{
		url: appCfg.schedulerStatus,
		http: &http.Client{
			Timeout: 4 * time.Second,
		},
	}

	if cfg.Logger != nil {
		cfg.Logger.Info("Scheduler UI enabled", "path", PathPrefix+"/", "read_only", true)
	}

	mux := http.NewServeMux()
	appCfg.registerAPIRoutes(mux)

	webFS, err := fs.Sub(embeddedWeb, "web")
	if err != nil {
		return nil, fmt.Errorf("load embedded UI assets: %w", err)
	}
	mux.Handle("/", http.FileServer(http.FS(webFS)))

	return corsMiddleware(readOnlyMiddleware(mux), newCORSConfig()), nil
}

// ---------------------------------------------------------------------------
// Cross-origin support (needed when the UI is hosted on GitHub Pages)
// ---------------------------------------------------------------------------

// corsConfig is built from UI_CORS_ALLOWED_ORIGINS, a comma-separated list of
// exact origins, for example:
//
//	UI_CORS_ALLOWED_ORIGINS=https://swagathprakash.github.io,https://ops.example.com
//
// An empty value means cross-origin requests are not specially permitted
// (the embedded /ui/ deployment is same-origin and needs no CORS headers).
// '*' allows any origin; use it only if the API is protected another way.
type corsConfig struct {
	allowedOrigins   map[string]bool
	allowAll         bool
	allowCredentials bool
}

func newCORSConfig() corsConfig {
	cfg := corsConfig{
		allowedOrigins:   map[string]bool{},
		allowCredentials: strings.EqualFold(strings.TrimSpace(os.Getenv("UI_CORS_ALLOW_CREDENTIALS")), "true"),
	}
	for _, raw := range strings.Split(os.Getenv("UI_CORS_ALLOWED_ORIGINS"), ",") {
		origin := strings.TrimSuffix(strings.TrimSpace(raw), "/")
		if origin == "" {
			continue
		}
		if origin == "*" {
			cfg.allowAll = true
			continue
		}
		cfg.allowedOrigins[origin] = true
	}
	return cfg
}

func (c corsConfig) allows(origin string) bool {
	if c.allowAll {
		return true
	}
	return c.allowedOrigins[strings.TrimSuffix(origin, "/")]
}

func corsMiddleware(next http.Handler, cfg corsConfig) http.Handler {
	if !cfg.allowAll && len(cfg.allowedOrigins) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSuffix(r.Header.Get("Origin"), "/")
		if origin != "" && cfg.allows(origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Accept")
			w.Header().Set("Access-Control-Max-Age", "600")
			if cfg.allowCredentials {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}

			// GET with only Accept is a simple request and needs no preflight,
			// but answer OPTIONS anyway so stricter proxies/clients work.
			if r.Method == http.MethodOptions && strings.HasPrefix(r.URL.Path, "/api/") {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (a *app) registerAPIRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/overview", a.handleOverview)
	mux.HandleFunc("GET /api/facets", a.handleFacets)

	mux.HandleFunc("GET /api/jobs", a.handleJobs)
	mux.HandleFunc("GET /api/jobs/{id}", a.handleJobDetail)

	mux.HandleFunc("GET /api/workers", a.handleWorkers)
	mux.HandleFunc("GET /api/workers/{id}", a.handleWorkerDetail)

	mux.HandleFunc("GET /api/outbox", a.handleOutbox)
	mux.HandleFunc("GET /api/outbox/{id}", a.handleOutboxDetail)

	mux.HandleFunc("GET /api/errors", a.handleErrors)
	mux.HandleFunc("GET /api/health", a.handleHealth)
	mux.HandleFunc("GET /api/config", a.handleConfig)

	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "unknown UI API endpoint",
			"See ui/README.md for the available read-only endpoints.")
	})
}

// readOnlyMiddleware makes the read-only contract explicit.
func readOnlyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") && r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed,
				"the UI is read-only",
				"POST/PUT actions (manual retry, manual publish) are intentionally not implemented yet")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---------------------------------------------------------------------------
// Scheduler /status client (used for health and runtime configuration)
// ---------------------------------------------------------------------------

type statusClient struct {
	url  string
	http *http.Client
}

type schedulerStatus struct {
	Service   string `json:"service"`
	Status    string `json:"status"`
	Version   string `json:"version"`
	Uptime    string `json:"uptime"`
	StartedAt string `json:"started_at"`
	Timestamp string `json:"timestamp"`

	Database struct {
		Status    string  `json:"status"`
		LatencyMs float64 `json:"latency_ms"`
		Error     string  `json:"error,omitempty"`
	} `json:"database"`

	Kafka struct {
		Status    string  `json:"status"`
		Brokers   string  `json:"brokers"`
		LatencyMs float64 `json:"latency_ms"`
		Error     string  `json:"error,omitempty"`
	} `json:"kafka"`

	Workers struct {
		ActiveCount int              `json:"active_count"`
		Workers     []registryWorker `json:"workers"`
	} `json:"workers"`

	Outbox struct {
		StrandedCount int `json:"stranded_count"`
	} `json:"outbox"`

	Configuration struct {
		GRPCPort           int    `json:"grpc_port"`
		HTTPPort           int    `json:"http_port"`
		RetryEnabled       bool   `json:"retry_enabled"`
		MaxRetryAttempts   int    `json:"max_retry_attempts"`
		JobSubmissionTopic string `json:"job_submission_topic"`
		JobResultTopic     string `json:"job_result_topic"`
	} `json:"configuration"`
}

type registryWorker struct {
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

func (c *statusClient) fetch(ctx context.Context) (*schedulerStatus, error) {
	if c == nil || c.url == "" {
		return nil, fmt.Errorf("scheduler status URL is not configured")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("scheduler /status unreachable: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("reading scheduler /status: %w", err)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable {
		return nil, fmt.Errorf("scheduler /status returned HTTP %d", resp.StatusCode)
	}

	var status schedulerStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return nil, fmt.Errorf("decoding scheduler /status: %w", err)
	}
	return &status, nil
}

// liveWorkers returns the scheduler's in-memory registry keyed by worker ID.
// Using the registry directly avoids an unnecessary HTTP round-trip.
func (a *app) liveWorkers() map[string]registryWorker {
	out := map[string]registryWorker{}
	if a.registry == nil {
		return out
	}
	for _, w := range a.registry.ListWorkers() {
		out[w.WorkerID] = registryWorker{
			WorkerID:           w.WorkerID,
			Hostname:           w.Hostname,
			Capabilities:       w.Capabilities,
			Concurrency:        w.Concurrency,
			Version:            w.Version,
			Metadata:           w.Metadata,
			Status:             w.Status,
			LastSeen:           w.LastSeen,
			ActiveJobIDs:       w.ActiveJobIDs,
			CurrentConcurrency: w.CurrentConcurrency,
		}
	}
	return out
}

func (a *app) activeWorkerCount() int {
	if a.registry == nil {
		return 0
	}
	return len(a.registry.ListWorkers())
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

func env(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	return u.String()
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(value)
}

func writeError(w http.ResponseWriter, code int, message, hint string) {
	payload := map[string]string{"error": message}
	if hint != "" {
		payload["hint"] = hint
	}
	writeJSON(w, code, payload)
}

func dbError(w http.ResponseWriter, err error) {
	writeError(w, http.StatusInternalServerError, err.Error(),
		"Check the scheduler logs and PostgreSQL connectivity. The UI reads the same scheduler database.")
}

func requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 8*time.Second)
}

func queryString(r *http.Request, key string) string {
	return strings.TrimSpace(r.URL.Query().Get(key))
}

func queryInt(r *http.Request, key string, fallback, min, max int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

func nullableString(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

func nullableTime(v sql.NullTime) *time.Time {
	if !v.Valid {
		return nil
	}
	t := v.Time
	return &t
}

func splitCapabilities(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func preview(raw string, limit int) string {
	raw = strings.TrimSpace(raw)
	if len(raw) <= limit {
		return raw
	}
	return raw[:limit] + "..."
}
