package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

// newUIMountServer builds the real HTTP server (on an ephemeral port) so the
// /ui mount and StripPrefix wiring are exercised end to end.
func newUIMountServer(t *testing.T) *httpServer {
	t.Helper()

	srv, err := New(Config{
		Port:      0,
		DB:        &mockDB{},
		Registry:  worker_registry.NewRegistry(),
		Config:    &config.SchedulerConfig{HTTPPort: 8081},
		Logger:    &nopLogger{},
		StartTime: time.Now(),
	})
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}

	hs, ok := srv.(*httpServer)
	if !ok {
		t.Fatalf("expected *httpServer, got %T", srv)
	}
	t.Cleanup(func() {
		_ = hs.listener.Close()
	})
	return hs
}

type nopLogger struct{}

func (nopLogger) Info(string, ...any)  {}
func (nopLogger) Warn(string, ...any)  {}
func (nopLogger) Error(string, ...any) {}
func (nopLogger) Debug(string, ...any) {}

func TestUIMountedOnExistingHTTPHandler(t *testing.T) {
	hs := newUIMountServer(t)
	handler := hs.server.Handler

	t.Run("index is served at /ui/", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/", nil))

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "Distributed Job Scheduler") {
			t.Fatalf("expected dashboard HTML, got %q", rec.Body.String())
		}
	})

	t.Run("static assets are served", func(t *testing.T) {
		cases := map[string]string{
			"/ui/styles.css": "text/css",
			"/ui/app.js":     "javascript",
		}
		for path, wantType := range cases {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s: expected 200, got %d", path, rec.Code)
			}
			if got := rec.Header().Get("Content-Type"); !strings.Contains(strings.ToLower(got), wantType) {
				t.Fatalf("GET %s: expected content type %q, got %q", path, wantType, got)
			}
		}
	})

	t.Run("/ui redirects to /ui/", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui", nil))

		if rec.Code != http.StatusTemporaryRedirect {
			t.Fatalf("expected 307, got %d", rec.Code)
		}
		if loc := rec.Header().Get("Location"); loc != "/ui/" {
			t.Fatalf("expected Location /ui/, got %q", loc)
		}
	})

	t.Run("UI API is read-only", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ui/api/jobs", strings.NewReader("{}")))

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405, got %d", rec.Code)
		}
		if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
			t.Fatalf("expected Allow: GET, got %q", allow)
		}

		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("expected JSON error body: %v", err)
		}
		if body["error"] == "" {
			t.Fatalf("expected structured error, got %#v", body)
		}
	})

	t.Run("health endpoint works through the mount", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/api/health", nil))

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode health: %v", err)
		}
		if body["ui"] == nil {
			t.Fatalf("expected ui config in health payload, got %#v", body)
		}
	})

	t.Run("existing root still serves scheduler status", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))

		if rec.Code != http.StatusOK && rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 200 or 503 from /health, got %d", rec.Code)
		}
	})
}
