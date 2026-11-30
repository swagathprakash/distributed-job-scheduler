package ui

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

func newTestHandler(t *testing.T) http.Handler {
	t.Helper()
	handler, err := New(Config{
		Registry:  worker_registry.NewRegistry(),
		Scheduler: &config.SchedulerConfig{HTTPPort: 8081},
		StatusURL: "http://127.0.0.1:1/status", // deliberately unreachable/fast-fail
	})
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	return handler
}

func TestUIServesStaticAssets(t *testing.T) {
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	cases := []struct {
		path        string
		contentType string
		contains    string
	}{
		{"/", "text/html", "Distributed Job Scheduler"},
		{"/styles.css", "text/css", ".topbar"},
		{"/app.js", "javascript", "renderRoute"},
	}

	for _, tc := range cases {
		resp, err := http.Get(server.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: expected 200, got %d", tc.path, resp.StatusCode)
		}
		if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), tc.contentType) {
			t.Errorf("GET %s: expected content-type %q, got %q", tc.path, tc.contentType, resp.Header.Get("Content-Type"))
		}
		if !strings.Contains(string(body), tc.contains) {
			t.Errorf("GET %s: expected body to contain %q", tc.path, tc.contains)
		}
	}
}

func TestUIRejectsWrites(t *testing.T) {
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	req, _ := http.NewRequest(http.MethodPost, server.URL+"/api/jobs", strings.NewReader("{}"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/jobs: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Allow") != http.MethodGet {
		t.Errorf("expected Allow: GET, got %q", resp.Header.Get("Allow"))
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body["error"] == "" {
		t.Errorf("expected JSON error message, got %#v", body)
	}
}

func TestUIDatabaseRoutesReturnJSONErrorWithoutDB(t *testing.T) {
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	for _, path := range []string{"/api/overview", "/api/jobs", "/api/workers", "/api/outbox", "/api/errors"} {
		resp, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		var body map[string]string
		decodeErr := json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusInternalServerError {
			t.Errorf("GET %s: expected 500, got %d", path, resp.StatusCode)
		}
		if decodeErr != nil {
			t.Errorf("GET %s: expected JSON error, decode failed: %v", path, decodeErr)
		}
		if body["error"] == "" || body["hint"] == "" {
			t.Errorf("GET %s: expected error and hint, got %#v", path, body)
		}
	}
}

func TestUIHealthWorksWithoutDB(t *testing.T) {
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	resp, err := http.Get(server.URL + "/api/health")
	if err != nil {
		t.Fatalf("GET /api/health: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode health response: %v", err)
	}
	db, ok := body["database"].(map[string]any)
	if !ok || db["status"] != "unhealthy" {
		t.Errorf("expected unhealthy database status, got %#v", body["database"])
	}
	if body["scheduler_error"] == nil {
		t.Errorf("expected scheduler_error for unreachable status URL")
	}
}

func TestUICORSAllowsConfiguredOriginAndPreflight(t *testing.T) {
	t.Setenv("UI_CORS_ALLOWED_ORIGINS", "https://swagathprakash.github.io, https://ops.example.com/")
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	req, _ := http.NewRequest(http.MethodOptions, server.URL+"/api/overview", nil)
	req.Header.Set("Origin", "https://swagathprakash.github.io")
	req.Header.Set("Access-Control-Request-Method", "GET")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("OPTIONS /api/overview: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for preflight, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "https://swagathprakash.github.io" {
		t.Errorf("unexpected Access-Control-Allow-Origin: %q", got)
	}
	if got := resp.Header.Get("Access-Control-Allow-Methods"); !strings.Contains(got, "GET") {
		t.Errorf("unexpected Access-Control-Allow-Methods: %q", got)
	}
}

func TestUICORSRejectsUnknownOrigin(t *testing.T) {
	t.Setenv("UI_CORS_ALLOWED_ORIGINS", "https://swagathprakash.github.io")
	server := httptest.NewServer(newTestHandler(t))
	defer server.Close()

	req, _ := http.NewRequest(http.MethodGet, server.URL+"/api/health", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/health: %v", err)
	}
	defer resp.Body.Close()

	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("expected no CORS header for unknown origin, got %q", got)
	}
}
