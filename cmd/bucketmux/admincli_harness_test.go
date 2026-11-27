package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const testAdminPassword = "admin-pass-sentinel"

type recordedRequest struct {
	Method        string
	Path          string
	Query         string
	Header        http.Header
	Body          []byte
	ContentLength int64
}

type fakeResponse struct {
	status int
	body   string
}

// fakeAdmin is an in-memory stand-in for the admin API. Routes are keyed by
// "METHOD /path"; unknown routes answer 404.
type fakeAdmin struct {
	mu       sync.Mutex
	routes   map[string]fakeResponse
	requests []recordedRequest
	server   *httptest.Server
}

func newFakeAdmin(t *testing.T, routes map[string]fakeResponse) *fakeAdmin {
	t.Helper()
	fake := &fakeAdmin{routes: routes}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fake.mu.Lock()
		fake.requests = append(fake.requests, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body, ContentLength: r.ContentLength})
		response, ok := fake.routes[r.Method+" "+r.URL.Path]
		fake.mu.Unlock()
		user, password, _ := r.BasicAuth()
		if user != "admin" || password != testAdminPassword {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if !ok {
			http.Error(w, "no fake route", http.StatusNotFound)
			return
		}
		if response.body != "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(response.status)
		_, _ = w.Write([]byte(response.body))
	}))
	t.Cleanup(fake.server.Close)
	t.Setenv("BUCKETMUX_ADMIN_URL", fake.server.URL)
	t.Setenv("ADMIN_USER", "admin")
	t.Setenv("ADMIN_PASSWORD", testAdminPassword)
	t.Setenv("BUCKETMUX_PROVIDER_SECRET_KEY", "")
	return fake
}

func (f *fakeAdmin) recorded() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRequest(nil), f.requests...)
}

func (f *fakeAdmin) mutations() []recordedRequest {
	var out []recordedRequest
	for _, request := range f.recorded() {
		if request.Method != http.MethodGet {
			out = append(out, request)
		}
	}
	return out
}

type cliResult struct {
	code   int
	stdout string
	stderr string
}

func runCLI(t *testing.T, stdin string, args ...string) cliResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := adminMain(t.Context(), args, strings.NewReader(stdin), &stdout, &stderr)
	return cliResult{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

func requireOK(t *testing.T, result cliResult) {
	t.Helper()
	if result.code != 0 {
		t.Fatalf("exit=%d stderr=%q stdout=%q", result.code, result.stderr, result.stdout)
	}
}

func requireFailure(t *testing.T, result cliResult, want string) {
	t.Helper()
	if result.code == 0 {
		t.Fatalf("expected failure, stdout=%q", result.stdout)
	}
	if !strings.Contains(result.stderr, want) {
		t.Fatalf("stderr=%q, want substring %q", result.stderr, want)
	}
}
