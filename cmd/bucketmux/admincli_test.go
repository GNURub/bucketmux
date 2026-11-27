package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdminCLIGetAndDeclarativeApply(t *testing.T) {
	requests := make(chan *http.Request, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Clone(r.Context())
		user, password, _ := r.BasicAuth()
		if user != "admin" || password != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/admin/api/buckets" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	t.Setenv("BUCKETMUX_ADMIN_URL", server.URL)
	t.Setenv("ADMIN_USER", "admin")
	t.Setenv("ADMIN_PASSWORD", "secret")

	var output bytes.Buffer
	run := func(args ...string) {
		t.Helper()
		var stderr bytes.Buffer
		if code := adminMain(t.Context(), args, strings.NewReader(""), &output, &stderr); code != 0 {
			t.Fatalf("exit=%d stderr=%q", code, stderr.String())
		}
	}
	run("providers")
	if !strings.Contains(output.String(), `"ok": true`) {
		t.Fatalf("output=%q", output.String())
	}
	if request := <-requests; request.Method != http.MethodGet || request.URL.Path != "/admin/api/providers" {
		t.Fatalf("GET request=%s %s", request.Method, request.URL.Path)
	}

	path := filepath.Join(t.TempDir(), "desired.yaml")
	if err := os.WriteFile(path, []byte("buckets:\n  - name: archive\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	run("apply", path)
	// Apply first reads the buckets, to refuse disabling their protection.
	if request := <-requests; request.Method != http.MethodGet || request.URL.Path != "/admin/api/buckets" {
		t.Fatalf("lookup request=%s %s", request.Method, request.URL.Path)
	}
	if request := <-requests; request.Method != http.MethodPost || request.URL.Path != "/admin/api/declarative/apply" || request.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("apply request=%s %s headers=%v", request.Method, request.URL.Path, request.Header)
	}
}
