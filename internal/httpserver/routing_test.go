package httpserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

func newRoutingServer(t *testing.T) *httptest.Server {
	t.Helper()
	dataDir := t.TempDir()
	svc, err := app.NewService(context.Background(), config.Config{
		Server:  config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "bucketmux.db"), MasterKey: "test-master-key"},
		S3:      config.S3Config{AccessKey: "ak", SecretKey: "sk"},
		Admin:   config.AdminConfig{Enabled: true, Username: "admin", Password: "change-me"},
		Buckets: []config.BucketConfig{{Name: "images"}},
		Providers: []config.ProviderConfig{{
			ID: "local", Kind: string(domain.ProviderKindLocal), Bucket: "images", CapacityBytes: 1 << 20, Enabled: new(true),
			Settings: map[string]string{"path": filepath.Join(dataDir, "objects")},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(func() { server.Close(); _ = svc.Close() })
	return server
}

func fetch(t *testing.T, server *httptest.Server, method, path, body string, authenticated bool) (*http.Response, string) {
	t.Helper()
	request, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if authenticated {
		request.Header.Set("X-S3LS-Access-Key", "ak")
		request.Header.Set("X-S3LS-Secret-Key", "sk")
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response, string(data)
}

// Object keys are opaque: the router must not clean or redirect them.
func TestS3PathsAreNotCleaned(t *testing.T) {
	server := newRoutingServer(t)
	paths := []string{"/images/a//b", "/images/a/./b", "/images/a/../b", "/images//lead", "/images/trail//", "/images/.", "/images/..", "/images/%2e%2e/x", "/images/a/b", "/images/b"}
	for i, path := range paths {
		content := strings.Repeat("x", i+1)
		if response, body := fetch(t, server, http.MethodPut, path, content, true); response.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s: %d %s %s", path, response.StatusCode, response.Header.Get("Location"), body)
		}
	}
	// "%2e%2e" and ".." spell the same key; every other path is its own object.
	for i, path := range paths {
		response, body := fetch(t, server, http.MethodGet, path, "", true)
		if response.StatusCode != http.StatusOK || body != strings.Repeat("x", i+1) {
			t.Fatalf("GET %s: %d %q", path, response.StatusCode, body)
		}
		if response, _ := fetch(t, server, http.MethodGet, path, "", false); response.StatusCode != http.StatusForbidden {
			t.Fatalf("anonymous GET %s: %d", path, response.StatusCode)
		}
	}
	_, listed := fetch(t, server, http.MethodGet, "/images?list-type=2", "", true)
	for _, key := range []string{"a//b", "a/./b", "a/../b", "/lead", "trail//", "."} {
		if !strings.Contains(listed, "<Key>"+key+"</Key>") {
			t.Fatalf("listing lacks %q: %s", key, listed)
		}
	}
	if response, _ := fetch(t, server, http.MethodDelete, "/images/a/../b", "", true); response.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE: %d", response.StatusCode)
	}
	if response, _ := fetch(t, server, http.MethodGet, "/images/b", "", true); response.StatusCode != http.StatusOK {
		t.Fatalf("deleting a/../b removed b: %d", response.StatusCode)
	}
}

func TestServiceRoutesAreUnchangedAndNotBypassed(t *testing.T) {
	server := newRoutingServer(t)
	for path, want := range map[string]int{
		"/healthz": 200, "/readyz": 200, "/metrics": 200,
		"/admin": 401, "/admin/": 401, "/admin/api/buckets": 401, "/admin/../images/x": 401, "/admin//api/buckets": 401, "/%61dmin/api/buckets": 401,
		"/uppy/s3": 307, "/uppy/s3/sign": 403, "/uppy/s3/../admin": 403,
		// Anything else is S3, which authenticates every request.
		"//admin/api/buckets": 403, "/images/../admin/api/buckets": 403, "/healthz/../images/x": 403, "//healthz": 403, "/./metrics": 403, "/": 403,
	} {
		response, body := fetch(t, server, http.MethodGet, path, "", false)
		if response.StatusCode != want {
			t.Errorf("GET %s = %d, want %d (%s %.100s)", path, response.StatusCode, want, response.Header.Get("Location"), body)
		}
		if strings.Contains(body, `"images"`) {
			t.Errorf("GET %s leaked admin data", path)
		}
	}
}
