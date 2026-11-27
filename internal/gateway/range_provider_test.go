package gateway

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// rangeUpstream is a minimal S3 endpoint that records the ranges requested.
type rangeUpstream struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    []string
}

func (u *rangeUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u.mu.Lock()
	defer u.mu.Unlock()
	switch r.Method {
	case http.MethodPut:
		u.objects[r.URL.Path], _ = io.ReadAll(r.Body)
	case http.MethodGet:
		data, header := u.objects[r.URL.Path], r.Header.Get("Range")
		u.gets = append(u.gets, header)
		var start, end int
		if _, err := fmt.Sscanf(header, "bytes=%d-%d", &start, &end); err == nil {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			data = data[start : end+1]
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusPartialContent)
		}
		_, _ = w.Write(data)
	}
}

func (u *rangeUpstream) requested() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	requested := slices.Clone(u.gets)
	u.gets = nil
	return requested
}

func TestRangeReadsAreForwardedToTheProvider(t *testing.T) {
	upstream := &rangeUpstream{objects: map[string][]byte{}}
	server := httptest.NewServer(upstream)
	defer server.Close()
	handler := newSafetyHandler(t)
	svc := handler.svc
	secret, err := svc.Secrets.Encrypt("secret")
	if err != nil {
		t.Fatal(err)
	}
	local, err := svc.Store.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	local.Enabled = false
	for _, account := range []domain.ProviderAccount{local, {ID: "remote", Name: "Remote", Kind: domain.ProviderKindS3Compat, Endpoint: server.URL, Bucket: "rb", AccessKey: "a", SecretEncrypted: secret, Enabled: true}} {
		if err := svc.Store.UpsertProvider(t.Context(), account); err != nil {
			t.Fatal(err)
		}
	}
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	bucket.VersioningEnabled = true
	if err := svc.SaveBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	version := versionID(t, mustPut(t, handler, "/images/r", "0123456789"))
	mustPut(t, handler, "/images/r", "abcdefghij")
	upstream.requested()
	past := time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)
	for name, tt := range map[string]struct {
		target   string
		headers  headerMap
		status   int
		body     string
		upstream []string
	}{
		"explicit":        {"/images/r", headerMap{"Range": "bytes=2-5"}, 206, "cdef", []string{"bytes=2-5"}},
		"suffix":          {"/images/r", headerMap{"Range": "bytes=-3"}, 206, "hij", []string{"bytes=7-9"}},
		"clamped":         {"/images/r", headerMap{"Range": "bytes=8-99"}, 206, "ij", []string{"bytes=8-9"}},
		"old version":     {"/images/r?versionId=" + version, headerMap{"Range": "bytes=1-3"}, 206, "123", []string{"bytes=1-3"}},
		"whole object":    {"/images/r", nil, 200, "abcdefghij", []string{""}},
		"invalid ignored": {"/images/r", headerMap{"Range": "bytes=a-b"}, 200, "abcdefghij", []string{""}},
		"unsatisfiable":   {"/images/r", headerMap{"Range": "bytes=20-30"}, 416, "", []string{""}},
		"not modified":    {"/images/r", headerMap{"Range": "bytes=2-5", "If-Modified-Since": past}, 304, "", []string{""}},
	} {
		t.Run(name, func(t *testing.T) {
			response := serve(handler, http.MethodGet, tt.target, "", tt.headers)
			expectStatus(t, response, tt.status)
			if tt.status < 300 && response.Body.String() != tt.body {
				t.Fatalf("body = %q, want %q", response.Body.String(), tt.body)
			}
			if tt.status == 206 {
				if got := response.Header().Get("Content-Length"); got != strconv.Itoa(len(tt.body)) || !strings.HasPrefix(response.Header().Get("Content-Range"), "bytes ") {
					t.Fatalf("headers = %v", response.Header())
				}
			}
			if got := upstream.requested(); !slices.Equal(got, tt.upstream) {
				t.Fatalf("upstream ranges = %q, want %q", got, tt.upstream)
			}
		})
	}
}

func TestLocalRangeReads(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/r", "abcdefghij")
	for header, want := range map[string]string{"bytes=2-5": "cdef", "bytes=9-": "j", "bytes=-4": "ghij", "bytes=0-0": "a"} {
		response := serve(handler, http.MethodGet, "/images/r", "", headerMap{"Range": header})
		expectStatus(t, response, http.StatusPartialContent)
		if response.Body.String() != want {
			t.Errorf("%s = %q, want %q", header, response.Body.String(), want)
		}
	}
}
