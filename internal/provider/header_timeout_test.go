package provider

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// A provider that accepts a read and then stays silent must be given up soon, so
// that a replica can answer. Uploads and slow bodies are not cut by that limit.
func TestReadsDoNotWaitLongForResponseHeaders(t *testing.T) {
	const slow = 4 * time.Second
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/silent"):
			select {
			case <-time.After(slow):
			case <-r.Context().Done():
			}
		case r.Method == http.MethodPut:
			// Storing a large object takes a while after its last byte.
			time.Sleep(1500 * time.Millisecond)
			w.Header().Set("ETag", `"stored"`)
		default:
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ab"))
			w.(http.Flusher).Flush()
			time.Sleep(1500 * time.Millisecond)
			_, _ = w.Write([]byte("cd"))
		}
	}))
	t.Cleanup(server.Close)
	adapters := map[domain.ProviderKind]Adapter{
		domain.ProviderKindS3Compat:  NewS3CompatAdapter(),
		domain.ProviderKindAzureBlob: NewAzureBlobAdapter(),
	}
	for kind, adapter := range adapters {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			account := domain.ProviderAccount{ID: "p", Kind: kind, Endpoint: server.URL, Bucket: "container", AccessKey: "account", SecretKey: "a2V5", Settings: map[string]string{"response_header_timeout_seconds": "1"}}
			silent := domain.ObjectRecord{Bucket: "b", RemoteBucket: "container", RemoteKey: "silent", Size: 4}
			for operation, read := range map[string]func() error{
				"get": func() error {
					body, _, err := adapter.Get(t.Context(), account, silent)
					if body != nil {
						_ = body.Close()
					}
					return err
				},
				"head": func() error { _, err := adapter.Head(t.Context(), account, silent); return err },
			} {
				started := time.Now()
				err := read()
				kind, _, ok := Failure(err)
				if err == nil || !ok || kind != FailureUnavailable || IsNotFound(err) {
					t.Errorf("%s: err=%v kind=%q", operation, err, kind)
				}
				if waited := time.Since(started); waited >= slow-time.Second {
					t.Errorf("%s waited %s for response headers", operation, waited)
				}
			}
			body, _, err := adapter.Get(t.Context(), account, domain.ObjectRecord{Bucket: "b", RemoteBucket: "container", RemoteKey: "slow-body", Size: 4})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = body.Close() }()
			if content, err := io.ReadAll(body); err != nil || string(content) != "abcd" {
				t.Errorf("slow body = %q err=%v", content, err)
			}
			if _, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Bucket: "b", Key: "k", RemoteKey: "upload", Size: 4}, strings.NewReader("data")); err != nil {
				t.Errorf("slow upload: %v", err)
			}
		})
	}
}

func TestDefaultResponseHeaderTimeoutIsShorterThanTheTransportLimit(t *testing.T) {
	if got := readHeaderTimeout(domain.ProviderAccount{}); got <= 0 || got > 30*time.Second {
		t.Fatalf("default = %s", got)
	}
}
