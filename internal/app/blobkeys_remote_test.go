package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

// fakeBlobAPI emulates the object subset of the S3, Azure Blob, Vercel Blob
// and Cloudinary APIs, storing blobs under the physical name each one receives.
type fakeBlobAPI struct {
	mu    sync.Mutex
	url   string
	blobs map[string]string
	puts  []string
}

func (f *fakeBlobAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.URL.Path == "/vercel-api" && r.Method == http.MethodPut:
		name := r.URL.Query().Get("pathname")
		f.store(w, r.Body, "/vercel-blobs/"+name)
		_ = json.NewEncoder(w).Encode(map[string]string{"pathname": name, "etag": `"v"`})
	case r.URL.Path == "/vercel-api/delete":
		var payload struct {
			URLs []string `json:"urls"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		for _, name := range payload.URLs {
			delete(f.blobs, "/vercel-blobs/"+name)
		}
	case strings.HasPrefix(r.URL.Path, "/v1_1/cloud/raw/upload"):
		reader, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fields := map[string]string{}
		for {
			part, err := reader.NextPart()
			if err != nil {
				break
			}
			data, _ := io.ReadAll(part)
			fields[part.FormName()] = string(data)
		}
		id := fields["public_id"]
		f.blobs["/cloudinary/"+id] = fields["file"]
		f.puts = append(f.puts, "/cloudinary/"+id)
		_ = json.NewEncoder(w).Encode(map[string]any{"public_id": id, "secure_url": f.url + (&url.URL{Path: "/cloudinary/" + id}).EscapedPath(), "bytes": len(fields["file"])})
	case strings.HasPrefix(r.URL.Path, "/v1_1/cloud/raw/destroy"):
		_ = r.ParseForm()
		delete(f.blobs, "/cloudinary/"+r.PostForm.Get("public_id"))
		_ = json.NewEncoder(w).Encode(map[string]string{"result": "ok"})
	case r.Method == http.MethodPut:
		f.store(w, r.Body, r.URL.Path)
		w.Header().Set("ETag", `"e"`)
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodDelete:
		delete(f.blobs, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	default:
		data, ok := f.blobs[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, data)
	}
}

func (f *fakeBlobAPI) store(_ http.ResponseWriter, body io.Reader, name string) {
	data, _ := io.ReadAll(body)
	f.blobs[name] = string(data)
	f.puts = append(f.puts, name)
}

type redirectTransport struct {
	target *url.URL
	next   http.RoundTripper
}

func (rt redirectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != rt.target.Host {
		if r.URL.Host != "api.cloudinary.com" {
			return nil, fmt.Errorf("unexpected host %q", r.URL.Host)
		}
		r = r.Clone(r.Context())
		r.URL.Scheme, r.URL.Host, r.Host = rt.target.Scheme, rt.target.Host, rt.target.Host
	}
	return rt.next.RoundTrip(r)
}

func TestRemoteProvidersIsolateLogicalBucketsAndKeys(t *testing.T) {
	for _, tt := range []struct {
		kind    domain.ProviderKind
		confine string
		config  func(string) config.ProviderConfig
	}{
		{kind: domain.ProviderKindS3Compat, confine: "/remote-bucket/", config: func(base string) config.ProviderConfig {
			return config.ProviderConfig{Endpoint: base, Bucket: "remote-bucket", AccessKey: "ak", SecretKey: "sk"}
		}},
		{kind: domain.ProviderKindAzureBlob, confine: "/container/", config: func(base string) config.ProviderConfig {
			return config.ProviderConfig{Endpoint: base, Bucket: "container", AccessKey: "account", SecretKey: "c2VjcmV0"}
		}},
		{kind: domain.ProviderKindVercelBlob, confine: "/vercel-blobs/", config: func(base string) config.ProviderConfig {
			return config.ProviderConfig{Endpoint: base + "/vercel-api", Bucket: "blobs", SecretKey: "token", Settings: map[string]string{"blob_base_url": base + "/vercel-blobs"}}
		}},
		{kind: domain.ProviderKindCloudinary, confine: "/cloudinary/", config: func(string) config.ProviderConfig {
			return config.ProviderConfig{Bucket: "cloud", AccessKey: "ak", SecretKey: "sk"}
		}},
	} {
		t.Run(string(tt.kind), func(t *testing.T) {
			api := &fakeBlobAPI{blobs: map[string]string{}}
			server := httptest.NewServer(api)
			t.Cleanup(server.Close)
			api.url = server.URL
			account := tt.config(server.URL)
			account.ID, account.Name, account.Kind, account.Priority, account.Enabled = "remote", "remote", string(tt.kind), 1, new(true)
			svc, _ := newBlobTestService(t, []config.ProviderConfig{account})
			target, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			if tt.kind == domain.ProviderKindCloudinary {
				// The API host is fixed; nothing may leave the test.
				client := &http.Client{Transport: redirectTransport{target: target, next: server.Client().Transport}}
				svc.Providers = provider.NewRegistry(provider.Entry(tt.kind, provider.NewCloudinaryAdapterWithClient(client)))
			}

			objects := []struct{ bucket, key, content string }{
				{"images", "same.png", "images-same"},
				{"videos", "same.png", "videos-same"},
				{"images", "a/b", "ab"},
				{"images", "a//b", "a-double-b"},
				{"images", "a/b/", "ab-slash"},
				{"images", "../../outside", "dotdot"},
				{"images", "outside", "plain-outside"},
				{"images", strings.Repeat("k", 1000), "long"},
			}
			for _, object := range objects {
				if _, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: object.bucket, Key: object.key, ContentType: "text/plain"}, strings.NewReader(object.content)); err != nil {
					t.Errorf("PutObject(%s/%.20q) error = %v", object.bucket, object.key, err)
				}
			}
			for _, object := range objects {
				assertContent(t, svc, object.bucket, object.key, object.content)
			}
			api.mu.Lock()
			defer api.mu.Unlock()
			seen := map[string]bool{}
			for _, name := range api.puts {
				if !strings.HasPrefix(name, tt.confine) {
					t.Errorf("physical blob %q escaped %q", name, tt.confine)
				}
				if seen[name] {
					t.Errorf("physical blob %q was written twice", name)
				}
				seen[name] = true
				if len(strings.TrimPrefix(name, tt.confine)) > 255 {
					t.Errorf("physical name %q exceeds 255 characters", name)
				}
			}
		})
	}
}
