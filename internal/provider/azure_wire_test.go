package provider

import (
	"bytes"
	"encoding/base64"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

var azureIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// fakeAzure enforces the documented Blob service rules the adapter relies on:
// a declared Content-Length, metadata names that are C# identifiers, equally
// long block IDs and x-ms-delete-snapshots for a blob that has snapshots.
type fakeAzure struct {
	mu        sync.Mutex
	blobs     map[string][]byte
	headers   map[string]http.Header
	blocks    map[string]map[string][]byte
	snapshots map[string]bool
	calls     []string
	fail      func(http.ResponseWriter, *http.Request) bool
}

func newFakeAzure(t *testing.T) (*fakeAzure, domain.ProviderAccount) {
	fake := &fakeAzure{blobs: map[string][]byte{}, headers: map[string]http.Header{}, blocks: map[string]map[string][]byte{}, snapshots: map[string]bool{}}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	account := azureTestAccount()
	account.Endpoint = server.URL
	return fake, account
}

// snapshot reads the state under the lock: the handler of an abandoned request
// may still be running.
func (f *fakeAzure) snapshot() (calls []string, blobs int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls), len(f.blobs)
}

func azureFail(w http.ResponseWriter, status int, code string) {
	w.Header().Set("x-ms-error-code", code)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, "<Error><Code>"+code+"</Code></Error>")
}

func (f *fakeAzure) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	comp := r.URL.Query().Get("comp")
	f.mu.Lock()
	f.calls = append(f.calls, r.Method+" "+comp)
	f.mu.Unlock()
	if f.fail != nil && f.fail(w, r) {
		return
	}
	if r.Method == http.MethodPut && (r.ContentLength < 0 || len(r.TransferEncoding) > 0) {
		azureFail(w, http.StatusLengthRequired, "MissingContentLengthHeader")
		return
	}
	for name := range r.Header {
		if meta, ok := strings.CutPrefix(strings.ToLower(name), "x-ms-meta-"); ok && !azureIdentifier.MatchString(meta) {
			azureFail(w, http.StatusBadRequest, "InvalidMetadata")
			return
		}
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		azureFail(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	path := r.URL.Path
	switch {
	case r.Method == http.MethodPut && comp == "block":
		id := r.URL.Query().Get("blockid")
		if _, err := base64.StdEncoding.DecodeString(id); err != nil || len(body) == 0 {
			azureFail(w, http.StatusBadRequest, "InvalidBlockId")
			return
		}
		if f.blocks[path] == nil {
			f.blocks[path] = map[string][]byte{}
		}
		for existing := range f.blocks[path] {
			if len(existing) != len(id) {
				azureFail(w, http.StatusBadRequest, "InvalidBlockId")
				return
			}
		}
		f.blocks[path][id] = body
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodPut && comp == "blocklist":
		var list struct {
			Latest []string `xml:"Latest"`
		}
		if err := xml.Unmarshal(body, &list); err != nil {
			azureFail(w, http.StatusBadRequest, "InvalidXmlDocument")
			return
		}
		var assembled []byte
		for _, id := range list.Latest {
			data, ok := f.blocks[path][id]
			if !ok {
				azureFail(w, http.StatusBadRequest, "InvalidBlockList")
				return
			}
			assembled = append(assembled, data...)
		}
		f.blobs[path], f.headers[path] = assembled, r.Header.Clone()
		delete(f.blocks, path)
		w.Header().Set("ETag", `"block-etag"`)
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodPut:
		f.blobs[path], f.headers[path] = body, r.Header.Clone()
		w.Header().Set("ETag", `"azure-etag"`)
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodDelete:
		if _, ok := f.blobs[path]; !ok {
			azureFail(w, http.StatusNotFound, "BlobNotFound")
			return
		}
		if f.snapshots[path] && r.Header.Get("x-ms-delete-snapshots") != "include" {
			azureFail(w, http.StatusConflict, "SnapshotsPresent")
			return
		}
		delete(f.blobs, path)
		w.WriteHeader(http.StatusAccepted)
	default:
		data, ok := f.blobs[path]
		if !ok {
			azureFail(w, http.StatusNotFound, "BlobNotFound")
			return
		}
		for name, values := range f.headers[path] {
			if strings.HasPrefix(strings.ToLower(name), "x-ms-meta-") {
				w.Header()[name] = values
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	}
}

func TestAzureBlobChecksumMetadataIsAValidIdentifier(t *testing.T) {
	fake, account := newFakeAzure(t)
	adapter := NewAzureBlobAdapter()
	stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "meta", Size: 2, ChecksumSHA256: "sum"}, strings.NewReader("hi"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	head, err := adapter.Head(t.Context(), account, s3Record(stored))
	if err != nil || head.ChecksumSHA256 != "sum" {
		t.Fatalf("head = %+v, %v", head, err)
	}
	// A blob written under the former name keeps its checksum.
	fake.headers["/images/meta"] = http.Header{"X-Ms-Meta-Bucketmux-Sha256": {"old"}}
	if head, err = adapter.Head(t.Context(), account, s3Record(stored)); err != nil || head.ChecksumSHA256 != "old" {
		t.Fatalf("legacy head = %+v, %v", head, err)
	}
}

func TestAzureBlobUploadsAnEmptyBlobWithAContentLength(t *testing.T) {
	fake, account := newFakeAzure(t)
	_, err := NewAzureBlobAdapter().Put(t.Context(), account, domain.PutObjectInput{Key: "empty", Size: 0}, opaqueReader{strings.NewReader("")})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if data, ok := fake.blobs["/images/empty"]; !ok || len(data) != 0 {
		t.Fatalf("blob = %q, %v", data, ok)
	}
}

func TestAzureBlobUploadsLargeBlobsInBlocks(t *testing.T) {
	fake, account := newFakeAzure(t)
	account.Settings = map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}
	data := patterned(2*(5<<20) + 3)
	stored, err := NewAzureBlobAdapter().Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: int64(len(data)), ContentType: "video/mp4", ChecksumSHA256: "sum"}, opaqueReader{bytes.NewReader(data)})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	want := []string{"PUT block", "PUT block", "PUT block", "PUT blocklist"}
	if !slices.Equal(fake.calls, want) {
		t.Fatalf("calls = %v", fake.calls)
	}
	if !bytes.Equal(fake.blobs["/images/big"], data) || stored.ETag != `"block-etag"` || stored.Size != int64(len(data)) {
		t.Fatalf("stored = %+v", stored)
	}
	headers := fake.headers["/images/big"]
	if headers.Get("x-ms-blob-content-type") != "video/mp4" || headers.Get("x-ms-meta-bucketmux_sha256") != "sum" {
		t.Fatalf("commit headers = %v", headers)
	}
}

func TestAzureBlobFailedBlockUploadCommitsNothing(t *testing.T) {
	for name, tt := range map[string]struct{ declared, actual int }{
		"short body": {2 * (5 << 20), 5<<20 + 1},
		"long body":  {5<<20 + 1, 5<<20 + 2},
	} {
		t.Run(name, func(t *testing.T) {
			fake, account := newFakeAzure(t)
			account.Settings = map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}
			_, err := NewAzureBlobAdapter().Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: int64(tt.declared)}, opaqueReader{bytes.NewReader(patterned(tt.actual))})
			calls, blobs := fake.snapshot()
			if err == nil || slices.Contains(calls, "PUT blocklist") || blobs != 0 {
				t.Fatalf("err = %v, calls = %v", err, calls)
			}
			if !slices.Contains(calls, "PUT block") {
				t.Fatalf("expected a block upload, calls = %v", calls)
			}
		})
	}
}

func TestAzureBlobDelete(t *testing.T) {
	fake, account := newFakeAzure(t)
	adapter := NewAzureBlobAdapter()
	record := domain.ObjectRecord{RemoteBucket: "images", RemoteKey: "k"}
	t.Run("removes snapshots with the blob", func(t *testing.T) {
		fake.blobs["/images/k"], fake.snapshots["/images/k"] = []byte("x"), true
		if err := adapter.Delete(t.Context(), account, record); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	})
	t.Run("an absent blob is already deleted", func(t *testing.T) {
		if err := adapter.Delete(t.Context(), account, record); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	})
	t.Run("a missing container is an error", func(t *testing.T) {
		fake.fail = func(w http.ResponseWriter, _ *http.Request) bool {
			azureFail(w, http.StatusNotFound, "ContainerNotFound")
			return true
		}
		if err := adapter.Delete(t.Context(), account, record); err == nil {
			t.Fatal("expected an error")
		}
	})
}
