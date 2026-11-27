package gateway

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

type multipartFixture struct {
	mux      *http.ServeMux
	canaries []string
}

// newMultipartFixture nests the data directory several levels below the test
// temp root so that a traversal regression can only ever damage test files.
func newMultipartFixture(t *testing.T) multipartFixture {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "l1", "l2", "l3", "data")
	svc, err := app.NewService(context.Background(), config.Config{
		Server:  config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(root, "switcher.db"), MasterKey: "test-master-key"},
		S3:      config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"},
		Buckets: []config.BucketConfig{{Name: "images"}, {Name: "documents"}},
		Providers: []config.ProviderConfig{{
			ID: "local-test", Name: "Local test", Kind: string(domain.ProviderKindLocal), Bucket: "images",
			CapacityBytes: 1024 * 1024, Priority: 1, Enabled: new(true),
			Settings: map[string]string{"path": filepath.Join(root, "objects")},
		}},
	})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	staging := svc.Config.Server.MultipartStagingDir
	fixture := multipartFixture{mux: http.NewServeMux(), canaries: []string{
		filepath.Join(dataDir, "canary"),
		filepath.Join(filepath.Dir(dataDir), "canary"),
		filepath.Join(staging, "other-upload", "canary"),
	}}
	for _, canary := range fixture.canaries {
		if err := os.MkdirAll(filepath.Dir(canary), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(canary, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fixture.mux.Handle("/uppy/s3/", NewUppyHandler(svc))
	fixture.mux.Handle("/", NewHandler(svc))
	return fixture
}

func (f multipartFixture) do(t *testing.T, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	addAuth(request)
	response := httptest.NewRecorder()
	f.mux.ServeHTTP(response, request)
	return response
}

func (f multipartFixture) assertCanaries(t *testing.T) {
	t.Helper()
	for _, canary := range f.canaries {
		if _, err := os.Stat(canary); err != nil {
			t.Errorf("file outside the upload directory was removed: %v", err)
		}
	}
}

func (f multipartFixture) createUpload(t *testing.T, bucket, key string) string {
	t.Helper()
	response := f.do(t, http.MethodPost, "/"+bucket+"/"+key+"?uploads", "")
	var created initiateMultipartUploadResult
	if err := xml.Unmarshal(response.Body.Bytes(), &created); err != nil || created.UploadID == "" {
		t.Fatalf("create upload status=%d body=%s err=%v", response.Code, response.Body.String(), err)
	}
	if part := f.do(t, http.MethodPut, "/"+bucket+"/"+key+"?partNumber=1&uploadId="+created.UploadID, "original"); part.Code != http.StatusOK {
		t.Fatalf("upload part status=%d body=%s", part.Code, part.Body.String())
	}
	return created.UploadID
}

var hostileUploadIDs = []string{
	"..", "../..", "../../..", ".", "", "other-upload", "a/../..",
	"0123456789abcdef0123456789abcdef", // well formed but unknown
}

func TestAbortMultipartUploadRejectsHostileUploadIDs(t *testing.T) {
	for _, uploadID := range hostileUploadIDs {
		t.Run("id="+uploadID, func(t *testing.T) {
			fixture := newMultipartFixture(t)
			response := fixture.do(t, http.MethodDelete, "/images/key.txt?uploadId="+url.QueryEscape(uploadID), "")
			if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "<Code>NoSuchUpload</Code>") {
				t.Errorf("abort status=%d body=%s, want 404 NoSuchUpload", response.Code, response.Body.String())
			}
			fixture.assertCanaries(t)
		})
	}
}

func TestUppyAbortRejectsHostileUploadIDs(t *testing.T) {
	for _, uploadID := range hostileUploadIDs {
		for _, method := range []string{http.MethodPost, http.MethodDelete} {
			t.Run(method+" id="+uploadID, func(t *testing.T) {
				fixture := newMultipartFixture(t)
				target := "/uppy/s3/multipart/abort"
				body := ""
				if method == http.MethodPost {
					encoded, _ := json.Marshal(map[string]string{"bucket": "images", "key": "key.txt", "uploadId": uploadID})
					body = string(encoded)
				} else {
					target += "?" + url.Values{"bucket": {"images"}, "key": {"key.txt"}, "uploadId": {uploadID}}.Encode()
				}
				response := fixture.do(t, method, target, body)
				if response.Code != http.StatusNotFound {
					t.Errorf("abort status=%d body=%s, want 404", response.Code, response.Body.String())
				}
				fixture.assertCanaries(t)
			})
		}
	}
}

func TestMultipartRoutesRequireMatchingBucketAndKey(t *testing.T) {
	complete := completeXML(partXML(1, md5ETag("original")))
	operations := []struct{ name, method, query, body string }{
		{name: "upload part", method: http.MethodPut, query: "partNumber=1&", body: "overwritten"},
		{name: "list parts", method: http.MethodGet},
		{name: "complete", method: http.MethodPost, body: complete},
		{name: "abort", method: http.MethodDelete},
	}
	foreign := []string{"/images/other.txt", "/documents/victim.txt", "/images/victim.txt/suffix", "/images/VICTIM.txt"}
	for _, operation := range operations {
		for _, path := range foreign {
			t.Run(operation.name+" "+path, func(t *testing.T) {
				fixture := newMultipartFixture(t)
				uploadID := fixture.createUpload(t, "images", "victim.txt")
				response := fixture.do(t, operation.method, path+"?"+operation.query+"uploadId="+uploadID, operation.body)
				if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "<Code>NoSuchUpload</Code>") {
					t.Errorf("status=%d body=%s, want 404 NoSuchUpload", response.Code, response.Body.String())
				}
				// The rightful owner can still finish with the original content.
				done := fixture.do(t, http.MethodPost, "/images/victim.txt?uploadId="+uploadID, complete)
				if done.Code != http.StatusOK {
					t.Fatalf("owner complete status=%d body=%s", done.Code, done.Body.String())
				}
				if got := fixture.do(t, http.MethodGet, "/images/victim.txt", ""); got.Body.String() != "original" {
					t.Errorf("object body = %q, want original", got.Body.String())
				}
			})
		}
	}
}

func TestUppyMultipartRoutesRequireMatchingBucketAndKey(t *testing.T) {
	type call struct{ name, method, endpoint string }
	calls := []call{
		{name: "list POST", method: http.MethodPost, endpoint: "list"},
		{name: "list GET", method: http.MethodGet, endpoint: "list"},
		{name: "complete", method: http.MethodPost, endpoint: "complete"},
		{name: "abort POST", method: http.MethodPost, endpoint: "abort"},
		{name: "abort DELETE", method: http.MethodDelete, endpoint: "abort"},
	}
	targets := []struct{ name, bucket, key string }{
		{name: "other key", bucket: "images", key: "other.txt"},
		{name: "other bucket", bucket: "documents", key: "victim.txt"},
		{name: "missing key", bucket: "images", key: ""},
	}
	send := func(t *testing.T, fixture multipartFixture, c call, bucket, key, uploadID string) *httptest.ResponseRecorder {
		t.Helper()
		target := "/uppy/s3/multipart/" + c.endpoint
		if c.method != http.MethodPost {
			return fixture.do(t, c.method, target+"?"+url.Values{"bucket": {bucket}, "key": {key}, "uploadId": {uploadID}}.Encode(), "")
		}
		body, _ := json.Marshal(map[string]any{"bucket": bucket, "key": key, "uploadId": uploadID, "parts": []map[string]any{{"PartNumber": 1, "ETag": md5ETag("original")}}})
		return fixture.do(t, c.method, target, string(body))
	}
	for _, c := range calls {
		for _, target := range targets {
			t.Run(c.name+" "+target.name, func(t *testing.T) {
				fixture := newMultipartFixture(t)
				uploadID := fixture.createUpload(t, "images", "victim.txt")
				response := send(t, fixture, c, target.bucket, target.key, uploadID)
				if response.Code != http.StatusNotFound {
					t.Errorf("status=%d body=%s, want 404", response.Code, response.Body.String())
				}
				if owner := fixture.do(t, http.MethodGet, "/images/victim.txt?uploadId="+uploadID, ""); owner.Code != http.StatusOK || !strings.Contains(owner.Body.String(), "<PartNumber>1</PartNumber>") {
					t.Errorf("owner upload was altered: status=%d body=%s", owner.Code, owner.Body.String())
				}
			})
		}
		// Legitimate use, including the key normalization applied on create.
		t.Run(c.name+" owner", func(t *testing.T) {
			fixture := newMultipartFixture(t)
			uploadID := fixture.createUpload(t, "images", "nested/victim.txt")
			response := send(t, fixture, c, "images", "/nested/victim.txt", uploadID)
			if response.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
			fixture.assertCanaries(t)
		})
	}
}

func TestAbortMultipartUploadRemovesOnlyItsOwnStagingDirectory(t *testing.T) {
	fixture := newMultipartFixture(t)
	first := fixture.createUpload(t, "images", "first.txt")
	second := fixture.createUpload(t, "images", "second.txt")
	if response := fixture.do(t, http.MethodDelete, "/images/first.txt?uploadId="+first, ""); response.Code != http.StatusNoContent {
		t.Fatalf("abort status=%d body=%s", response.Code, response.Body.String())
	}
	if again := fixture.do(t, http.MethodDelete, "/images/first.txt?uploadId="+first, ""); again.Code != http.StatusNotFound {
		t.Errorf("second abort status=%d, want 404", again.Code)
	}
	if listed := fixture.do(t, http.MethodGet, "/images/second.txt?uploadId="+second, ""); listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), "<PartNumber>1</PartNumber>") {
		t.Errorf("sibling upload was affected: status=%d body=%s", listed.Code, listed.Body.String())
	}
	fixture.assertCanaries(t)
}

// Binding uploads to their key must not break clients whose key needs the
// normalization applied on create.
func TestUppyMultipartAcceptsOriginalAndReturnedKeys(t *testing.T) {
	for _, original := range []string{"plain.txt", "/slashed/key.txt/", "  spaced.txt  ", " /mixed /"} {
		for _, reuse := range []string{"original", "returned"} {
			t.Run(reuse+" "+original, func(t *testing.T) {
				fixture := newMultipartFixture(t)
				post := func(endpoint string, payload map[string]any) *httptest.ResponseRecorder {
					body, _ := json.Marshal(payload)
					return fixture.do(t, http.MethodPost, "/uppy/s3/multipart/"+endpoint, string(body))
				}
				var created struct{ Key, UploadID string }
				if err := json.Unmarshal(post("create", map[string]any{"key": original}).Body.Bytes(), &created); err != nil || created.UploadID == "" {
					t.Fatalf("create failed: %v", err)
				}
				key := original
				if reuse == "returned" {
					key = created.Key
				}
				var signed struct{ URL string }
				if err := json.Unmarshal(post("sign", map[string]any{"key": key, "uploadId": created.UploadID, "partNumber": 1}).Body.Bytes(), &signed); err != nil {
					t.Fatal(err)
				}
				put := httptest.NewRecorder()
				fixture.mux.ServeHTTP(put, httptest.NewRequest(http.MethodPut, signed.URL, strings.NewReader("data")))
				if put.Code != http.StatusOK {
					t.Fatalf("upload part status=%d body=%s", put.Code, put.Body.String())
				}
				done := post("complete", map[string]any{"key": key, "uploadId": created.UploadID, "parts": []map[string]any{{"PartNumber": 1, "ETag": md5ETag("data")}}})
				if done.Code != http.StatusOK {
					t.Fatalf("complete status=%d body=%s", done.Code, done.Body.String())
				}
			})
		}
	}
}

func TestDeleteWithEmptyUploadIDDoesNotDeleteObject(t *testing.T) {
	handler, cleanup := newGatewayTestHandler(t)
	defer cleanup()
	serve := func(method, target, body string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(method, target, strings.NewReader(body))
		addAuth(request)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if response := serve(http.MethodPut, "/images/keep.txt", "data"); response.Code != http.StatusOK {
		t.Fatalf("seed status=%d body=%s", response.Code, response.Body.String())
	}
	response := serve(http.MethodDelete, "/images/keep.txt?uploadId=", "")
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "<Code>NoSuchUpload</Code>") {
		t.Errorf("status=%d body=%s, want 404 NoSuchUpload", response.Code, response.Body.String())
	}
	if !objectExists(t, handler, "images", "keep.txt") {
		t.Error("DELETE with an empty uploadId deleted the object")
	}
	if response := serve(http.MethodDelete, "/images/keep.txt", ""); response.Code != http.StatusNoContent {
		t.Errorf("plain DELETE status=%d, want 204", response.Code)
	}
	if objectExists(t, handler, "images", "keep.txt") {
		t.Error("plain DELETE did not delete the object")
	}
}
