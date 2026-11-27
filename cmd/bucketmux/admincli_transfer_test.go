package main

import (
	"bytes"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func parseUpload(t *testing.T, request recordedRequest) (map[string]string, string, string) {
	t.Helper()
	mediaType, params, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/form-data" {
		t.Fatalf("content type=%q err=%v", request.Header.Get("Content-Type"), err)
	}
	reader := multipart.NewReader(bytes.NewReader(request.Body), params["boundary"])
	fields, content, partType := map[string]string{}, "", ""
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			return fields, content, partType
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(part)
		if err != nil {
			t.Fatal(err)
		}
		if part.FormName() == "file" {
			content, partType = string(data), part.Header.Get("Content-Type")
			fields["filename"] = part.FileName()
			continue
		}
		fields[part.FormName()] = string(data)
	}
}

func writeTestFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestObjectsUpload(t *testing.T) {
	tests := []struct {
		name     string
		extra    []string
		wantKey  string
		wantType string
	}{
		{"defaults", nil, "note.json", "application/json"},
		{"explicit", []string{"--key", "dir/other.bin", "--content-type", "text/x-test"}, "dir/other.bin", "text/x-test"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{"POST /admin/upload": {200, `{"ok":true,"size":7}`}})
			path := writeTestFile(t, "note.json", "payload")
			result := runCLI(t, "", append([]string{"objects", "upload", "--bucket", "images", "--file", path}, tt.extra...)...)
			requireOK(t, result)
			request := fake.mutations()[0]
			fields, content, partType := parseUpload(t, request)
			if fields["bucket"] != "images" || fields["key"] != tt.wantKey || content != "payload" || partType != tt.wantType || fields["filename"] != "note.json" {
				t.Fatalf("fields=%v content=%q type=%q", fields, content, partType)
			}
			// A known length lets the server reject oversized uploads early, and
			// the JSON Accept header prevents the HTML form redirect flow.
			if request.ContentLength != int64(len(request.Body)) || request.Header.Get("Accept") != "application/json" || request.Header.Get("Origin") != "" {
				t.Fatalf("length=%d headers=%v", request.ContentLength, request.Header)
			}
			if !strings.Contains(result.stdout, `"ok": true`) {
				t.Fatalf("stdout=%q", result.stdout)
			}
		})
	}
}

func TestObjectsUploadFailures(t *testing.T) {
	path := writeTestFile(t, "a.txt", "x")
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"missing bucket", []string{"--file", path}, "--bucket"},
		{"missing file flag", []string{"--bucket", "b"}, "--file"},
		{"missing local file", []string{"--bucket", "b", "--file", path + ".nope"}, "open upload file"},
		{"directory", []string{"--bucket", "b", "--file", t.TempDir()}, "regular file"},
		{"bad timeout", []string{"--bucket", "b", "--file", path, "--timeout", "0s"}, "--timeout"},
		{"server rejects", []string{"--bucket", "b", "--file", path}, "413"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{"POST /admin/upload": {413, `{"detail":"too large"}`}})
			requireFailure(t, runCLI(t, "", append([]string{"objects", "upload"}, tt.args...)...), tt.want)
			if tt.name != "server rejects" && len(fake.recorded()) != 0 {
				t.Fatalf("unexpected requests: %d", len(fake.recorded()))
			}
		})
	}
}

// newDownloadServer fakes the presign route and the S3 gateway that serves it.
func newDownloadServer(t *testing.T, objectStatus int, body string, size string) {
	t.Helper()
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/api/objects/presign":
			if r.URL.Query().Get("bucket") != "images" || r.URL.Query().Get("key") != "a b.txt" || r.URL.Query().Get("expires") == "" {
				http.Error(w, "bad query", http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, `{"url":"`+server.URL+`/images/a%20b.txt?X-Amz-Signature=signature-sentinel","size":`+size+`}`)
		case "/images/a b.txt":
			if r.Header.Get("Authorization") != "" {
				t.Error("admin credentials must not be sent to the presigned URL")
			}
			w.WriteHeader(objectStatus)
			_, _ = io.WriteString(w, body)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("BUCKETMUX_ADMIN_URL", server.URL)
	t.Setenv("ADMIN_USER", "admin")
	t.Setenv("ADMIN_PASSWORD", testAdminPassword)
}

func TestObjectsDownload(t *testing.T) {
	newDownloadServer(t, 200, "content", "7")
	out := filepath.Join(t.TempDir(), "out.txt")
	args := []string{"objects", "download", "--bucket", "images", "--key", "a b.txt", "--out", out}
	result := runCLI(t, "", args...)
	requireOK(t, result)
	if data, err := os.ReadFile(out); err != nil || string(data) != "content" {
		t.Fatalf("data=%q err=%v", data, err)
	}
	if strings.Contains(result.stdout, "signature-sentinel") {
		t.Fatal("presigned URL printed")
	}
	requireFailure(t, runCLI(t, "", args...), "already exists")
	requireOK(t, runCLI(t, "", append(args, "--force")...))
}

func TestObjectsDownloadFailuresLeaveNoFile(t *testing.T) {
	tests := []struct {
		name   string
		status int
		size   string
		want   string
	}{
		{"gateway error", 403, "7", "403"},
		{"truncated", 200, "100", "size mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newDownloadServer(t, tt.status, "content", tt.size)
			dir := t.TempDir()
			result := runCLI(t, "", "objects", "download", "--bucket", "images", "--key", "a b.txt", "--out", filepath.Join(dir, "out"))
			requireFailure(t, result, tt.want)
			if strings.Contains(result.stderr, "signature-sentinel") {
				t.Fatalf("presigned URL leaked: %s", result.stderr)
			}
			if entries, _ := os.ReadDir(dir); len(entries) != 0 {
				t.Fatalf("leftover files: %v", entries)
			}
		})
	}
	t.Run("missing out", func(t *testing.T) {
		requireFailure(t, runCLI(t, "", "objects", "download", "--bucket", "images", "--key", "k"), "--out")
	})
}

func TestObjectsDownloadTransportErrorHidesURL(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/objects/presign": {200, `{"url":"http://127.0.0.1:1/b/k?X-Amz-Signature=signature-sentinel","size":1}`}})
	result := runCLI(t, "", "objects", "download", "--bucket", "b", "--key", "k", "--out", filepath.Join(t.TempDir(), "out"))
	requireFailure(t, result, "download object")
	if strings.Contains(result.stderr, "signature-sentinel") {
		t.Fatalf("presigned URL leaked: %s", result.stderr)
	}
}
