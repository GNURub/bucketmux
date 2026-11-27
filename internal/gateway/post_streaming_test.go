package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// signedPostForm builds a POST upload of fileSize bytes signed with secret.
func signedPostForm(t *testing.T, secret string, fileSize int, extra [][2]string, conditions ...any) ([]byte, string) {
	t.Helper()
	now := time.Now().UTC()
	date := now.Format("20060102")
	fields := [][2]string{
		{"x-amz-algorithm", "AWS4-HMAC-SHA256"},
		{"x-amz-credential", "ak/" + date + "/auto/s3/aws4_request"},
		{"x-amz-date", now.Format("20060102T150405Z")},
		{"key", "posted.bin"},
	}
	all := []any{map[string]string{"bucket": "images"}}
	for _, field := range fields {
		all = append(all, map[string]string{field[0]: field[1]})
	}
	all = append(all, conditions...)
	document, err := json.Marshal(map[string]any{"expiration": now.Add(10 * time.Minute).Format(time.RFC3339), "conditions": all})
	if err != nil {
		t.Fatal(err)
	}
	policy := base64.StdEncoding.EncodeToString(document)
	fields = append(fields, [2]string{"policy", policy}, [2]string{"x-amz-signature", hex.EncodeToString(hmacSHA256(deriveSigningKey(secret, date, "auto", "s3"), policy))})
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, field := range append(fields, extra...) {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			t.Fatal(err)
		}
	}
	file, err := writer.CreateFormFile("file", "photo.bin")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write(bytes.Repeat([]byte("x"), fileSize))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes(), writer.FormDataContentType()
}

type countingReader struct {
	source io.Reader
	read   int
}

func (r *countingReader) Read(buffer []byte) (int, error) {
	n, err := r.source.Read(buffer)
	r.read += n
	return n, err
}

func postForm(handler http.Handler, body []byte, contentType string) (*httptest.ResponseRecorder, int) {
	counter := &countingReader{source: bytes.NewReader(body)}
	request := httptest.NewRequest(http.MethodPost, "/images", counter)
	request.ContentLength = int64(len(body))
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response, counter.read
}

func TestPostUploadIsAuthorizedBeforeTheFileIsRead(t *testing.T) {
	handler := newSafetyHandler(t)
	handler.svc.Config.Server.MaxUploadBytes = 64 << 20
	const size, bound = 8 << 20, 1 << 20
	expectRejected := func(t *testing.T, body []byte, contentType string, status int, fragment string) {
		t.Helper()
		response, consumed := postForm(handler, body, contentType)
		expectStatus(t, response, status, fragment)
		if consumed > bound {
			t.Errorf("read %d bytes of a rejected upload", consumed)
		}
		if objectExists(t, handler, "images", "posted.bin") {
			t.Error("object stored")
		}
	}
	t.Run("bad signature", func(t *testing.T) {
		body, contentType := signedPostForm(t, "wrong", size, nil)
		expectRejected(t, body, contentType, 403, "AccessDenied")
	})
	t.Run("unmet policy", func(t *testing.T) {
		body, contentType := signedPostForm(t, "sk", size, [][2]string{{"x-amz-meta-uncovered", "1"}})
		expectRejected(t, body, contentType, 403, "AccessDenied")
	})
	t.Run("above content-length-range stops reading", func(t *testing.T) {
		body, contentType := signedPostForm(t, "sk", size, nil, []any{"content-length-range", 1, 1024})
		expectRejected(t, body, contentType, 400, "EntityTooLarge")
	})
	t.Run("below content-length-range", func(t *testing.T) {
		body, contentType := signedPostForm(t, "sk", 10, nil, []any{"content-length-range", 11, 1024})
		expectRejected(t, body, contentType, 400, "EntityTooSmall")
	})
	t.Run("oversized field", func(t *testing.T) {
		body, contentType := signedPostForm(t, "sk", size, [][2]string{{"x-ignore-big", strings.Repeat("a", 4<<20)}})
		expectRejected(t, body, contentType, 400, "MaxPostPreDataLengthExceeded")
	})
	t.Run("too many fields", func(t *testing.T) {
		var many [][2]string
		for i := range 500 {
			many = append(many, [2]string{"x-ignore-" + strconv.Itoa(i), "1"})
		}
		body, contentType := signedPostForm(t, "sk", size, many)
		expectRejected(t, body, contentType, 400, "MaxPostPreDataLengthExceeded")
	})
	t.Run("truncated body never commits", func(t *testing.T) {
		body, contentType := signedPostForm(t, "sk", 4096, nil)
		response, _ := postForm(handler, body[:len(body)-200], contentType)
		expectStatus(t, response, 400, "IncompleteBody")
		if objectExists(t, handler, "images", "posted.bin") {
			t.Error("object stored")
		}
	})
}

// Large files are spooled under the data directory, not the system temp dir.
func TestPostUploadSpoolsUnderTheDataDirectory(t *testing.T) {
	handler := newSafetyHandler(t)
	handler.svc.Config.Server.MaxUploadBytes = 64 << 20
	account, err := handler.svc.Store.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	account.CapacityBytes = 1 << 30
	if err := handler.svc.Store.UpsertProvider(t.Context(), account); err != nil {
		t.Fatal(err)
	}
	const size = 40 << 20
	body, contentType := signedPostForm(t, "sk", size, nil, []any{"content-length-range", size, size})
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	var inTemp, inData []string
	observer := &observingReader{source: bytes.NewReader(body), after: size - 1<<20, observe: func() {
		inTemp, _ = filepath.Glob(filepath.Join(temp, "multipart-*"))
		inData, _ = filepath.Glob(filepath.Join(handler.svc.Config.Server.DataDir, "bucketmux-upload-*"))
	}}
	request := httptest.NewRequest(http.MethodPost, "/images", observer)
	request.ContentLength = int64(len(body))
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	expectStatus(t, response, http.StatusNoContent)
	if len(inTemp) != 0 || len(inData) != 1 {
		t.Errorf("spool files while streaming: temp=%v data=%v", inTemp, inData)
	}
	if files := leftovers(t, handler); len(files) > 0 {
		t.Errorf("temporary files left behind: %v", files)
	}
}

// observingReader runs observe once, after a number of bytes was read.
type observingReader struct {
	source      io.Reader
	read, after int
	observe     func()
}

func (r *observingReader) Read(buffer []byte) (int, error) {
	n, err := r.source.Read(buffer)
	if r.read += n; r.read >= r.after && r.observe != nil {
		r.observe()
		r.observe = nil
	}
	return n, err
}
