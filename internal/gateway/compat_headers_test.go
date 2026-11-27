package gateway

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"github.com/gnurub/bucketmux/internal/store/storetest"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func md5ETag(content string) string {
	sum := md5.Sum([]byte(content))
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func compositeETag(parts ...string) string {
	var digests []byte
	for _, part := range parts {
		sum := md5.Sum([]byte(part))
		digests = append(digests, sum[:]...)
	}
	sum := md5.Sum(digests)
	return `"` + hex.EncodeToString(sum[:]) + `-` + string(rune('0'+len(parts))) + `"`
}

func expectLastModified(t *testing.T, response *httptest.ResponseRecorder) time.Time {
	t.Helper()
	raw := response.Header().Get("Last-Modified")
	parsed, err := http.ParseTime(raw)
	if err != nil || time.Since(parsed) > time.Minute || time.Since(parsed) < -time.Minute {
		t.Fatalf("Last-Modified=%q err=%v (status %d)", raw, err, response.Code)
	}
	return parsed
}

func TestLastModifiedOnEveryReadPath(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/a.txt", "0123456789")
	expectLastModified(t, serve(handler, http.MethodGet, "/images/a.txt", ""))
	head := expectLastModified(t, serve(handler, http.MethodHead, "/images/a.txt", ""))
	ranged := serve(handler, http.MethodGet, "/images/a.txt", "", headerMap{"Range": "bytes=0-1"})
	expectStatus(t, ranged, http.StatusPartialContent)
	expectLastModified(t, ranged)

	copied := serve(handler, http.MethodPut, "/images/b.txt", "", headerMap{"X-Amz-Copy-Source": "/images/a.txt"})
	var result copyObjectResult
	if err := xml.Unmarshal(copied.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if _, err := time.Parse("2006-01-02T15:04:05.000Z", result.LastModified); err != nil {
		t.Fatalf("copy LastModified=%q", result.LastModified)
	}

	var listed listBucketResult
	if err := xml.Unmarshal(serve(handler, http.MethodGet, "/images?list-type=2&prefix=a.txt", "").Body.Bytes(), &listed); err != nil || len(listed.Contents) != 1 {
		t.Fatalf("list err=%v %+v", err, listed)
	}
	if got, err := time.Parse("2006-01-02T15:04:05.000Z", listed.Contents[0].LastModified); err != nil || !got.Equal(head) {
		t.Fatalf("list LastModified=%q, HEAD=%v", listed.Contents[0].LastModified, head)
	}

	enableVersioning(t, handler)
	version := mustPut(t, handler, "/images/v.txt", "one").Header().Get("X-Amz-Version-Id")
	mustPut(t, handler, "/images/v.txt", "two")
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		expectLastModified(t, serve(handler, method, "/images/v.txt?versionId="+version, ""))
	}
}

func enableVersioning(t *testing.T, handler *Handler) {
	t.Helper()
	mustPut(t, handler, "/images?versioning", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
}

func TestSinglePartETagsAreMD5AndSHA256IsKept(t *testing.T) {
	handler := newSafetyHandler(t)
	put := mustPut(t, handler, "/images/a.txt", "hello")
	if got := put.Header().Get("ETag"); got != md5ETag("hello") {
		t.Fatalf("PUT ETag=%s, want %s", got, md5ETag("hello"))
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if got := serve(handler, method, "/images/a.txt", "").Header().Get("ETag"); got != md5ETag("hello") {
			t.Fatalf("%s ETag=%s", method, got)
		}
	}
	copied := serve(handler, http.MethodPut, "/images/b.txt", "", headerMap{"X-Amz-Copy-Source": "/images/a.txt"})
	var result copyObjectResult
	if err := xml.Unmarshal(copied.Body.Bytes(), &result); err != nil || result.ETag != md5ETag("hello") {
		t.Fatalf("copy ETag=%s err=%v", result.ETag, err)
	}
	var listed listBucketResult
	if err := xml.Unmarshal(serve(handler, http.MethodGet, "/images?list-type=2&prefix=a", "").Body.Bytes(), &listed); err != nil || listed.Contents[0].ETag != md5ETag("hello") {
		t.Fatalf("list ETag err=%v %+v", err, listed.Contents)
	}
	body, contentType := postUploadBody(t, map[string]string{"key": "posted.txt"}, "posted")
	posted, _ := postForm(handler, body, contentType)
	if posted.Header().Get("ETag") != md5ETag("posted") {
		t.Fatalf("POST status=%d ETag=%s body=%s", posted.Code, posted.Header().Get("ETag"), posted.Body.String())
	}
	object, err := handler.svc.Store.GetObject(t.Context(), "images", "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("hello"))
	if object.ChecksumSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("stored SHA-256=%q", object.ChecksumSHA256)
	}
}

func TestMultipartETagsFollowS3(t *testing.T) {
	handler := newLargeCapacityHandler(t)
	first, second := strings.Repeat("a", minPart), "tail"
	uploadID := startUpload(t, handler, "/images/m.bin")
	one := putPart(t, handler, "/images/m.bin", uploadID, 1, first)
	two := putPart(t, handler, "/images/m.bin", uploadID, 2, second)
	if one != md5ETag(first) || two != md5ETag(second) {
		t.Fatalf("part ETags=%s %s", one, two)
	}
	parts := serve(handler, http.MethodGet, "/images/m.bin?uploadId="+uploadID, "")
	expectStatus(t, parts, http.StatusOK, strings.Trim(md5ETag(second), `"`))
	done := serve(handler, http.MethodPost, "/images/m.bin?uploadId="+uploadID, completeXML(partXML(1, one), partXML(2, two)))
	var result completeMultipartUploadResult
	if err := xml.Unmarshal(done.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	want := compositeETag(first, second)
	if result.ETag != want {
		t.Fatalf("complete ETag=%s, want %s; %s", result.ETag, want, done.Body.String())
	}
	if got := serve(handler, http.MethodHead, "/images/m.bin", "").Header().Get("ETag"); got != want {
		t.Fatalf("HEAD ETag=%s", got)
	}
	// A copy of a multipart object is a single part again.
	copied := serve(handler, http.MethodPut, "/images/c.bin", "", headerMap{"X-Amz-Copy-Source": "/images/m.bin"})
	expectStatus(t, copied, http.StatusOK, strings.Trim(md5ETag(first+second), `"`))
}

// Rows written by earlier releases keep the ETag they were stored with.
func TestStoredETagOfOlderRowsKeepsWorking(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/old.txt", "legacy")
	current, err := handler.svc.Store.GetObject(t.Context(), "images", "old.txt")
	if err != nil {
		t.Fatal(err)
	}
	const legacy = `"legacy-sha-etag"`
	older := domain.ObjectRecord{Bucket: current.Bucket, Key: current.Key, ProviderAccountID: current.ProviderAccountID, RemoteBucket: current.RemoteBucket, RemoteKey: current.RemoteKey,
		Size: current.Size, ContentType: current.ContentType, ETag: legacy, ChecksumSHA256: current.ChecksumSHA256, ReplicaStatus: "none", Generation: current.Generation, CreatedAt: current.CreatedAt}
	storetest.IndexObject(t, handler.svc.Store, older)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if got := serve(handler, method, "/images/old.txt", "").Header().Get("ETag"); got != legacy {
			t.Fatalf("%s ETag=%s", method, got)
		}
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/old.txt", "", headerMap{"If-None-Match": legacy}), http.StatusNotModified)
	expectStatus(t, serve(handler, http.MethodGet, "/images/old.txt", "", headerMap{"If-Match": md5ETag("legacy")}), http.StatusPreconditionFailed)

	// Moving the content to another blob keeps the ETag clients know.
	if err := handler.svc.Store.UpsertProvider(t.Context(), domain.ProviderAccount{ID: "local-two", Name: "two", Kind: domain.ProviderKindLocal, Bucket: "images", CapacityBytes: 1 << 20, Priority: 2, Enabled: true, Settings: map[string]string{"path": t.TempDir()}}); err != nil {
		t.Fatal(err)
	}
	job, err := handler.svc.CreateMigrationJob(t.Context(), app.CreateMigrationJobInput{Bucket: "images", SourceProviderID: "local-test", TargetProviderID: "local-two", Mode: domain.MigrationModeMove, Confirm: app.MigrationMoveConfirmationPhrase})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		moved, err := handler.svc.Store.GetObject(t.Context(), "images", "old.txt")
		if err != nil {
			t.Fatal(err)
		}
		if moved.ProviderAccountID == "local-two" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("migration %s did not finish", job.ID)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := serve(handler, http.MethodHead, "/images/old.txt", "").Header().Get("ETag"); got != legacy {
		t.Fatalf("ETag after move=%s", got)
	}
	expectObject(t, handler, "/images/old.txt", "legacy")
	expectStatus(t, serve(handler, http.MethodPut, "/images/old.txt", "newer", headerMap{"If-Match": legacy}), http.StatusOK)
}

var exampleHeaders = headerMap{
	"Content-Type":        "text/csv",
	"Content-Disposition": `attachment; filename="r.csv"`,
	"Cache-Control":       "max-age=60",
	"Content-Encoding":    "gzip",
	"Content-Language":    "es",
	"Expires":             "Thu, 01 Dec 2033 16:00:00 GMT",
	"X-Amz-Meta-Owner":    "Ana",
	"X-Amz-Tagging":       "a=1&b=2",
}

func expectStoredHeaders(t *testing.T, handler *Handler, target string) {
	t.Helper()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		response := serve(handler, method, target, "")
		expectStatus(t, response, http.StatusOK)
		for name, want := range exampleHeaders {
			if name == "X-Amz-Meta-Owner" || name == "X-Amz-Tagging" {
				continue
			}
			if got := response.Header().Get(name); got != want {
				t.Fatalf("%s %s: %s=%q, want %q", method, target, name, got, want)
			}
		}
		if got := exactHeader(response.Header(), "x-amz-meta-owner"); len(got) != 1 || got[0] != "Ana" {
			t.Fatalf("%s %s: lowercased metadata header missing: %v", method, target, response.Header())
		}
	}
}

func TestStandardHeadersAndMetadataArePreserved(t *testing.T) {
	handler := newLargeCapacityHandler(t)
	mustPut(t, handler, "/images/h.csv", "data", exampleHeaders)
	expectStoredHeaders(t, handler, "/images/h.csv")
	if got := serve(handler, http.MethodGet, "/images/h.csv", "").Header().Get("X-Amz-Tagging-Count"); got != "2" {
		t.Fatalf("tagging count=%q", got)
	}

	t.Run("copy keeps them and replace takes the request ones", func(t *testing.T) {
		expectStatus(t, serve(handler, http.MethodPut, "/images/copy.csv", "", headerMap{"X-Amz-Copy-Source": "/images/h.csv", "Cache-Control": "ignored"}), http.StatusOK)
		expectStoredHeaders(t, handler, "/images/copy.csv")
		expectStatus(t, serve(handler, http.MethodPut, "/images/replaced.csv", "", headerMap{"X-Amz-Copy-Source": "/images/h.csv", "X-Amz-Metadata-Directive": "REPLACE", "Cache-Control": "no-store"}), http.StatusOK)
		replaced := serve(handler, http.MethodHead, "/images/replaced.csv", "")
		if replaced.Header().Get("Cache-Control") != "no-store" || replaced.Header().Get("Content-Disposition") != "" || len(exactHeader(replaced.Header(), "x-amz-meta-owner")) != 0 {
			t.Fatalf("replace headers=%v", replaced.Header())
		}
	})
	t.Run("multipart captures them at create", func(t *testing.T) {
		request := serve(handler, http.MethodPost, "/images/multi.csv?uploads", "", exampleHeaders)
		var created initiateMultipartUploadResult
		if err := xml.Unmarshal(request.Body.Bytes(), &created); err != nil {
			t.Fatal(err)
		}
		part := putPart(t, handler, "/images/multi.csv", created.UploadID, 1, "data")
		expectStatus(t, serve(handler, http.MethodPost, "/images/multi.csv?uploadId="+created.UploadID, completeXML(partXML(1, part))), http.StatusOK)
		expectStoredHeaders(t, handler, "/images/multi.csv")
	})
	t.Run("post form fields", func(t *testing.T) {
		fields := map[string]string{"key": "posted.csv"}
		for name, value := range exampleHeaders {
			if name != "X-Amz-Tagging" {
				fields[strings.ToLower(name)] = value
			}
		}
		body, contentType := postUploadBody(t, fields, "data")
		posted, _ := postForm(handler, body, contentType)
		expectStatus(t, posted, http.StatusNoContent)
		expectStoredHeaders(t, handler, "/images/posted.csv")
	})
	t.Run("aws-chunked is not stored", func(t *testing.T) {
		body := "4\r\ndata\r\n0\r\n\r\n"
		mustPut(t, handler, "/images/chunked.csv", body, headerMap{"Content-Encoding": "aws-chunked,gzip", "X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length": "4"})
		if got := serve(handler, http.MethodHead, "/images/chunked.csv", "").Header().Get("Content-Encoding"); got != "gzip" {
			t.Fatalf("Content-Encoding=%q", got)
		}
	})
	t.Run("versions and trash restore keep them", func(t *testing.T) {
		enableVersioning(t, handler)
		version := mustPut(t, handler, "/images/ver.csv", "data", exampleHeaders).Header().Get("X-Amz-Version-Id")
		mustPut(t, handler, "/images/ver.csv", "plain")
		expectStoredHeaders(t, handler, "/images/ver.csv?versionId="+version)
		marker := serve(handler, http.MethodDelete, "/images/ver.csv?versionId="+serve(handler, http.MethodHead, "/images/ver.csv", "").Header().Get("X-Amz-Version-Id"), "")
		expectStatus(t, marker, http.StatusNoContent)
		expectStoredHeaders(t, handler, "/images/ver.csv")

		bucket, err := handler.svc.Store.GetBucket(t.Context(), "images")
		if err != nil {
			t.Fatal(err)
		}
		bucket.VersioningEnabled, bucket.TrashEnabled, bucket.TrashRetentionDays = false, true, 1
		if err := handler.svc.SaveBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/images/trash.csv", "data", exampleHeaders)
		etag := serve(handler, http.MethodHead, "/images/trash.csv", "").Header().Get("ETag")
		expectStatus(t, serve(handler, http.MethodDelete, "/images/trash.csv", ""), http.StatusNoContent)
		entries, err := handler.svc.Store.ListTrashObjects(t.Context(), 10)
		if err != nil || len(entries) != 1 {
			t.Fatalf("trash=%v err=%v", entries, err)
		}
		if _, err := handler.svc.RestoreTrashObject(t.Context(), entries[0].ID); err != nil {
			t.Fatal(err)
		}
		expectStoredHeaders(t, handler, "/images/trash.csv")
		if got := serve(handler, http.MethodHead, "/images/trash.csv", "").Header().Get("ETag"); got != etag {
			t.Fatalf("restored ETag=%s, want %s", got, etag)
		}
	})
	t.Run("tag changes keep them", func(t *testing.T) {
		mustPut(t, handler, "/images/tagged.csv", "data", exampleHeaders)
		expectStatus(t, serve(handler, http.MethodPut, "/images/tagged.csv?tagging", "<Tagging><TagSet><Tag><Key>z</Key><Value>9</Value></Tag></TagSet></Tagging>"), http.StatusOK)
		expectStoredHeaders(t, handler, "/images/tagged.csv")
	})
}

func TestResponseOverrides(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/o.txt", "data", headerMap{"Content-Type": "text/plain", "Cache-Control": "max-age=1"})
	query := "?response-content-type=application/json&response-content-disposition=inline&response-cache-control=no-cache&response-content-language=fr&response-content-encoding=identity&response-expires=Thu,%2001%20Dec%202033%2016:00:00%20GMT"
	response := serve(handler, http.MethodGet, "/images/o.txt"+query, "")
	expectStatus(t, response, http.StatusOK)
	for name, want := range map[string]string{"Content-Type": "application/json", "Content-Disposition": "inline", "Cache-Control": "no-cache", "Content-Language": "fr", "Content-Encoding": "identity", "Expires": "Thu, 01 Dec 2033 16:00:00 GMT"} {
		if got := response.Header().Get(name); got != want {
			t.Fatalf("%s=%q, want %q", name, got, want)
		}
	}
	anonymous := httptest.NewRecorder()
	handler.ServeHTTP(anonymous, httptest.NewRequest(http.MethodGet, "/images/o.txt?response-content-type=text/html", nil))
	expectStatus(t, anonymous, http.StatusForbidden)
	if anonymous.Header().Get("Content-Type") == "text/html" {
		t.Fatal("anonymous override applied")
	}
}

// postUploadBody builds a signed POST upload whose policy covers every field.
func postUploadBody(t *testing.T, extra map[string]string, content string) ([]byte, string) {
	t.Helper()
	now := time.Now().UTC()
	date := now.Format("20060102")
	fields := map[string]string{"x-amz-algorithm": "AWS4-HMAC-SHA256", "x-amz-credential": "ak/" + date + "/auto/s3/aws4_request", "x-amz-date": now.Format("20060102T150405Z")}
	maps.Copy(fields, extra)
	conditions := []any{map[string]string{"bucket": "images"}}
	for name, value := range fields {
		conditions = append(conditions, map[string]string{name: value})
	}
	document, err := json.Marshal(map[string]any{"expiration": now.Add(10 * time.Minute).Format(time.RFC3339), "conditions": conditions})
	if err != nil {
		t.Fatal(err)
	}
	fields["policy"] = base64.StdEncoding.EncodeToString(document)
	fields["x-amz-signature"] = hex.EncodeToString(hmacSHA256(deriveSigningKey("sk", date, "auto", "s3"), fields["policy"]))
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for name, value := range fields {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	file, err := writer.CreateFormFile("file", "upload.bin")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte(content))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes(), writer.FormDataContentType()
}
