package gateway

import (
	"context"
	"encoding/xml"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

const minPart = 5 << 20

func newLargeCapacityHandler(t *testing.T) *Handler {
	t.Helper()
	dataDir := t.TempDir()
	svc, err := app.NewService(context.Background(), config.Config{
		Server:  config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "switcher.db"), MasterKey: "test-master-key"},
		S3:      config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"},
		Buckets: []config.BucketConfig{{Name: "images"}},
		Providers: []config.ProviderConfig{{
			ID: "local-test", Name: "Local test", Kind: string(domain.ProviderKindLocal), Bucket: "images",
			CapacityBytes: 256 << 20, Priority: 1, Enabled: new(true),
			Settings: map[string]string{"path": filepath.Join(dataDir, "objects")},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return NewHandler(svc)
}

func putPart(t *testing.T, handler http.Handler, target, uploadID string, number int, body string) string {
	t.Helper()
	response := serve(handler, http.MethodPut, target+"?partNumber="+strconv.Itoa(number)+"&uploadId="+uploadID, body)
	expectStatus(t, response, http.StatusOK)
	return response.Header().Get("ETag")
}

func completeXML(parts ...string) string {
	return "<CompleteMultipartUpload>" + strings.Join(parts, "") + "</CompleteMultipartUpload>"
}

func partXML(number int, etag string) string {
	return "<Part><PartNumber>" + strconv.Itoa(number) + "</PartNumber><ETag>" + etag + "</ETag></Part>"
}

func TestCompleteMultipartUploadValidatesTheRequest(t *testing.T) {
	handler := newLargeCapacityHandler(t)
	mustPut(t, handler, "/images/m.bin", "existing")
	uploadID := startUpload(t, handler, "/images/m.bin")
	large := strings.Repeat("a", minPart)
	one := putPart(t, handler, "/images/m.bin", uploadID, 1, large)
	two := putPart(t, handler, "/images/m.bin", uploadID, 2, "small")
	three := putPart(t, handler, "/images/m.bin", uploadID, 3, "tail")
	for name, tt := range map[string]struct{ body, code string }{
		"empty body":           {"", "MalformedXML"},
		"garbage":              {"not xml", "MalformedXML"},
		"truncated":            {"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>", "MalformedXML"},
		"wrong root":           {"<Other>" + partXML(1, one) + "</Other>", "MalformedXML"},
		"no parts":             {completeXML(), "MalformedXML"},
		"oversized":            {completeXML(partXML(1, one) + "<X>" + strings.Repeat("a", 5<<20) + "</X>"), "MalformedXML"},
		"unknown part":         {completeXML(partXML(1, one), partXML(9, two)), "InvalidPart"},
		"wrong etag":           {completeXML(partXML(1, two)), "InvalidPart"},
		"missing etag":         {completeXML("<Part><PartNumber>1</PartNumber></Part>"), "InvalidPart"},
		"descending":           {completeXML(partXML(2, two), partXML(1, one)), "InvalidPartOrder"},
		"duplicate":            {completeXML(partXML(1, one), partXML(1, one)), "InvalidPartOrder"},
		"small non-final part": {completeXML(partXML(2, two), partXML(3, three)), "EntityTooSmall"},
	} {
		t.Run(name, func(t *testing.T) {
			response := serve(handler, http.MethodPost, "/images/m.bin?uploadId="+uploadID, tt.body)
			expectStatus(t, response, http.StatusBadRequest, "<Code>"+tt.code+"</Code>")
			expectObject(t, handler, "/images/m.bin", "existing")
		})
	}
	// Quoting of ETags is not significant, and the final part may be small.
	response := serve(handler, http.MethodPost, "/images/m.bin?uploadId="+uploadID, completeXML(partXML(1, strings.Trim(one, `"`)), partXML(3, three)))
	expectStatus(t, response, http.StatusOK, "CompleteMultipartUploadResult")
	expectObject(t, handler, "/images/m.bin", large+"tail")
}

func TestUploadPartCopy(t *testing.T) {
	handler := newLargeCapacityHandler(t)
	etag := mustPut(t, handler, "/images/src.txt", "0123456789").Header().Get("ETag")
	mustPut(t, handler, "/images/empty.txt", "")
	uploadID := startUpload(t, handler, "/images/dst.txt")
	partTarget := func(number int) string {
		return "/images/dst.txt?partNumber=" + strconv.Itoa(number) + "&uploadId=" + uploadID
	}
	source := headerMap{"X-Amz-Copy-Source": "/images/src.txt"}
	noParts := func(t *testing.T) {
		t.Helper()
		listed := serve(handler, http.MethodGet, "/images/dst.txt?uploadId="+uploadID, "")
		if strings.Contains(listed.Body.String(), "<Part>") {
			t.Fatalf("a part was stored: %s", listed.Body.String())
		}
	}
	scoped := credentialHeaders(t, handler, app.AccessCredentialInput{PrefixPatterns: []string{"dst*"}})
	for name, tt := range map[string]struct {
		headers []headerMap
		body    string
		status  int
	}{
		"unauthorized source":  {[]headerMap{source, scoped}, "", http.StatusForbidden},
		"missing source":       {[]headerMap{{"X-Amz-Copy-Source": "/images/nope"}}, "", http.StatusNotFound},
		"empty source":         {[]headerMap{{"X-Amz-Copy-Source": "/images/empty.txt"}}, "", http.StatusBadRequest},
		"range past end":       {[]headerMap{source, {"X-Amz-Copy-Source-Range": "bytes=5-10"}}, "", http.StatusBadRequest},
		"range reversed":       {[]headerMap{source, {"X-Amz-Copy-Source-Range": "bytes=5-4"}}, "", http.StatusBadRequest},
		"range open ended":     {[]headerMap{source, {"X-Amz-Copy-Source-Range": "bytes=5-"}}, "", http.StatusBadRequest},
		"range suffix":         {[]headerMap{source, {"X-Amz-Copy-Source-Range": "bytes=-5"}}, "", http.StatusBadRequest},
		"failed condition":     {[]headerMap{source, {"X-Amz-Copy-Source-If-Match": `"stale"`}}, "", http.StatusPreconditionFailed},
		"unexpected body":      {[]headerMap{source}, "payload", http.StatusBadRequest},
		"range without source": {[]headerMap{{"X-Amz-Copy-Source-Range": "bytes=0-1"}}, "", http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodPut, partTarget(1), tt.body, tt.headers...), tt.status)
			noParts(t)
		})
	}
	ranged := serve(handler, http.MethodPut, partTarget(1), "", source, headerMap{"X-Amz-Copy-Source-Range": "bytes=2-5", "X-Amz-Copy-Source-If-Match": etag})
	expectStatus(t, ranged, http.StatusOK, "<CopyPartResult", "<ETag>", "<LastModified>")
	var result struct{ ETag string }
	if err := xml.Unmarshal(ranged.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	handler.svc.Config.Server.MaxMultipartPartBytes = 6 << 20
	mustPut(t, handler, "/images/big.bin", strings.Repeat("b", minPart))
	big := serve(handler, http.MethodPut, partTarget(2), "", headerMap{"X-Amz-Copy-Source": "images/big.bin"})
	expectStatus(t, big, http.StatusOK, "<CopyPartResult")
	listed := serve(handler, http.MethodGet, "/images/dst.txt?uploadId="+uploadID, "")
	expectStatus(t, listed, http.StatusOK, "<Size>4</Size>", "<Size>"+strconv.Itoa(minPart)+"</Size>")
	third := serve(handler, http.MethodPut, partTarget(3), "", source)
	var final struct{ ETag string }
	if err := xml.Unmarshal(third.Body.Bytes(), &final); err != nil {
		t.Fatal(err)
	}
	var bigResult struct{ ETag string }
	if err := xml.Unmarshal(big.Body.Bytes(), &bigResult); err != nil {
		t.Fatal(err)
	}
	done := serve(handler, http.MethodPost, "/images/dst.txt?uploadId="+uploadID, completeXML(partXML(2, bigResult.ETag), partXML(3, final.ETag)))
	expectStatus(t, done, http.StatusOK)
	expectObject(t, handler, "/images/dst.txt", strings.Repeat("b", minPart)+"0123456789")
}

func TestCreateMultipartUploadRejectsObjectLockHeaders(t *testing.T) {
	handler := newSafetyHandler(t)
	response := serve(handler, http.MethodPost, "/images/locked.bin?uploads", "", headerMap{"X-Amz-Object-Lock-Legal-Hold": "ON"})
	expectStatus(t, response, http.StatusNotImplemented, "NotImplemented")
}
