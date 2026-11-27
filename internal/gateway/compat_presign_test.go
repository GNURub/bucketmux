package gateway

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func presigned(t *testing.T, handler *Handler, method, target string, query url.Values, body string, headers ...headerMap) *httptest.ResponseRecorder {
	t.Helper()
	parsed, err := url.Parse("http://example.com" + target)
	if err != nil {
		t.Fatal(err)
	}
	parsed.RawQuery = query.Encode()
	signed, ok := handler.auth.PresignURL(method, *parsed, time.Minute)
	if !ok {
		t.Fatal("presign failed")
	}
	request := httptest.NewRequest(method, signed, strings.NewReader(body))
	for _, set := range headers {
		for name, value := range set {
			request.Header.Set(name, value)
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func TestPresignedURLHonoursHoistedParameters(t *testing.T) {
	handler := newSafetyHandler(t)
	put := presigned(t, handler, http.MethodPut, "/images/p.txt", url.Values{
		"x-amz-meta-owner": {"ana"}, "x-amz-tagging": {"a=1&b=2"}, "x-amz-acl": {"private"}, "x-amz-storage-class": {"STANDARD"},
		"x-amz-sdk-checksum-algorithm": {"CRC32"}, "x-amz-checksum-crc32": {"NhCmhg=="}, "x-id": {"PutObject"}, "X-Amz-User-Agent": {"sdk"}, "X-Amz-Content-Sha256": {"UNSIGNED-PAYLOAD"},
	}, "hello")
	expectStatus(t, put, http.StatusOK)
	head := serve(handler, http.MethodHead, "/images/p.txt", "")
	if got := exactHeader(head.Header(), "x-amz-meta-owner"); len(got) != 1 || got[0] != "ana" || head.Header().Get("X-Amz-Tagging-Count") != "2" {
		t.Fatalf("headers=%v", head.Header())
	}
	expectStatus(t, presigned(t, handler, http.MethodGet, "/images/p.txt", url.Values{"x-amz-checksum-mode": {"ENABLED"}}, ""), http.StatusOK)

	t.Run("a hoisted checksum is verified", func(t *testing.T) {
		response := presigned(t, handler, http.MethodPut, "/images/p.txt", url.Values{"x-amz-checksum-crc32": {"NhCmhg=="}}, "other")
		expectStatus(t, response, http.StatusBadRequest, "BadDigest")
		expectObject(t, handler, "/images/p.txt", "hello")
	})
	t.Run("multipart create takes hoisted metadata", func(t *testing.T) {
		created := presigned(t, handler, http.MethodPost, "/images/m.txt", url.Values{"uploads": {""}, "x-amz-meta-owner": {"mia"}}, "")
		expectStatus(t, created, http.StatusOK, "<UploadId>")
		id := between(created.Body.String(), "<UploadId>", "</UploadId>")
		part := putPart(t, handler, "/images/m.txt", id, 1, "x")
		expectStatus(t, serve(handler, http.MethodPost, "/images/m.txt?uploadId="+id, completeXML(partXML(1, part))), http.StatusOK)
		if got := exactHeader(serve(handler, http.MethodHead, "/images/m.txt", "").Header(), "x-amz-meta-owner"); len(got) != 1 || got[0] != "mia" {
			t.Fatalf("metadata=%v", got)
		}
	})
	for name, tt := range map[string]struct {
		parameter, value string
		status           int
		code             string
	}{
		"sse":           {"x-amz-server-side-encryption", "AES256", 501, "NotImplemented"},
		"sse-c":         {"x-amz-server-side-encryption-customer-algorithm", "AES256", 501, "NotImplemented"},
		"unknown":       {"x-amz-something-new", "1", 501, "NotImplemented"},
		"public acl":    {"x-amz-acl", "public-read", 400, "AccessControlListNotSupported"},
		"storage class": {"x-amz-storage-class", "GLACIER", 400, "InvalidStorageClass"},
		"object lock":   {"x-amz-object-lock-mode", "COMPLIANCE", 501, "NotImplemented"},
		"payload hash":  {"X-Amz-Content-Sha256", strings.Repeat("a", 64), 501, "NotImplemented"},
	} {
		t.Run(name, func(t *testing.T) {
			response := presigned(t, handler, http.MethodPut, "/images/p.txt", url.Values{tt.parameter: {tt.value}}, "changed")
			expectStatus(t, response, tt.status, "<Code>"+tt.code+"</Code>")
			expectObject(t, handler, "/images/p.txt", "hello")
		})
	}
}

func between(text, start, end string) string {
	_, rest, _ := strings.Cut(text, start)
	value, _, _ := strings.Cut(rest, end)
	return value
}

// A request must never appear to get encryption or public access.
func TestUnsupportedWriteModeHeaders(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep", "original")
	uploadTarget := "/images/keep?uploads"
	writes := map[string]func(headers headerMap) *httptest.ResponseRecorder{
		"put": func(headers headerMap) *httptest.ResponseRecorder {
			return serve(handler, http.MethodPut, "/images/keep", "changed", headers)
		},
		"copy": func(headers headerMap) *httptest.ResponseRecorder {
			headers = headerMap{"X-Amz-Copy-Source": "/images/keep", firstKey(headers): headers[firstKey(headers)]}
			return serve(handler, http.MethodPut, "/images/keep", "", headers)
		},
		"multipart": func(headers headerMap) *httptest.ResponseRecorder {
			return serve(handler, http.MethodPost, uploadTarget, "", headers)
		},
	}
	rejected := map[string]struct {
		header, value string
		status        int
		code          string
	}{
		"sse-s3":      {"X-Amz-Server-Side-Encryption", "AES256", 501, "NotImplemented"},
		"sse-kms key": {"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id", "k", 501, "NotImplemented"},
		"sse-c":       {"X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256", 501, "NotImplemented"},
		"copy sse-c":  {"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm", "AES256", 501, "NotImplemented"},
		"public-read": {"X-Amz-Acl", "public-read", 400, "AccessControlListNotSupported"},
		"grant":       {"X-Amz-Grant-Read", "uri=x", 400, "AccessControlListNotSupported"},
		"class":       {"X-Amz-Storage-Class", "STANDARD_IA", 400, "InvalidStorageClass"},
		"redirect":    {"X-Amz-Website-Redirect-Location", "/x", 501, "NotImplemented"},
	}
	for operation, write := range writes {
		for name, tt := range rejected {
			t.Run(operation+" "+name, func(t *testing.T) {
				expectStatus(t, write(headerMap{tt.header: tt.value}), tt.status, "<Code>"+tt.code+"</Code>")
				expectObject(t, handler, "/images/keep", "original")
			})
		}
	}
	t.Run("reads with SSE-C are refused", func(t *testing.T) {
		expectStatus(t, serve(handler, http.MethodGet, "/images/keep", "", headerMap{"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256"}), http.StatusNotImplemented)
	})
	t.Run("harmless values are accepted", func(t *testing.T) {
		for _, headers := range []headerMap{{"X-Amz-Acl": "private"}, {"X-Amz-Acl": "bucket-owner-full-control"}, {"X-Amz-Acl": "bucket-owner-read"}, {"X-Amz-Storage-Class": "STANDARD"}} {
			mustPut(t, handler, "/images/ok", "x", headers)
		}
		expectStatus(t, serve(handler, http.MethodPut, "/private-bucket", "", headerMap{"X-Amz-Acl": "private"}), http.StatusOK)
		expectStatus(t, serve(handler, http.MethodPut, "/public-bucket", "", headerMap{"X-Amz-Acl": "public-read"}), http.StatusBadRequest, "AccessControlListNotSupported")
	})
	t.Run("post form fields", func(t *testing.T) {
		for name, tt := range map[string]struct {
			field, value string
			status       int
		}{
			"private acl": {"acl", "private", 204}, "public acl": {"acl", "public-read", 400}, "sse": {"x-amz-server-side-encryption", "AES256", 501}, "class": {"x-amz-storage-class", "GLACIER", 400},
		} {
			body, contentType := postUploadBody(t, map[string]string{"key": "form", tt.field: tt.value}, "x")
			if response, _ := postForm(handler, body, contentType); response.Code != tt.status {
				t.Fatalf("%s: status=%d body=%s", name, response.Code, response.Body.String())
			}
		}
	})
}

func firstKey(headers headerMap) string {
	for name := range headers {
		return name
	}
	return ""
}

// aws-sdk-js v3 presigns a PutObject, whose body it does not know, with the
// checksum of an empty body. Real S3 accepts the upload.
func TestPresignedPlaceholderChecksumOfAnEmptyBodyIsNotEnforced(t *testing.T) {
	handler := newSafetyHandler(t)
	for algorithm, empty := range map[string]string{"crc32": "AAAAAA==", "crc32c": "AAAAAA==", "crc64nvme": "AAAAAAAAAAA=", "sha1": "2jmj7l5rSw0yVb/vlWAYkK/YBwk=", "sha256": "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="} {
		response := presigned(t, handler, http.MethodPut, "/images/"+algorithm, url.Values{"x-amz-checksum-" + algorithm: {empty}, "x-amz-sdk-checksum-algorithm": {strings.ToUpper(algorithm)}}, "a real body")
		expectStatus(t, response, http.StatusOK)
		expectObject(t, handler, "/images/"+algorithm, "a real body")
	}
	// A signed header keeps its full meaning.
	signed := serve(handler, http.MethodPut, "/images/header", "a real body", headerMap{"X-Amz-Checksum-Crc32": "AAAAAA=="})
	expectStatus(t, signed, http.StatusBadRequest, "BadDigest")
}
