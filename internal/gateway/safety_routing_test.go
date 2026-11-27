package gateway

import (
	"net/http"
	"testing"
)

func TestUnsupportedSubresourcesAreNotImplemented(t *testing.T) {
	objectRoutes := map[string][]string{
		http.MethodGet:    {"acl", "torrent", "attributes", "restore", "policy", "unknown", "list-type=2", "partNumber=1", "uploads", "tagging&acl"},
		http.MethodHead:   {"acl", "unknown", "partNumber=1", "tagging", "uploadId=abc"},
		http.MethodPut:    {"acl", "policy", "cors", "lifecycle", "encryption", "restore", "torrent", "attributes", "unknown", "uploads", "partNumber=1", "versionId=v-1", "tagging&acl"},
		http.MethodPost:   {"restore", "select&select-type=2", "unknown", "delete", "uploads&uploadId=abc"},
		http.MethodDelete: {"acl", "policy", "cors", "lifecycle", "encryption", "retention", "legal-hold", "partNumber=1", "torrent", "restore", "attributes", "unknown", "uploads"},
	}
	for method, queries := range objectRoutes {
		for _, query := range queries {
			t.Run("object "+method+" "+query, func(t *testing.T) {
				handler := newSafetyHandler(t)
				mustPut(t, handler, "/images/keep.txt", "original")
				response := serve(handler, method, "/images/keep.txt?"+query, "<AccessControlPolicy/>")
				if response.Code != http.StatusNotImplemented {
					t.Errorf("status=%d body=%s, want 501", response.Code, response.Body.String())
				}
				expectObject(t, handler, "/images/keep.txt", "original")
			})
		}
	}
	bucketRoutes := map[string][]string{
		http.MethodGet:    {"acl", "policy", "cors", "lifecycle", "encryption", "tagging", "accelerate", "retention", "legal-hold", "unknown", "list-type=1"},
		http.MethodHead:   {"acl", "versioning", "unknown"},
		http.MethodPut:    {"acl", "policy", "cors", "lifecycle", "encryption", "tagging", "retention", "legal-hold", "unknown", "location", "versions"},
		http.MethodPost:   {"restore", "unknown", "uploads", "delete&acl"},
		http.MethodDelete: {"acl", "policy", "cors", "lifecycle", "encryption", "tagging", "unknown"},
	}
	for method, queries := range bucketRoutes {
		for _, query := range queries {
			t.Run("bucket "+method+" "+query, func(t *testing.T) {
				handler := newSafetyHandler(t)
				mustPut(t, handler, "/images/keep.txt", "original")
				target := "/images"
				if query != "" {
					target += "?" + query
				}
				response := serve(handler, method, target, "")
				if response.Code != http.StatusNotImplemented {
					t.Errorf("status=%d body=%s, want 501", response.Code, response.Body.String())
				}
				expectObject(t, handler, "/images/keep.txt", "original")
			})
		}
	}
	t.Run("service GET unknown", func(t *testing.T) {
		expectStatus(t, serve(newSafetyHandler(t), http.MethodGet, "/?acl", ""), http.StatusNotImplemented, "<Code>NotImplemented</Code>")
	})
	t.Run("copy parameters hoisted into the query", func(t *testing.T) {
		handler := newSafetyHandler(t)
		mustPut(t, handler, "/images/keep.txt", "original")
		response := serve(handler, http.MethodPut, "/images/keep.txt?x-amz-copy-source=%2Fimages%2Fother", "")
		expectStatus(t, response, http.StatusNotImplemented)
		expectObject(t, handler, "/images/keep.txt", "original")
	})
	t.Run("empty versionId never targets the current object", func(t *testing.T) {
		handler := newSafetyHandler(t)
		mustPut(t, handler, "/images/keep.txt", "original")
		expectStatus(t, serve(handler, http.MethodDelete, "/images/keep.txt?versionId=", ""), http.StatusBadRequest, "InvalidArgument")
		expectObject(t, handler, "/images/keep.txt", "original")
	})
	t.Run("unauthenticated unsupported request stays forbidden", func(t *testing.T) {
		response := serve(newSafetyHandler(t), http.MethodGet, "/images?acl", "", headerMap{"X-S3LS-Secret-Key": "wrong"})
		expectStatus(t, response, http.StatusForbidden)
	})
}

func TestLegitimateQueryParametersAreAccepted(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt?x-id=PutObject&X-Amz-User-Agent=sdk&x-amz-checksum-crc32=AAAAAA%3D%3D", "original")
	for _, target := range []string{
		"/images/keep.txt?x-id=GetObject",
		"/images/keep.txt?response-content-type=text%2Fplain&response-content-disposition=attachment&response-cache-control=no-cache&response-content-encoding=identity&response-content-language=en&response-expires=0",
		"/images?list-type=2&prefix=k&delimiter=%2F&max-keys=5&start-after=a&continuation-token=YQ&fetch-owner=true&encoding-type=url&x-id=ListObjectsV2",
		"/images?prefix=k&marker=a&max-keys=5&delimiter=%2F&encoding-type=url",
		"/images?versions&prefix=k&delimiter=%2F&max-keys=5&key-marker=a&version-id-marker=b&encoding-type=url",
		"/images?location",
		"/images?versioning",
		"/images?object-lock",
		"/images?notification",
		"/?x-id=ListBuckets&max-buckets=10",
	} {
		t.Run(target, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodGet, target, ""), http.StatusOK)
		})
	}
	uploadID := startUpload(t, handler, "/images/multi.txt")
	expectStatus(t, serve(handler, http.MethodPut, "/images/multi.txt?partNumber=1&x-id=UploadPart&uploadId="+uploadID, "part"), http.StatusOK)
	expectStatus(t, serve(handler, http.MethodGet, "/images/multi.txt?max-parts=10&part-number-marker=0&x-id=ListParts&uploadId="+uploadID, ""), http.StatusOK)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/multi.txt?x-id=AbortMultipartUpload&uploadId="+uploadID, ""), http.StatusNoContent)
	expectStatus(t, serve(handler, http.MethodHead, "/images/keep.txt?x-id=HeadObject", ""), http.StatusOK)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/keep.txt?x-id=DeleteObject", ""), http.StatusNoContent)
}
