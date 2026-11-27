package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestAdminDeletesOnlyEmptyBuckets(t *testing.T) {
	handler, cleanup := newTestAdminHandler(t)
	defer cleanup()
	call := func(method, path string, authenticated bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(""))
		if authenticated {
			req.SetBasicAuth("admin", "change-me")
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		return res
	}
	if _, err := handler.svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: "spare"}); err != nil {
		t.Fatal(err)
	}
	if _, err := handler.svc.CreateMultipartUpload(t.Context(), "images", "k", ""); err != nil {
		t.Fatal(err)
	}
	if res := call(http.MethodDelete, "/admin/api/buckets/spare", false); res.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous status=%d", res.Code)
	}
	if res := call(http.MethodGet, "/admin/api/buckets/spare", true); res.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status=%d", res.Code)
	}
	for path, want := range map[string]int{"/admin/api/buckets/images": http.StatusConflict, "/admin/api/buckets/ghost": http.StatusNotFound, "/admin/api/buckets/spare": http.StatusNoContent} {
		if res := call(http.MethodDelete, path, true); res.Code != want {
			t.Fatalf("%s status=%d, want %d: %s", path, res.Code, want, res.Body.String())
		}
	}
	events, err := handler.svc.Store.ListAuditEvents(t.Context(), 20)
	if err != nil {
		t.Fatal(err)
	}
	audited := 0
	for _, event := range events {
		if event.Action == "bucket.deleted" && event.Bucket == "spare" {
			audited++
		}
	}
	if audited != 1 {
		t.Fatalf("audit events=%+v", events)
	}
}
