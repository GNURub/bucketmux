package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminAPIKeepsObjectLockConsistent(t *testing.T) {
	handler, cleanup := newTestAdminHandler(t)
	defer cleanup()
	post := func(path, body string) int {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.SetBasicAuth("admin", "change-me")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		return res.Code
	}
	if code := post("/admin/api/buckets", `{"name":"vault","object_lock_enabled":true,"versioning_enabled":true}`); code != http.StatusCreated {
		t.Fatalf("legitimate create status=%d", code)
	}
	for name, body := range map[string]string{
		"lock without versioning": `{"name":"other","object_lock_enabled":true}`,
		"suspend versioning":      `{"name":"vault","object_lock_enabled":true,"versioning_enabled":false}`,
		"disable lock":            `{"name":"vault","versioning_enabled":false}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code := post("/admin/api/buckets", body); code != http.StatusBadRequest {
				t.Errorf("buckets status=%d, want 400", code)
			}
			if code := post("/admin/api/declarative/apply", `{"buckets":[`+body+`]}`); code != http.StatusBadRequest {
				t.Errorf("declarative status=%d, want 400", code)
			}
			bucket, err := handler.svc.Store.GetBucket(t.Context(), "vault")
			if err != nil || !bucket.ObjectLockEnabled || !bucket.VersioningEnabled {
				t.Errorf("vault=%+v err=%v", bucket, err)
			}
		})
	}
}

func TestAdminAPIRejectsUnusableDefaultRetention(t *testing.T) {
	handler, cleanup := newTestAdminHandler(t)
	defer cleanup()
	for _, path := range []string{"/admin/api/buckets", "/admin/api/declarative/apply"} {
		body := `{"name":"vault","object_lock_enabled":true,"versioning_enabled":true,"default_retention_mode":"COMPLIANCE","default_retention_days":200000}`
		if path == "/admin/api/declarative/apply" {
			body = `{"buckets":[` + body + `]}`
		}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.SetBasicAuth("admin", "change-me")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != http.StatusBadRequest {
			t.Errorf("%s status=%d, want 400", path, res.Code)
		}
	}
}
