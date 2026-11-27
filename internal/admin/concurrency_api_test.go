package admin

import (
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestAdminLifecyclePutHonoursExpectedRules(t *testing.T) {
	api := newProtectionAPI(t)
	path := "/admin/api/buckets/vault/lifecycle"
	rule := map[string]any{"id": "x", "prefix": "tmp/", "expire_after_days": 2, "enabled": true}
	other := map[string]any{"id": "y", "expire_after_days": 5, "enabled": true}
	api.call(http.MethodPut, path, map[string]any{"rules": []any{rule}, "expected_rules": []any{}}, http.StatusOK)
	// A second writer that read the empty list must not drop the first rule.
	api.call(http.MethodPut, path, map[string]any{"rules": []any{other}, "expected_rules": []any{}}, http.StatusConflict)
	if got := api.call(http.MethodGet, path, nil, http.StatusOK)["rules"].([]any); len(got) != 1 || got[0].(map[string]any)["id"] != "x" {
		t.Fatalf("rules=%v", got)
	}
	api.requireAudit("bucket.lifecycle_set", 1)
}

func TestAdminBucketUpsertHonoursIfUpdatedAt(t *testing.T) {
	api := newProtectionAPI(t)
	read, err := api.handler.svc.Store.GetBucket(t.Context(), "vault")
	if err != nil {
		t.Fatal(err)
	}
	stale := url.QueryEscape(read.UpdatedAt.Format(time.RFC3339Nano))
	body := map[string]any{"name": "vault", "versioning_enabled": true, "object_lock_enabled": true, "trash_enabled": true}
	api.call(http.MethodPut, "/admin/api/buckets/vault/lifecycle", map[string]any{"rules": []any{map[string]any{"id": "x", "expire_after_days": 2}}}, http.StatusOK)
	api.call(http.MethodPost, "/admin/api/buckets?if_updated_at="+stale, body, http.StatusConflict)
	api.call(http.MethodPost, "/admin/api/buckets?if_updated_at=yesterday", body, http.StatusBadRequest)
	api.call(http.MethodPost, "/admin/api/buckets?if_updated_at="+stale, map[string]any{"name": "ghost"}, http.StatusNotFound)
	fresh, err := api.handler.svc.Store.GetBucket(t.Context(), "vault")
	if err != nil || len(fresh.LifecycleRules) != 1 || fresh.TrashEnabled {
		t.Fatalf("bucket=%+v err=%v", fresh, err)
	}
	api.call(http.MethodPost, "/admin/api/buckets?if_updated_at="+url.QueryEscape(fresh.UpdatedAt.Format(time.RFC3339Nano)), body, http.StatusCreated)
}
