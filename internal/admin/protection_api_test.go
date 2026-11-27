package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

type protectionAPI struct {
	t       *testing.T
	handler *Handler
}

func newProtectionAPI(t *testing.T) protectionAPI {
	t.Helper()
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	t.Cleanup(cleanup)
	if err := handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "vault", VersioningEnabled: true, ObjectLockEnabled: true}); err != nil {
		t.Fatal(err)
	}
	return protectionAPI{t: t, handler: handler}
}

func (api protectionAPI) put(bucket, key, content string) domain.ObjectRecord {
	api.t.Helper()
	object, err := api.handler.svc.PutObject(api.t.Context(), domain.PutObjectInput{Bucket: bucket, Key: key, Size: int64(len(content))}, strings.NewReader(content))
	if err != nil {
		api.t.Fatal(err)
	}
	return object
}

func (api protectionAPI) call(method, target string, body any, want int, headers ...string) map[string]any {
	api.t.Helper()
	encoded := ""
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			api.t.Fatal(err)
		}
		encoded = string(raw)
	}
	request := httptest.NewRequest(method, target, strings.NewReader(encoded))
	request.SetBasicAuth("admin", "change-me")
	request.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(headers); i += 2 {
		request.Header.Set(headers[i], headers[i+1])
	}
	response := httptest.NewRecorder()
	api.handler.ServeHTTP(response, request)
	if response.Code != want {
		api.t.Fatalf("%s %s %s: status=%d, want %d: %s", method, target, encoded, response.Code, want, response.Body.String())
	}
	var decoded map[string]any
	_ = json.Unmarshal(response.Body.Bytes(), &decoded)
	return decoded
}

func (api protectionAPI) auditActions() []string {
	api.t.Helper()
	events, err := api.handler.svc.Store.ListAuditEvents(api.t.Context(), 100)
	if err != nil {
		api.t.Fatal(err)
	}
	var actions []string
	for _, event := range events {
		actions = append(actions, event.Action)
	}
	return actions
}

func (api protectionAPI) requireAudit(action string, count int) {
	api.t.Helper()
	got := 0
	for _, recorded := range api.auditActions() {
		if recorded == action {
			got++
		}
	}
	if got != count {
		api.t.Fatalf("audit %q recorded %d times, want %d: %v", action, got, count, api.auditActions())
	}
}

type versionList struct {
	Versions []struct {
		Key          string `json:"key"`
		VersionID    string `json:"version_id"`
		IsLatest     bool   `json:"is_latest"`
		DeleteMarker bool   `json:"is_delete_marker"`
	} `json:"versions"`
	NextKeyMarker string `json:"next_key_marker"`
}

func (api protectionAPI) versions(query string) versionList {
	api.t.Helper()
	raw, err := json.Marshal(api.call(http.MethodGet, "/admin/api/object-versions?"+query, nil, http.StatusOK))
	if err != nil {
		api.t.Fatal(err)
	}
	var list versionList
	if err := json.Unmarshal(raw, &list); err != nil {
		api.t.Fatal(err)
	}
	return list
}

func TestNewAdminRoutesKeepAuthAndSameOrigin(t *testing.T) {
	api := newProtectionAPI(t)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/admin/api/object-versions?bucket=vault"},
		{http.MethodDelete, "/admin/api/object-versions"},
		{http.MethodGet, "/admin/api/multipart-uploads?bucket=vault"},
		{http.MethodDelete, "/admin/api/multipart-uploads"},
		{http.MethodPut, "/admin/api/object-retention"},
		{http.MethodPut, "/admin/api/object-legal-hold"},
		{http.MethodPut, "/admin/api/buckets/vault/lifecycle"},
		{http.MethodGet, "/admin/api/audit-events"},
	} {
		request := httptest.NewRequest(route.method, route.path, strings.NewReader("{}"))
		response := httptest.NewRecorder()
		api.handler.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s: status=%d", route.method, route.path, response.Code)
		}
		if route.method != http.MethodGet {
			api.call(route.method, route.path, map[string]any{}, http.StatusForbidden, "Sec-Fetch-Site", "cross-site")
			api.call(route.method, route.path, map[string]any{}, http.StatusForbidden, "Origin", "https://evil.example")
		}
	}
}

func TestAdminObjectVersions(t *testing.T) {
	api := newProtectionAPI(t)
	first := api.put("vault", "a.txt", "one")
	second := api.put("vault", "a.txt", "two")
	api.put("vault", "b.txt", "three")
	api.call(http.MethodDelete, "/admin/api/objects", map[string]any{"bucket": "vault", "key": "b.txt", "confirm": confirmDelete}, http.StatusOK)

	// The limit counts entries; a key may span pages.
	page := api.versions("bucket=vault&limit=2")
	if len(page.Versions) != 2 || page.Versions[0].VersionID != second.VersionID || !page.Versions[0].IsLatest || page.Versions[1].VersionID != first.VersionID || page.Versions[1].IsLatest || page.NextKeyMarker != "a.txt" {
		t.Fatalf("first page=%+v", page)
	}
	page = api.versions("bucket=vault&limit=2&key_marker=" + url.QueryEscape(page.NextKeyMarker) + "&version_id_marker=" + first.VersionID)
	if len(page.Versions) != 2 || !page.Versions[0].DeleteMarker || !page.Versions[0].IsLatest || page.NextKeyMarker != "" {
		t.Fatalf("second page=%+v", page)
	}
	api.call(http.MethodGet, "/admin/api/object-versions?bucket=ghost", nil, http.StatusNotFound)
	api.call(http.MethodGet, "/admin/api/object-versions", nil, http.StatusBadRequest)

	target := map[string]any{"bucket": "vault", "key": "a.txt", "version_id": second.VersionID}
	api.call(http.MethodDelete, "/admin/api/object-versions", target, http.StatusBadRequest)
	api.call(http.MethodDelete, "/admin/api/object-versions", map[string]any{"bucket": "vault", "key": "a.txt", "confirm": confirmDelete}, http.StatusBadRequest)
	api.requireAudit("object.version_deleted", 0)
	target["confirm"] = confirmDelete
	api.call(http.MethodDelete, "/admin/api/object-versions", target, http.StatusOK)
	api.requireAudit("object.version_deleted", 1)
	// The previous version became current again.
	current, err := api.handler.svc.Store.GetObject(t.Context(), "vault", "a.txt")
	if err != nil || current.ETag != first.ETag {
		t.Fatalf("current=%+v err=%v", current, err)
	}
	api.call(http.MethodDelete, "/admin/api/object-versions", target, http.StatusNotFound)
	api.call(http.MethodDelete, "/admin/api/object-versions", map[string]any{"bucket": "ghost", "key": "a.txt", "version_id": "x", "confirm": confirmDelete}, http.StatusNotFound)
}

const confirmDelete = objectDeleteConfirmationPhrase

func TestAdminObjectLockIsEnforced(t *testing.T) {
	later := time.Now().UTC().Add(48 * time.Hour).Format(time.RFC3339)
	sooner := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	type payload = map[string]any
	with := func(base payload, extra ...any) payload {
		out := payload{}
		for key, value := range base {
			out[key] = value
		}
		for i := 0; i+1 < len(extra); i += 2 {
			out[extra[i].(string)] = extra[i+1]
		}
		return out
	}
	setup := func(t *testing.T) (protectionAPI, payload) {
		api := newProtectionAPI(t)
		object := api.put("vault", "locked.txt", "keep me")
		return api, payload{"bucket": "vault", "key": "locked.txt", "version_id": object.VersionID}
	}
	remove := func(api protectionAPI, target payload, want int, extra ...any) {
		api.t.Helper()
		api.call(http.MethodDelete, "/admin/api/object-versions", with(target, append([]any{"confirm", confirmDelete}, extra...)...), want)
	}

	t.Run("compliance", func(t *testing.T) {
		api, target := setup(t)
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "COMPLIANCE", "retain_until", later), http.StatusOK)
		got := api.call(http.MethodGet, "/admin/api/object-retention?bucket=vault&key=locked.txt&version_id="+url.QueryEscape(target["version_id"].(string)), nil, http.StatusOK)
		if got["mode"] != "COMPLIANCE" || got["retain_until"] != later {
			t.Fatalf("retention=%v", got)
		}
		remove(api, target, http.StatusConflict)
		remove(api, target, http.StatusConflict, "bypass_governance", true)
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "COMPLIANCE", "retain_until", sooner, "bypass_governance", true, "confirm", confirmDelete), http.StatusConflict)
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "GOVERNANCE", "retain_until", later, "bypass_governance", true, "confirm", confirmDelete), http.StatusConflict)
		// A delete without a version must not remove locked content either.
		api.call(http.MethodDelete, "/admin/api/objects", payload{"bucket": "vault", "key": "locked.txt", "confirm": confirmDelete}, http.StatusBadRequest)
		api.requireAudit("object.version_deleted", 0)
		api.requireAudit("object.retention_set", 1)
	})

	t.Run("governance", func(t *testing.T) {
		api, target := setup(t)
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "GOVERNANCE", "retain_until", later), http.StatusOK)
		remove(api, target, http.StatusConflict)
		shorten := with(target, "mode", "GOVERNANCE", "retain_until", sooner)
		api.call(http.MethodPut, "/admin/api/object-retention", shorten, http.StatusConflict)
		api.call(http.MethodPut, "/admin/api/object-retention", with(shorten, "bypass_governance", true), http.StatusBadRequest)
		api.call(http.MethodPut, "/admin/api/object-retention", with(shorten, "confirm", confirmDelete), http.StatusConflict)
		api.call(http.MethodPut, "/admin/api/object-retention", with(shorten, "bypass_governance", true, "confirm", confirmDelete), http.StatusOK)
		api.call(http.MethodDelete, "/admin/api/object-versions", with(target, "bypass_governance", true), http.StatusBadRequest)
		remove(api, target, http.StatusOK, "bypass_governance", true)
		api.requireAudit("object.version_deleted", 1)
		events, err := api.handler.svc.Store.ListAuditEvents(t.Context(), 20)
		if err != nil || !slices.ContainsFunc(events, func(e domain.AuditEvent) bool {
			return e.Action == "object.version_deleted" && strings.Contains(e.Detail, "governance bypass") && strings.Contains(e.Detail, target["version_id"].(string))
		}) {
			t.Fatalf("the bypass is not audited: %+v err=%v", events, err)
		}
	})

	t.Run("legal hold", func(t *testing.T) {
		api, target := setup(t)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", target, http.StatusBadRequest)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", with(target, "held", true), http.StatusOK)
		if got := api.call(http.MethodGet, "/admin/api/object-legal-hold?bucket=vault&key=locked.txt", nil, http.StatusOK); got["held"] != true {
			t.Fatalf("legal hold=%v", got)
		}
		remove(api, target, http.StatusConflict)
		remove(api, target, http.StatusConflict, "bypass_governance", true)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", with(target, "held", false), http.StatusOK)
		remove(api, target, http.StatusOK)
		api.requireAudit("object.legal_hold_set", 2)
	})

	t.Run("errors", func(t *testing.T) {
		api, target := setup(t)
		api.put("images", "plain.txt", "x")
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "FOREVER", "retain_until", later), http.StatusBadRequest)
		api.call(http.MethodPut, "/admin/api/object-retention", with(target, "mode", "GOVERNANCE", "retain_until", "tomorrow"), http.StatusBadRequest)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", payload{"bucket": "images", "key": "plain.txt", "held": true}, http.StatusBadRequest)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", payload{"bucket": "vault", "key": "ghost", "held": true}, http.StatusNotFound)
		api.call(http.MethodPut, "/admin/api/object-legal-hold", payload{"bucket": "ghost", "key": "a", "held": true}, http.StatusNotFound)
		api.call(http.MethodGet, "/admin/api/object-retention?bucket=vault&key=ghost", nil, http.StatusNotFound)
		api.call(http.MethodPost, "/admin/api/object-retention", target, http.StatusMethodNotAllowed)
	})
}

func TestAdminMultipartUploads(t *testing.T) {
	api := newProtectionAPI(t)
	var ids []string
	for _, key := range []string{"a.bin", "b.bin"} {
		upload, err := api.handler.svc.CreateMultipartUpload(t.Context(), "vault", key, "")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, upload.UploadID)
	}
	page := api.call(http.MethodGet, "/admin/api/multipart-uploads?bucket=vault&limit=1", nil, http.StatusOK)
	uploads := page["uploads"].([]any)
	if len(uploads) != 1 || uploads[0].(map[string]any)["upload_id"] != ids[0] || page["next_key_marker"] != "a.bin" || page["next_upload_id_marker"] != ids[0] {
		t.Fatalf("page=%v", page)
	}
	page = api.call(http.MethodGet, "/admin/api/multipart-uploads?bucket=vault&limit=1&key_marker=a.bin&upload_id_marker="+ids[0], nil, http.StatusOK)
	if uploads = page["uploads"].([]any); len(uploads) != 1 || uploads[0].(map[string]any)["key"] != "b.bin" || page["next_key_marker"] != nil {
		t.Fatalf("page=%v", page)
	}
	api.call(http.MethodGet, "/admin/api/multipart-uploads?bucket=ghost", nil, http.StatusNotFound)

	abort := map[string]any{"bucket": "vault", "key": "a.bin", "upload_id": ids[0]}
	api.call(http.MethodDelete, "/admin/api/multipart-uploads", abort, http.StatusBadRequest)
	abort["confirm"] = confirmDelete
	api.call(http.MethodDelete, "/admin/api/multipart-uploads", map[string]any{"bucket": "vault", "key": "other", "upload_id": ids[0], "confirm": confirmDelete}, http.StatusNotFound)
	api.requireAudit("multipart.aborted", 0)
	api.call(http.MethodDelete, "/admin/api/multipart-uploads", abort, http.StatusOK)
	api.requireAudit("multipart.aborted", 1)
	api.call(http.MethodDelete, "/admin/api/multipart-uploads", abort, http.StatusNotFound)
}

func TestAdminBucketLifecycle(t *testing.T) {
	api := newProtectionAPI(t)
	path := "/admin/api/buckets/vault/lifecycle"
	if got := api.call(http.MethodGet, path, nil, http.StatusOK); len(got["rules"].([]any)) != 0 {
		t.Fatalf("rules=%v", got)
	}
	api.call(http.MethodPut, path, map[string]any{}, http.StatusBadRequest)
	api.call(http.MethodPut, path, map[string]any{"rules": []any{map[string]any{"id": "x", "expire_after_days": 200000}}}, http.StatusBadRequest)
	api.call(http.MethodPut, path, map[string]any{"rules": []any{map[string]any{"id": "x", "expire_days": 2}}}, http.StatusBadRequest)
	api.requireAudit("bucket.lifecycle_set", 0)
	api.call(http.MethodPut, path, map[string]any{"rules": []any{map[string]any{"id": "x", "prefix": "tmp/", "expire_after_days": 2, "enabled": true}}}, http.StatusOK)
	api.requireAudit("bucket.lifecycle_set", 1)
	if got := api.call(http.MethodGet, path, nil, http.StatusOK); len(got["rules"].([]any)) != 1 {
		t.Fatalf("rules=%v", got)
	}
	bucket, err := api.handler.svc.Store.GetBucket(t.Context(), "vault")
	if err != nil || !bucket.ObjectLockEnabled || !bucket.VersioningEnabled {
		t.Fatalf("bucket=%+v err=%v", bucket, err)
	}
	api.call(http.MethodGet, "/admin/api/buckets/ghost/lifecycle", nil, http.StatusNotFound)
	api.call(http.MethodPut, "/admin/api/buckets/ghost/lifecycle", map[string]any{"rules": []any{}}, http.StatusNotFound)
	api.call(http.MethodDelete, path, nil, http.StatusMethodNotAllowed)
}

func TestAdminTrashFiltersByBucketAndAuditEventsAreListed(t *testing.T) {
	api := newProtectionAPI(t)
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "bin", TrashEnabled: true, TrashRetentionDays: 2}); err != nil {
		t.Fatal(err)
	}
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "other", TrashEnabled: true, TrashRetentionDays: 2}); err != nil {
		t.Fatal(err)
	}
	for _, target := range [][2]string{{"bin", "keep/a"}, {"bin", "b"}, {"other", "c"}} {
		api.put(target[0], target[1], "x")
		api.call(http.MethodDelete, "/admin/api/objects", map[string]any{"bucket": target[0], "key": target[1], "confirm": confirmDelete}, http.StatusOK)
	}
	list := func(query string) []domain.TrashRecord {
		request := httptest.NewRequest(http.MethodGet, "/admin/api/trash"+query, nil)
		request.SetBasicAuth("admin", "change-me")
		response := httptest.NewRecorder()
		api.handler.ServeHTTP(response, request)
		var records []domain.TrashRecord
		if err := json.Unmarshal(response.Body.Bytes(), &records); err != nil {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
		return records
	}
	if got := list(""); len(got) != 3 {
		t.Fatalf("all=%+v", got)
	}
	if got := list("?bucket=bin"); len(got) != 2 {
		t.Fatalf("bin=%+v", got)
	}
	if got := list("?bucket=bin&prefix=keep/"); len(got) != 1 || got[0].Object.Key != "keep/a" {
		t.Fatalf("prefix=%+v", got)
	}
	if got := list("?bucket=bin&limit=1"); len(got) != 1 {
		t.Fatalf("limit=%+v", got)
	}

	request := httptest.NewRequest(http.MethodGet, "/admin/api/audit-events?limit=2", nil)
	request.SetBasicAuth("admin", "change-me")
	response := httptest.NewRecorder()
	api.handler.ServeHTTP(response, request)
	var events []domain.AuditEvent
	if err := json.Unmarshal(response.Body.Bytes(), &events); err != nil || len(events) != 2 || events[0].Action != "object.deleted" {
		t.Fatalf("status=%d events=%+v err=%v", response.Code, events, err)
	}
}

func TestOpenAPIDocumentsTheNewRoutes(t *testing.T) {
	api := newProtectionAPI(t)
	paths := api.call(http.MethodGet, "/admin/openapi.json", nil, http.StatusOK)["paths"].(map[string]any)
	for path, methods := range map[string][]string{
		"/admin/api/object-versions":                 {"get", "delete"},
		"/admin/api/multipart-uploads":               {"get", "delete"},
		"/admin/api/object-retention":                {"get", "put"},
		"/admin/api/object-legal-hold":               {"get", "put"},
		"/admin/api/buckets/{name}/lifecycle":        {"get", "put"},
		"/admin/api/audit-events":                    {"get"},
		"/admin/api/providers/{id}":                  {"delete"},
		"/admin/api/providers/{id}/buckets":          {"get"},
		"/admin/api/providers/{id}/cleanups/abandon": {"post"},
		"/admin/api/access-credentials/{id}":         {"put", "delete"},
		"/admin/api/access-credentials/{id}/rotate":  {"post"},
		"/admin/api/trash/{id}":                      {"delete"},
		"/admin/api/trash/{id}/restore":              {"post"},
		"/admin/api/lifecycle/run":                   {"post"},
		"/admin/api/hooks/{id}":                      {"delete"},
		"/admin/api/hook-deliveries":                 {"get"},
		"/admin/api/usage":                           {"get"},
		"/admin/api/objects/presign":                 {"get"},
		"/admin/api/wasm-plugins/{id}":               {"delete"},
	} {
		item, ok := paths[path].(map[string]any)
		if !ok {
			t.Errorf("openapi misses %s", path)
			continue
		}
		for _, method := range methods {
			if _, ok := item[method]; !ok {
				t.Errorf("openapi misses %s %s", method, path)
			}
		}
	}
}
