package admin

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// minimalWASM is the smallest module with the required _start export.
var minimalWASM = base64.StdEncoding.EncodeToString([]byte{
	0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
	0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
	0x03, 0x02, 0x01, 0x00,
	0x07, 0x0a, 0x01, 0x06, '_', 's', 't', 'a', 'r', 't', 0x00, 0x00,
	0x0a, 0x04, 0x01, 0x02, 0x00, 0x0b,
})

type payload = map[string]any

func (api protectionAPI) events() []domain.AuditEvent {
	api.t.Helper()
	events, err := api.handler.svc.Store.ListAuditEvents(api.t.Context(), 200)
	if err != nil {
		api.t.Fatal(err)
	}
	return events
}

func (api protectionAPI) addHook(id string) {
	api.t.Helper()
	api.call(http.MethodPost, "/admin/api/hooks", payload{"id": id, "url": "https://hooks.invalid/" + id, "enabled": false}, http.StatusCreated)
}

func TestNewReviewRoutesKeepAuthAndSameOrigin(t *testing.T) {
	api := newProtectionAPI(t)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/admin/api/buckets/vault/notifications"},
		{http.MethodPut, "/admin/api/buckets/vault/notifications"},
		{http.MethodDelete, "/admin/api/buckets/vault/notifications"},
		{http.MethodGet, "/admin/api/object-tags?bucket=vault&key=a"},
		{http.MethodPut, "/admin/api/object-tags"},
		{http.MethodDelete, "/admin/api/object-tags"},
		{http.MethodPost, "/admin/api/declarative/plan"},
	} {
		request := httptest.NewRequest(route.method, route.path, strings.NewReader("{}"))
		response := httptest.NewRecorder()
		api.handler.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s: status=%d", route.method, route.path, response.Code)
		}
		if route.method != http.MethodGet {
			api.call(route.method, route.path, payload{}, http.StatusForbidden, "Origin", "https://evil.example")
		}
	}
	paths := api.call(http.MethodGet, "/admin/openapi.json", nil, http.StatusOK)["paths"].(map[string]any)
	for _, path := range []string{"/admin/api/buckets/{name}/notifications", "/admin/api/object-tags", "/admin/api/declarative/plan"} {
		if _, ok := paths[path]; !ok {
			t.Errorf("openapi misses %s", path)
		}
	}
}

func TestAdminBucketNotifications(t *testing.T) {
	api := newProtectionAPI(t)
	api.addHook("h1")
	path := "/admin/api/buckets/vault/notifications"
	if got := api.call(http.MethodGet, path, nil, http.StatusOK)["notifications"].([]any); len(got) != 0 {
		t.Fatalf("notifications=%v", got)
	}
	config := payload{"id": "n1", "hook_id": "h1", "events": []string{"object.created", "object.deleted"}, "prefix": "in/", "suffix": ".jpg"}
	for name, body := range map[string]payload{
		"missing list":    {},
		"missing id":      {"notifications": []any{payload{"hook_id": "h1", "events": []string{"object.created"}}}},
		"unknown hook":    {"notifications": []any{payload{"id": "n", "hook_id": "ghost", "events": []string{"object.created"}}}},
		"unknown event":   {"notifications": []any{payload{"id": "n", "hook_id": "h1", "events": []string{"object.renamed"}}}},
		"no events":       {"notifications": []any{payload{"id": "n", "hook_id": "h1"}}},
		"duplicate id":    {"notifications": []any{config, config}},
		"unknown setting": {"notifications": []any{payload{"id": "n", "hook": "h1"}}},
	} {
		t.Run(name, func(t *testing.T) {
			api := protectionAPI{t: t, handler: api.handler}
			api.call(http.MethodPut, path, body, http.StatusBadRequest)
		})
	}
	api.requireAudit("bucket.notifications_set", 0)
	api.call(http.MethodPut, path, payload{"notifications": []any{config}}, http.StatusOK)
	got := api.call(http.MethodGet, path, nil, http.StatusOK)["notifications"].([]any)
	if len(got) != 1 || got[0].(map[string]any)["hook_id"] != "h1" || got[0].(map[string]any)["prefix"] != "in/" || len(got[0].(map[string]any)["events"].([]any)) != 2 {
		t.Fatalf("notifications=%v", got)
	}
	stored, err := api.handler.svc.Store.ListBucketNotifications(t.Context(), "vault")
	if err != nil || len(stored) != 2 {
		t.Fatalf("stored=%+v err=%v", stored, err)
	}
	api.call(http.MethodDelete, path, nil, http.StatusOK)
	if got := api.call(http.MethodGet, path, nil, http.StatusOK)["notifications"].([]any); len(got) != 0 {
		t.Fatalf("notifications=%v", got)
	}
	api.requireAudit("bucket.notifications_set", 2)
	api.call(http.MethodGet, "/admin/api/buckets/ghost/notifications", nil, http.StatusNotFound)
	api.call(http.MethodPut, "/admin/api/buckets/ghost/notifications", payload{"notifications": []any{config}}, http.StatusNotFound)
	api.call(http.MethodDelete, "/admin/api/buckets/ghost/notifications", nil, http.StatusNotFound)
}

// One Id may send each event to its own hook with its own filters. Reading the
// notifications and writing them back must keep every one of them.
func TestAdminBucketNotificationsRoundTripIsLossless(t *testing.T) {
	api := newProtectionAPI(t)
	api.addHook("h1")
	api.addHook("h2")
	for name, second := range map[string]domain.BucketNotification{
		"hook":   {ID: "n", HookID: "h2", Event: domain.HookEventObjectDeleted, Prefix: "in/", Suffix: ".jpg"},
		"prefix": {ID: "n", HookID: "h1", Event: domain.HookEventObjectDeleted, Prefix: "out/", Suffix: ".jpg"},
		"suffix": {ID: "n", HookID: "h1", Event: domain.HookEventObjectDeleted, Prefix: "in/", Suffix: ".png"},
	} {
		t.Run(name, func(t *testing.T) {
			api := protectionAPI{t: t, handler: api.handler}
			svc := api.handler.svc
			first := domain.BucketNotification{ID: "n", HookID: "h1", Event: domain.HookEventObjectCreated, Prefix: "in/", Suffix: ".jpg"}
			if err := svc.SetBucketNotifications(t.Context(), "vault", []domain.BucketNotification{first, second}); err != nil {
				t.Fatal(err)
			}
			before, err := svc.Store.ListBucketNotifications(t.Context(), "vault")
			if err != nil {
				t.Fatal(err)
			}
			path := "/admin/api/buckets/vault/notifications"
			got := api.call(http.MethodGet, path, nil, http.StatusOK)["notifications"]
			if len(got.([]any)) != 2 {
				t.Fatalf("notifications=%v, want one entry per distinct settings", got)
			}
			api.call(http.MethodPut, path, payload{"notifications": got}, http.StatusOK)
			after, err := svc.Store.ListBucketNotifications(t.Context(), "vault")
			if err != nil || !slices.Equal(before, after) {
				t.Fatalf("before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func TestAdminObjectTags(t *testing.T) {
	api := newProtectionAPI(t)
	object := api.put("vault", "a.txt", "one")
	target := payload{"bucket": "vault", "key": "a.txt"}
	set := func(tags any, want int) {
		t.Helper()
		api.call(http.MethodPut, "/admin/api/object-tags", payload{"bucket": "vault", "key": "a.txt", "tags": tags}, want)
	}
	get := func() map[string]any {
		t.Helper()
		return api.call(http.MethodGet, "/admin/api/object-tags?bucket=vault&key=a.txt", nil, http.StatusOK)["tags"].(map[string]any)
	}
	set(map[string]string{"env": "secret-tag-value"}, http.StatusOK)
	if got := get(); got["env"] != "secret-tag-value" {
		t.Fatalf("tags=%v", got)
	}
	tooMany := map[string]string{}
	for _, key := range strings.Split("a b c d e f g h i j k", " ") {
		tooMany[key] = "v"
	}
	set(tooMany, http.StatusBadRequest)
	set(map[string]string{strings.Repeat("k", 129): "v"}, http.StatusBadRequest)
	set(map[string]string{"k": strings.Repeat("v", 257)}, http.StatusBadRequest)
	set(map[string]string{"": "v"}, http.StatusBadRequest)
	api.call(http.MethodPut, "/admin/api/object-tags", target, http.StatusBadRequest)
	if got := api.call(http.MethodGet, "/admin/api/object-tags?bucket=vault&key=a.txt&version_id="+object.VersionID, nil, http.StatusOK)["tags"].(map[string]any); got["env"] != "secret-tag-value" {
		t.Fatalf("version tags=%v", got)
	}
	api.call(http.MethodDelete, "/admin/api/object-tags", target, http.StatusOK)
	if got := get(); len(got) != 0 {
		t.Fatalf("tags=%v", got)
	}
	api.requireAudit("object.tags_set", 2)
	for _, event := range api.events() {
		if strings.Contains(event.Detail, "secret-tag-value") {
			t.Errorf("tag values must not reach the audit log: %+v", event)
		}
	}
	api.call(http.MethodGet, "/admin/api/object-tags?bucket=vault&key=ghost", nil, http.StatusNotFound)
	api.call(http.MethodDelete, "/admin/api/object-tags", payload{"bucket": "vault", "key": "ghost"}, http.StatusNotFound)
}

func TestAdminUploadStoresMetadataAndTags(t *testing.T) {
	api := newProtectionAPI(t)
	upload := func(want int, fields ...[2]string) {
		t.Helper()
		var body strings.Builder
		writer := newUploadForm(t, &body, append([][2]string{{"bucket", "images"}, {"key", "m.txt"}}, fields...), "hello")
		request := httptest.NewRequest(http.MethodPost, "/admin/upload", strings.NewReader(body.String()))
		request.Header.Set("Content-Type", writer)
		request.Header.Set("Accept", "application/json")
		request.SetBasicAuth("admin", "change-me")
		response := httptest.NewRecorder()
		api.handler.ServeHTTP(response, request)
		if response.Code != want {
			t.Fatalf("upload %v: status=%d %s", fields, response.Code, response.Body.String())
		}
	}
	upload(http.StatusBadRequest, [2]string{"tag", "no-separator"})
	upload(http.StatusBadRequest, [2]string{"tag", "a=1"}, [2]string{"tag", "a=2"})
	upload(http.StatusBadRequest, [2]string{"tag", "=1"})
	upload(http.StatusBadRequest, [2]string{"metadata", "bad name=1"})
	upload(http.StatusBadRequest, [2]string{"metadata", "name=line\nbreak"})
	upload(http.StatusOK, [2]string{"metadata", "Owner=ops"}, [2]string{"metadata", "note=a=b"}, [2]string{"tag", "env=prod"})
	object, err := api.handler.svc.GetProtectedObject(t.Context(), "images", "m.txt", "")
	if err != nil || object.Metadata["owner"] != "ops" || object.Metadata["note"] != "a=b" || object.Tags["env"] != "prod" {
		t.Fatalf("object=%+v err=%v", object, err)
	}
}

func TestAdminVersionsPaginateWithinAKey(t *testing.T) {
	api := newProtectionAPI(t)
	var want []string
	for _, content := range []string{"1", "2", "3", "4", "5"} {
		want = append(want, api.put("vault", "a.txt", content).VersionID)
	}
	slices.Reverse(want)
	want = append(want, api.put("vault", "b.txt", "6").VersionID)
	var got []string
	query, pages := "bucket=vault&limit=2", 0
	for {
		raw, err := json.Marshal(api.call(http.MethodGet, "/admin/api/object-versions?"+query, nil, http.StatusOK))
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			Versions []struct {
				VersionID string `json:"version_id"`
				IsLatest  bool   `json:"is_latest"`
			} `json:"versions"`
			NextKeyMarker       string `json:"next_key_marker"`
			NextVersionIDMarker string `json:"next_version_id_marker"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Versions) > 2 {
			t.Fatalf("a page holds %d versions, limit is 2", len(page.Versions))
		}
		for _, version := range page.Versions {
			if version.IsLatest != (version.VersionID == want[0] || version.VersionID == want[5]) {
				t.Errorf("is_latest=%v for %s", version.IsLatest, version.VersionID)
			}
			got = append(got, version.VersionID)
		}
		if pages++; page.NextKeyMarker == "" || pages > 10 {
			break
		}
		query = "bucket=vault&limit=2&key_marker=" + page.NextKeyMarker + "&version_id_marker=" + page.NextVersionIDMarker
	}
	if !slices.Equal(got, want) || pages != 3 {
		t.Fatalf("pages=%d got=%v want=%v", pages, got, want)
	}
	api.call(http.MethodGet, "/admin/api/object-versions?bucket=vault&version_id_marker=x", nil, http.StatusBadRequest)
}

func TestAdminListingsRejectInvalidLimits(t *testing.T) {
	api := newProtectionAPI(t)
	for _, path := range []string{
		"/admin/api/trash?", "/admin/api/audit-events?", "/admin/api/hook-deliveries?", "/admin/api/migrations?",
		"/admin/api/objects?bucket=vault&", "/admin/api/object-versions?bucket=vault&", "/admin/api/multipart-uploads?bucket=vault&",
	} {
		for _, limit := range []string{"0", "-1", "many", "100000"} {
			api.call(http.MethodGet, path+"limit="+limit, nil, http.StatusBadRequest)
		}
	}
	api.call(http.MethodGet, "/admin/api/trash?prefix=a/", nil, http.StatusBadRequest)
}

func TestAdminMutationsAreAudited(t *testing.T) {
	const secret = "audit-secret-sentinel"
	api := newProtectionAPI(t)
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "bin", TrashEnabled: true, TrashRetentionDays: 2}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"restore", "purge"} {
		api.put("bin", key, "x")
		api.call(http.MethodDelete, "/admin/api/objects", payload{"bucket": "bin", "key": key, "confirm": confirmDelete}, http.StatusOK)
	}
	entries, err := api.handler.svc.Store.ListTrashObjects(t.Context(), 10)
	if err != nil || len(entries) != 2 {
		t.Fatalf("trash=%v err=%v", entries, err)
	}
	for _, entry := range entries {
		if entry.Object.Key == "restore" {
			api.call(http.MethodPost, "/admin/api/trash/"+entry.ID+"/restore", nil, http.StatusOK)
			continue
		}
		api.callStatus(http.MethodDelete, "/admin/api/trash/"+entry.ID+"?confirm=Purge+permanently", nil, http.StatusNoContent)
	}

	credential := payload{"name": "ci", "role": "read-only", "enabled": true}
	created := api.call(http.MethodPost, "/admin/api/access-credentials", credential, http.StatusCreated)
	id := created["credential"].(map[string]any)["id"].(string)
	credentialSecrets := []string{created["secret_key"].(string)}
	api.call(http.MethodPut, "/admin/api/access-credentials/"+id, credential, http.StatusOK)
	credentialSecrets = append(credentialSecrets, api.call(http.MethodPost, "/admin/api/access-credentials/"+id+"/rotate", nil, http.StatusOK)["secret_key"].(string))
	api.callStatus(http.MethodDelete, "/admin/api/access-credentials/"+id, nil, http.StatusNoContent)

	api.call(http.MethodPost, "/admin/api/lifecycle/run", nil, http.StatusOK)

	hook := payload{"id": "h1", "url": "https://user:" + secret + "@hooks.invalid/a?token=" + secret, "headers": map[string]string{"Authorization": secret}}
	api.call(http.MethodPost, "/admin/api/hooks", hook, http.StatusCreated)
	api.call(http.MethodPost, "/admin/api/hooks", hook, http.StatusCreated)
	api.callStatus(http.MethodDelete, "/admin/api/hooks/h1", nil, http.StatusNoContent)

	plugin := payload{"id": "w1", "name": "W", "module_base64": minimalWASM, "config": map[string]string{"api_key": secret}}
	api.call(http.MethodPost, "/admin/api/wasm-plugins", plugin, http.StatusCreated)
	api.call(http.MethodPost, "/admin/api/wasm-plugins", plugin, http.StatusCreated)
	api.callStatus(http.MethodDelete, "/admin/api/wasm-plugins/w1", nil, http.StatusNoContent)

	// The declarative route changes hooks and plugins too.
	api.call(http.MethodPost, "/admin/api/declarative/apply", payload{"hooks": []any{hook}, "wasm_plugins": []any{plugin}}, http.StatusOK)

	for action, count := range map[string]int{
		"trash.restored": 1, "trash.purged": 1,
		"credential.created": 1, "credential.updated": 1, "credential.rotated": 1, "credential.deleted": 1,
		"lifecycle.run":       1,
		"hook.created":        2,
		"hook.updated":        1,
		"hook.deleted":        1,
		"wasm_plugin.created": 2, "wasm_plugin.updated": 1, "wasm_plugin.deleted": 1,
	} {
		api.requireAudit(action, count)
	}
	for _, event := range api.events() {
		encoded, _ := json.Marshal(event)
		for _, value := range append(credentialSecrets, secret) {
			if strings.Contains(string(encoded), value) {
				t.Errorf("a secret reached the audit log: %s", encoded)
			}
		}
	}
}

func TestAPartiallyCompletedVersionDeleteIsAudited(t *testing.T) {
	api := newProtectionAPI(t)
	api.put("vault", "a.txt", "one")
	second := api.put("vault", "a.txt", "two")
	db, err := sql.Open("turso", api.handler.svc.Config.Server.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	// Restoring the previous version fails after the delete committed.
	if _, err := db.ExecContext(t.Context(), `CREATE TRIGGER refuse BEFORE INSERT ON objects BEGIN SELECT RAISE(ABORT, 'restore refused'); END`); err != nil {
		t.Fatal(err)
	}
	api.call(http.MethodDelete, "/admin/api/object-versions", payload{"bucket": "vault", "key": "a.txt", "version_id": second.VersionID, "confirm": confirmDelete}, http.StatusInternalServerError)
	if _, err := api.handler.svc.Store.GetObjectVersion(t.Context(), "vault", "a.txt", second.VersionID); err == nil {
		t.Fatal("the version was not deleted; the test does not reach the partial state")
	}
	api.requireAudit("object.version_deleted", 1)
	if !slices.ContainsFunc(api.events(), func(event domain.AuditEvent) bool { return strings.Contains(event.Detail, "partially completed") }) {
		t.Fatalf("events=%+v", api.events())
	}
}

func TestAuditRecordsTheOIDCIdentity(t *testing.T) {
	api := newProtectionAPI(t)
	cfg := api.handler.svc.Config.Admin.OIDC
	cfg.Enabled, cfg.AllowAnyUser = true, true
	api.handler.oidc = newOIDCAuth(cfg, api.handler.svc.Secrets)
	api.put("vault", "a.txt", "one")
	for _, tt := range []struct {
		session oidcSession
		want    string
	}{
		{oidcSession{Subject: "sub-1", Email: "ana@example.test"}, "oidc:ana@example.test (sub-1)"},
		{oidcSession{Subject: "sub-2"}, "oidc:sub-2"},
	} {
		tt.session.Expires = time.Now().Add(time.Hour)
		cookies := httptest.NewRecorder()
		if err := api.handler.oidc.setEncryptedCookie(cookies, httptest.NewRequest(http.MethodGet, "/admin", nil), oidcSessionCookie, tt.session, "/admin", time.Hour); err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPut, "/admin/api/object-legal-hold", strings.NewReader(`{"bucket":"vault","key":"a.txt","held":true}`))
		request.AddCookie(cookies.Result().Cookies()[0])
		// An unverified Basic name must not become the actor.
		request.SetBasicAuth("someone-else", "wrong")
		response := httptest.NewRecorder()
		api.handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("status=%d %s", response.Code, response.Body.String())
		}
		if got := api.events()[0].Actor; got != tt.want {
			t.Errorf("actor=%q, want %q", got, tt.want)
		}
	}
}

func newUploadForm(t *testing.T, out *strings.Builder, fields [][2]string, content string) string {
	t.Helper()
	writer := multipart.NewWriter(out)
	for _, field := range fields {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			t.Fatal(err)
		}
	}
	part, err := writer.CreateFormFile("file", "m.txt")
	if err == nil {
		_, err = part.Write([]byte(content))
	}
	if err == nil {
		err = writer.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	return writer.FormDataContentType()
}

// callStatus is call for routes that answer without content.
func (api protectionAPI) callStatus(method, target string, body any, want int) {
	api.t.Helper()
	api.call(method, target, body, want)
}

// A canceled request must not lose the record of what it already changed.
func TestAuditOutlivesACanceledRequest(t *testing.T) {
	api := newProtectionAPI(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := httptest.NewRequest(http.MethodDelete, "/admin/api/object-versions", nil).WithContext(ctx)
	api.handler.auditObject(request, domain.AuditActionObjectVersionDeleted, objectReference{Bucket: "vault", Key: "a", VersionID: "v"}, "version v")
	api.requireAudit("object.version_deleted", 1)
}
