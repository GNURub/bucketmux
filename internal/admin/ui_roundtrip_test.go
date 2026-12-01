package admin

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func postAdminForm(t *testing.T, handler *Handler, target string, form url.Values, accept string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, target, strings.NewReader(form.Encode()))
	request.SetBasicAuth("admin", "change-me")
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// The provider form only owns the settings it has fields for. Saving it must
// keep the others, which only the additional settings field changes.
func TestProviderFormKeepsSettingsItHasNoFieldFor(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	ctx := t.Context()
	account, err := handler.svc.Store.GetProvider(ctx, "local-test")
	if err != nil {
		t.Fatal(err)
	}
	path := account.Settings["path"]
	account.Settings = map[string]string{"path": path, "failure_domain": "rack-1", "delivery_type": "upload", "cost_per_gb_month": "0.02"}
	if err := handler.svc.UpsertProviderFromAdmin(ctx, account, ""); err != nil {
		t.Fatal(err)
	}

	form := url.Values{
		"id": {"local-test"}, "name": {"Local test"}, "kind": {"local"}, "bucket": {"images"},
		"settings_path": {path}, "capacity_bytes": {"1048576"}, "priority": {"1"}, "enabled": {"on"},
		"settings_cost_per_gb_month": {""},
		"settings_extra":             {"request_timeout_seconds = 30\r\ndelivery_type="},
	}
	if response := postAdminForm(t, handler, "/admin/providers", form, ""); response.Code != http.StatusSeeOther {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	saved, err := handler.svc.Store.GetProvider(ctx, "local-test")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"path": path, "failure_domain": "rack-1", "request_timeout_seconds": "30"}
	if !maps.Equal(saved.Settings, want) {
		t.Fatalf("settings=%v, want %v", saved.Settings, want)
	}

	// A setting with its own field is not set through the additional ones.
	form.Set("settings_extra", "path="+filepath.Join(t.TempDir(), "elsewhere"))
	if response := postAdminForm(t, handler, "/admin/providers", form, ""); !strings.Contains(response.Body.String(), "has its own field") {
		t.Fatalf("status=%d, want the setting refused", response.Code)
	}
	if again, _ := handler.svc.Store.GetProvider(ctx, "local-test"); again.Settings["path"] != path {
		t.Fatalf("path=%q, want it kept", again.Settings["path"])
	}
}

// A browser submits a form of a page with the policy no-referrer as "Origin:
// null", and sends Fetch Metadata only over HTTPS or to loopback, so a plain
// HTTP deployment could not tell that form from a foreign one. The admin pages
// therefore replace the policy of the server, which keeps the origin checkable.
func TestAdminPagesLetTheirFormsSendTheirOrigin(t *testing.T) {
	handler, cleanup := newTestAdminHandler(t)
	defer cleanup()
	request := httptest.NewRequest(http.MethodGet, "/admin", nil)
	request.SetBasicAuth("admin", "change-me")
	response := httptest.NewRecorder()
	response.Header().Set("Referrer-Policy", "no-referrer")
	handler.ServeHTTP(response, request)
	if got := response.Header().Get("Referrer-Policy"); got != "same-origin" {
		t.Fatalf("Referrer-Policy=%q, want same-origin", got)
	}

	for i, test := range []struct {
		origin, site string
		want         int
	}{
		{"http://example.com", "", http.StatusSeeOther},
		{"null", "", http.StatusForbidden},
		{"null", "same-origin", http.StatusForbidden},
		{"http://evil.example", "", http.StatusForbidden},
	} {
		form := url.Values{"id": {fmt.Sprintf("hook-%d", i)}, "url": {"https://hooks.example/x"}}
		request := httptest.NewRequest(http.MethodPost, "/admin/hooks", strings.NewReader(form.Encode()))
		request.SetBasicAuth("admin", "change-me")
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.Header.Set("Origin", test.origin)
		if test.site != "" {
			request.Header.Set("Sec-Fetch-Site", test.site)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != test.want {
			t.Errorf("Origin %q, Sec-Fetch-Site %q: status=%d, want %d: %s", test.origin, test.site, response.Code, test.want, response.Body.String())
		}
	}
}

// Saving the bucket form over a bucket must not silently remove protection: the
// user confirms what is lost, and a stale form is refused.
func TestBucketFormConfirmsProtectionLossAndRefusesStaleEdits(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	ctx := t.Context()
	protected := domain.Bucket{Name: "kept", VersioningEnabled: true, TrashEnabled: true, TrashRetentionDays: 45, DefaultRetentionMode: "GOVERNANCE", DefaultRetentionDays: 3, ReplicationProviderIDs: []string{"local-test"}}
	if err := handler.svc.SaveBucket(ctx, protected); err != nil {
		t.Fatal(err)
	}
	stored := func() domain.Bucket {
		t.Helper()
		bucket, err := handler.svc.Store.GetBucket(ctx, "kept")
		if err != nil {
			t.Fatal(err)
		}
		return bucket
	}
	before := stored()
	bare := url.Values{"name": {"kept"}, "trash_retention_days": {"30"}, "default_retention_days": {"0"}, "lifecycle_expire_days": {"0"}}

	response := postAdminForm(t, handler, "/admin/buckets", bare, "")
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "versioning is disabled") {
		t.Fatalf("status=%d, want 409 naming the losses: %s", response.Code, response.Body.String())
	}
	response = postAdminForm(t, handler, "/admin/buckets", bare, "application/json")
	var problem struct {
		Losses []string `json:"losses"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &problem); response.Code != http.StatusConflict || err != nil || len(problem.Losses) < 4 {
		t.Fatalf("status=%d losses=%v err=%v", response.Code, problem.Losses, err)
	}
	if got := stored(); !got.VersioningEnabled || !got.TrashEnabled || got.DefaultRetentionDays != 3 || !slices.Equal(got.ReplicationProviderIDs, []string{"local-test"}) {
		t.Fatalf("unconfirmed form changed the bucket: %+v", got)
	}

	stale := maps.Clone(bare)
	stale.Set("confirm_losses", "on")
	stale.Set("if_updated_at", before.UpdatedAt.Add(-1).Format("2006-01-02T15:04:05.999999999Z07:00"))
	if response := postAdminForm(t, handler, "/admin/buckets", stale, "application/json"); response.Code != http.StatusConflict {
		t.Fatalf("stale form: status=%d body=%s", response.Code, response.Body.String())
	}
	if got := stored(); !got.VersioningEnabled {
		t.Fatalf("stale form changed the bucket: %+v", got)
	}

	confirmed := maps.Clone(stale)
	confirmed.Set("if_updated_at", before.UpdatedAt.Format("2006-01-02T15:04:05.999999999Z07:00"))
	if response := postAdminForm(t, handler, "/admin/buckets", confirmed, ""); response.Code != http.StatusSeeOther {
		t.Fatalf("confirmed form: status=%d body=%s", response.Code, response.Body.String())
	}
	if got := stored(); got.VersioningEnabled || got.TrashEnabled || len(got.ReplicationProviderIDs) != 0 {
		t.Fatalf("confirmed form was not applied: %+v", got)
	}

	// An irreversible COMPLIANCE default needs the same confirmation on create.
	compliance := url.Values{"name": {"locked"}, "object_lock_enabled": {"on"}, "default_retention_mode": {"COMPLIANCE"}, "default_retention_days": {"1"}}
	if response := postAdminForm(t, handler, "/admin/buckets", compliance, ""); response.Code != http.StatusConflict {
		t.Fatalf("compliance create: status=%d", response.Code)
	}
	if _, err := handler.svc.Store.GetBucket(ctx, "locked"); err == nil {
		t.Fatal("unconfirmed compliance bucket was created")
	}
}

// A dry run of a placement change reports what it loses and writes nothing, so
// the UI can ask for confirmation like the CLI does.
func TestPlacementDryRunReportsLossesWithoutWriting(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	ctx := t.Context()
	second := domain.ProviderAccount{ID: "local-two", Name: "Local two", Kind: domain.ProviderKindLocal, Bucket: "images", Enabled: true, Settings: map[string]string{"path": filepath.Join(t.TempDir(), "two")}}
	if err := handler.svc.UpsertProviderFromAdmin(ctx, second, ""); err != nil {
		t.Fatal(err)
	}
	if err := handler.svc.SaveBucket(ctx, domain.Bucket{Name: "images", ReplicationProviderIDs: []string{"local-two"}}); err != nil {
		t.Fatal(err)
	}
	api := protectionAPI{t: t, handler: handler}
	body := map[string]any{"placement": map[string]any{"shards": []map[string]any{{"provider": "local-test"}}}, "dry_run": true}
	response := api.call(http.MethodPut, "/admin/api/buckets/images/placement", body, http.StatusOK)
	losses, _ := response["losses"].([]any)
	if len(losses) == 0 || !strings.Contains(strings.Join(anyStrings(losses), "\n"), "local-two") {
		t.Fatalf("losses=%v, want the dropped replica named", response["losses"])
	}
	if bucket, _ := handler.svc.Store.GetBucket(ctx, "images"); bucket.Placement != nil {
		t.Fatalf("dry run wrote a placement: %+v", bucket.Placement)
	}
}

func anyStrings(values []any) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		text, _ := value.(string)
		out = append(out, text)
	}
	return out
}

// The dashboard offers an edit for every record it lists and shows an unlimited
// capacity as such.
func TestDashboardOffersEditsAndShowsUnlimitedCapacity(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	ctx := t.Context()
	account, err := handler.svc.Store.GetProvider(ctx, "local-test")
	if err != nil {
		t.Fatal(err)
	}
	account.CapacityBytes = 0
	if err := handler.svc.UpsertProviderFromAdmin(ctx, account, ""); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/admin", nil)
	request.SetBasicAuth("admin", "change-me")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	page := response.Body.String()
	for _, want := range []string{`data-edit-provider="local-test"`, `data-edit-bucket="images"`, `data-placement-bucket="images"`, `id="bucket-placement-dialog"`, "/ unlimited"} {
		if !strings.Contains(page, want) {
			t.Errorf("page lacks %s", want)
		}
	}
}
