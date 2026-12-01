package admin

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func postBucketForm(t *testing.T, handler *Handler, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/admin/buckets", strings.NewReader(form.Encode()))
	request.SetBasicAuth("admin", "change-me")
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// The form has no field for most of a bucket record, so saving it over an
// existing bucket must keep what it cannot express.
func TestBucketFormKeepsTheLifecycleRulesItDoesNotShow(t *testing.T) {
	api := newProtectionAPI(t)
	rules := []domain.LifecycleRule{{ID: "tmp", Prefix: "tmp/", ExpireAfterDays: 7, Enabled: true}, {ID: "trash", PurgeTrashAfterDays: 3, Enabled: true}}
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "formed", LifecycleRules: rules}); err != nil {
		t.Fatal(err)
	}
	stored := func() domain.Bucket {
		t.Helper()
		bucket, err := api.handler.svc.Store.GetBucket(t.Context(), "formed")
		if err != nil {
			t.Fatal(err)
		}
		return bucket
	}

	if response := postBucketForm(t, api.handler, url.Values{"name": {"formed"}, "versioning_enabled": {"on"}}); response.Code != http.StatusSeeOther {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if got := stored(); !got.VersioningEnabled || !slices.Equal(got.LifecycleRules, rules) {
		t.Fatalf("after the form: versioning=%v rules=%+v, want the stored rules kept", got.VersioningEnabled, got.LifecycleRules)
	}

	// The rule of the form is added, or replaces the one it added before. Both
	// expire objects, which the user confirms.
	for _, days := range []string{"30", "60"} {
		if response := postBucketForm(t, api.handler, url.Values{"name": {"formed"}, "lifecycle_expire_days": {days}, "versioning_enabled": {"on"}, "confirm_losses": {"on"}}); response.Code != http.StatusSeeOther {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
	}
	want := append(slices.Clone(rules), domain.LifecycleRule{ID: "default-expiration", ExpireAfterDays: 60, Enabled: true})
	if got := stored().LifecycleRules; !slices.Equal(got, want) {
		t.Fatalf("rules=%+v, want %+v", got, want)
	}

	if response := postBucketForm(t, api.handler, url.Values{"name": {"brand-new"}, "lifecycle_expire_days": {"5"}, "confirm_losses": {"on"}}); response.Code != http.StatusSeeOther {
		t.Fatalf("create: status=%d body=%s", response.Code, response.Body.String())
	}
	if created, err := api.handler.svc.Store.GetBucket(t.Context(), "brand-new"); err != nil || len(created.LifecycleRules) != 1 {
		t.Fatalf("created=%+v err=%v", created, err)
	}
}
