package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

const (
	abandonPath    = "/admin/api/providers/local-test/cleanups/abandon"
	abandonConfirm = `{"confirm":"Abandon cleanups permanently"}`
)

func adminRequestFor(handler *Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.SetBasicAuth("admin", "change-me")
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

// pendingCleanup records a cleanup that a dead provider would never finish.
func pendingCleanup(t *testing.T, handler *Handler, id, providerID, remoteKey string, size int64) {
	t.Helper()
	s := handler.svc.Store
	if err := s.CreateBlobIntent(t.Context(), domain.BlobCleanup{ID: id, ProviderAccountID: providerID, Bucket: "images", Key: "logical-" + id, RemoteBucket: "images", RemoteKey: remoteKey, NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := s.AccountBlobIntent(t.Context(), id, size); err != nil {
		t.Fatal(err)
	}
	// Backed off, so that the background worker leaves it alone.
	if err := s.ScheduleBlobCleanup(t.Context(), domain.BlobCleanup{ID: id, ProviderAccountID: providerID, Bucket: "images", Key: "logical-" + id, RemoteBucket: "images", RemoteKey: remoteKey, NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
}

func cleanupIDs(t *testing.T, handler *Handler) []string {
	t.Helper()
	jobs, err := handler.svc.Store.ListBlobCleanups(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, job := range jobs {
		ids = append(ids, job.ID)
	}
	slices.Sort(ids)
	return ids
}

func TestAbandonCleanupsAllowsRemovingADeadProvider(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	s := handler.svc.Store
	// No adapter serves this kind, so even a due cleanup cannot finish.
	dead, err := s.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	dead.Kind = "unreachable"
	if err := s.UpsertProvider(t.Context(), dead); err != nil {
		t.Fatal(err)
	}
	other := domain.ProviderAccount{ID: "other", Name: "other", Kind: "unreachable", Bucket: "remote"}
	if err := s.UpsertProvider(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	pendingCleanup(t, handler, "first", "local-test", "bucketmux-blobs/v1/x/a", 5)
	pendingCleanup(t, handler, "again", "local-test", "bucketmux-blobs/v1/x/a", 0)
	pendingCleanup(t, handler, "second", "local-test", "bucketmux-blobs/v1/x/b", 7)
	pendingCleanup(t, handler, "elsewhere", "other", "bucketmux-blobs/v1/x/c", 3)
	// An intent whose process stopped renewing it.
	if err := s.CreateBlobIntent(t.Context(), domain.BlobCleanup{ID: "expired", ProviderAccountID: "local-test", Bucket: "images", Key: "k", RemoteBucket: "images", RemoteKey: "bucketmux-blobs/v1/x/d", NextAttemptAt: time.Now().Add(-time.Minute)}); err != nil {
		t.Fatal(err)
	}

	res := adminRequestFor(handler, http.MethodPost, abandonPath, abandonConfirm)
	if res.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", res.Code, res.Body.String())
	}
	var report struct {
		Abandoned     int   `json:"abandoned_cleanups"`
		ReleasedBytes int64 `json:"released_bytes"`
		Orphaned      []struct {
			RemoteBucket string `json:"remote_bucket"`
			RemoteKey    string `json:"remote_key"`
		} `json:"orphaned_blobs"`
		Kept []any `json:"do_not_delete_blobs"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, blob := range report.Orphaned {
		keys = append(keys, blob.RemoteKey)
	}
	slices.Sort(keys)
	if report.Abandoned != 4 || report.ReleasedBytes != 12 || len(report.Kept) != 0 || !slices.Equal(keys, []string{"bucketmux-blobs/v1/x/a", "bucketmux-blobs/v1/x/b", "bucketmux-blobs/v1/x/d"}) {
		t.Errorf("report=%s", res.Body.String())
	}
	if ids := cleanupIDs(t, handler); !slices.Equal(ids, []string{"elsewhere"}) {
		t.Errorf("remaining cleanups = %v", ids)
	}
	if account, err := s.GetProvider(t.Context(), "local-test"); err != nil || account.UsedBytes != 0 {
		t.Errorf("used bytes = %d, %v", account.UsedBytes, err)
	}
	events, err := s.ListAuditEvents(t.Context(), 50)
	if err != nil {
		t.Fatal(err)
	}
	var audited strings.Builder
	for _, event := range events {
		if event.Action == "provider.cleanups_abandoned" && event.TargetID == "local-test" && event.Actor == "admin" {
			audited.WriteString(event.Detail + "\n")
		}
	}
	for _, key := range keys {
		if !strings.Contains(audited.String(), key) {
			t.Errorf("audit does not name %s: %s", key, audited.String())
		}
	}
	if res := adminRequestFor(handler, http.MethodDelete, "/admin/api/providers/local-test", ""); res.Code != http.StatusNoContent {
		t.Errorf("delete status=%d body=%s", res.Code, res.Body.String())
	}
}

func TestAbandonCleanupsKeepsBlobsAnotherAccountReferencesOffTheOrphanList(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	s := handler.svc.Store
	account, err := s.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	account.ID, account.Name, account.UsedBytes = "alias", "alias", 0
	if err := s.UpsertProvider(t.Context(), account); err != nil {
		t.Fatal(err)
	}
	const shared = "bucketmux-blobs/v1/x/shared"
	object := domain.ObjectRecord{Bucket: "images", Key: "alive", ProviderAccountID: "alias", RemoteBucket: "images", RemoteKey: shared, Generation: "g"}
	if _, err := s.ApplyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "alive", Next: &object}); err != nil {
		t.Fatal(err)
	}
	pendingCleanup(t, handler, "shared", "local-test", shared, 1)
	res := adminRequestFor(handler, http.MethodPost, abandonPath, abandonConfirm)
	if res.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", res.Code, res.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(res.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if string(raw["orphaned_blobs"]) != "[]" || !strings.Contains(string(raw["do_not_delete_blobs"]), shared) {
		t.Errorf("report=%s", res.Body.String())
	}
}

func TestAbandonCleanupsRefuses(t *testing.T) {
	for name, tt := range map[string]struct {
		prepare func(t *testing.T, handler *Handler)
		body    string
		status  int
	}{
		"without confirmation": {body: `{}`, status: http.StatusBadRequest},
		"wrong confirmation":   {body: `{"confirm":"Delete permanently"}`, status: http.StatusBadRequest},
		"referenced object": {body: abandonConfirm, status: http.StatusConflict, prepare: func(t *testing.T, handler *Handler) {
			if _, err := handler.svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("x")); err != nil {
				t.Fatal(err)
			}
		}},
		"live write intent": {body: abandonConfirm, status: http.StatusConflict, prepare: func(t *testing.T, handler *Handler) {
			if err := handler.svc.Store.CreateBlobIntent(t.Context(), domain.BlobCleanup{ID: "uploading", ProviderAccountID: "local-test", RemoteKey: "bucketmux-blobs/v1/x/u", NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}},
		"reserved upload": {body: abandonConfirm, status: http.StatusConflict, prepare: func(t *testing.T, handler *Handler) {
			ok, err := handler.svc.Store.ReserveProviderCapacity(t.Context(), domain.ProviderReservation{ID: "res", ProviderAccountID: "local-test", Bytes: 1}, 0, 0, "2026-11")
			if err != nil || !ok {
				t.Fatalf("reserve = %v, %v", ok, err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			handler, cleanup := newTestAdminHandlerWithProvider(t)
			defer cleanup()
			pendingCleanup(t, handler, "stuck", "local-test", "bucketmux-blobs/v1/x/s", 2)
			if tt.prepare != nil {
				tt.prepare(t, handler)
			}
			before := cleanupIDs(t, handler)
			res := adminRequestFor(handler, http.MethodPost, abandonPath, tt.body)
			if res.Code != tt.status {
				t.Errorf("status=%d body=%s, want %d", res.Code, res.Body.String(), tt.status)
			}
			if after := cleanupIDs(t, handler); !slices.Equal(before, after) {
				t.Errorf("cleanups changed from %v to %v", before, after)
			}
		})
	}
	t.Run("unknown provider", func(t *testing.T) {
		handler, cleanup := newTestAdminHandlerWithProvider(t)
		defer cleanup()
		res := adminRequestFor(handler, http.MethodPost, "/admin/api/providers/ghost/cleanups/abandon", abandonConfirm)
		if res.Code != http.StatusNotFound {
			t.Errorf("status=%d body=%s", res.Code, res.Body.String())
		}
	})
}
