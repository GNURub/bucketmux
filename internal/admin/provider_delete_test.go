package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestProviderWithReferencesOrPendingCleanupsCannotBeDeleted(t *testing.T) {
	for name, prepare := range map[string]func(t *testing.T, handler *Handler){
		"referenced object": func(t *testing.T, handler *Handler) {
			if _, err := handler.svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("x")); err != nil {
				t.Fatal(err)
			}
		},
		"pending cleanup": func(t *testing.T, handler *Handler) {
			providers, err := handler.svc.Store.ListProviders(t.Context(), false)
			if err != nil {
				t.Fatal(err)
			}
			if err := handler.svc.Store.CreateBlobIntent(t.Context(), domain.BlobCleanup{ID: "pending", ProviderAccountID: providers[0].ID, RemoteKey: "bucketmux-blobs/v1/x", NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			handler, cleanup := newTestAdminHandlerWithProvider(t)
			defer cleanup()
			prepare(t, handler)
			providers, err := handler.svc.Store.ListProviders(t.Context(), false)
			if err != nil || len(providers) == 0 {
				t.Fatalf("providers=%v err=%v", providers, err)
			}
			id := providers[0].ID
			for _, request := range []struct{ method, path string }{
				{http.MethodDelete, "/admin/api/providers/" + id},
				{http.MethodPost, "/admin/providers/" + id + "/delete"},
			} {
				req := httptest.NewRequest(request.method, request.path, nil)
				req.SetBasicAuth("admin", "change-me")
				res := httptest.NewRecorder()
				handler.ServeHTTP(res, req)
				if res.Code != http.StatusConflict {
					t.Errorf("%s %s status=%d body=%.300s, want 409", request.method, request.path, res.Code, res.Body.String())
				}
			}
			if _, err := handler.svc.Store.GetProvider(t.Context(), id); err != nil {
				t.Errorf("provider was removed: %v", err)
			}
		})
	}
}

func TestUnusedProviderCanBeDeleted(t *testing.T) {
	handler, cleanup := newTestAdminHandlerWithProvider(t)
	defer cleanup()
	providers, err := handler.svc.Store.ListProviders(t.Context(), false)
	if err != nil || len(providers) == 0 {
		t.Fatalf("providers=%v err=%v", providers, err)
	}
	req := httptest.NewRequest(http.MethodDelete, "/admin/api/providers/"+providers[0].ID, nil)
	req.SetBasicAuth("admin", "change-me")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusNoContent {
		t.Fatalf("status=%d body=%s", res.Code, res.Body.String())
	}
}
