package provider

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// The listing that the health check already requests names the delivery host of
// each blob, which tells the access of the store.
func TestVercelHealthDetectsAnAccessMismatch(t *testing.T) {
	tests := []struct {
		name, access, listing, status string
	}{
		{name: "private configured, public store", listing: `{"blobs":[{"url":"https://abc.public.blob.vercel-storage.com/a"}]}`, status: domain.ProviderHealthUnhealthy},
		{name: "public configured, private store", access: "public", listing: `{"blobs":[{"url":"https://abc.private.blob.vercel-storage.com/a"}]}`, status: domain.ProviderHealthUnhealthy},
		{name: "public matches", access: "public", listing: `{"blobs":[{"url":"https://abc.public.blob.vercel-storage.com/a"}]}`, status: domain.ProviderHealthHealthy},
		{name: "private matches", listing: `{"blobs":[{"url":"https://abc.private.blob.vercel-storage.com/a"}]}`, status: domain.ProviderHealthHealthy},
		{name: "an empty store tells nothing", listing: `{"blobs":[]}`, status: domain.ProviderHealthHealthy},
		{name: "another host tells nothing", listing: `{"blobs":[{"url":"https://cdn.example.public.example/a"}]}`, status: domain.ProviderHealthHealthy},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tt.listing) }))
			defer server.Close()
			health := NewVercelBlobAdapter().Health(t.Context(), domain.ProviderAccount{ID: "v", Endpoint: server.URL, SecretKey: "vercel_blob_rw_abc_secret", Settings: map[string]string{"access": tt.access}})
			if health.Status != tt.status {
				t.Fatalf("health=%s %q, want %s", health.Status, health.Message, tt.status)
			}
			if tt.status == domain.ProviderHealthUnhealthy && !strings.Contains(health.Message, "settings.access") {
				t.Fatalf("message does not say what to change: %q", health.Message)
			}
		})
	}
}
