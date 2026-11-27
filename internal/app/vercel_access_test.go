package app

import (
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// Applying a configuration that does not mention access must not switch an
// account between public and private.
func TestVercelAccessSurvivesConfigurationThatOmitsIt(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	entry := config.ProviderConfig{ID: "vercel", Name: "vercel", Kind: string(domain.ProviderKindVercelBlob), Bucket: "vercel", Enabled: new(false)}
	apply := func(settings map[string]string) {
		t.Helper()
		entry.Settings = settings
		if err := svc.Bootstrap(t.Context(), config.Config{Providers: []config.ProviderConfig{entry}}); err != nil {
			t.Fatal(err)
		}
	}
	access := func() string {
		t.Helper()
		stored, err := svc.Store.GetProvider(t.Context(), "vercel")
		if err != nil {
			t.Fatal(err)
		}
		return stored.Settings["access"]
	}
	apply(nil)
	if got := access(); got != "" {
		t.Fatalf("a new account got access %q, want the private default", got)
	}
	apply(map[string]string{"access": "public"})
	apply(map[string]string{"store_id": "abc"})
	if got := access(); got != "public" {
		t.Fatalf("bootstrap changed access to %q", got)
	}
	admin := domain.ProviderAccount{ID: "vercel", Name: "vercel", Kind: domain.ProviderKindVercelBlob, Bucket: "vercel", Settings: map[string]string{}}
	if err := svc.UpsertProviderFromAdmin(t.Context(), admin, ""); err != nil {
		t.Fatal(err)
	}
	if got := access(); got != "public" {
		t.Fatalf("an admin update changed access to %q", got)
	}
	apply(map[string]string{"access": "private"})
	if got := access(); got != "private" {
		t.Fatalf("an explicit value was ignored: %q", got)
	}
}
