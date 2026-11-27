package app

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// A restart applies the configuration file again. What the file does not
// mention must keep the value set through the admin API.
func TestBootstrapKeepsAStoredProviderSecretThatTheFileOmits(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	account := localProviderConfig("local", 1)
	account.SecretKey = "first"
	bootstrap := func(secret string) string {
		t.Helper()
		account.SecretKey = secret
		if err := svc.Bootstrap(t.Context(), config.Config{Providers: []config.ProviderConfig{account}}); err != nil {
			t.Fatal(err)
		}
		stored, err := svc.Store.GetProvider(t.Context(), "local")
		if err != nil {
			t.Fatal(err)
		}
		decrypted, err := svc.decryptAccount(stored)
		if err != nil {
			t.Fatal(err)
		}
		return decrypted.SecretKey
	}
	for _, step := range []struct{ file, want string }{{"first", "first"}, {"", "first"}, {"second", "second"}} {
		if got := bootstrap(step.file); got != step.want {
			t.Fatalf("file value %q: stored value = %q, want %q", step.file, got, step.want)
		}
	}
}

func TestBootstrapKeepsReplicationTargetsThatTheFileOmits(t *testing.T) {
	tests := []struct {
		name, yaml  string
		want        []string
		wantEnabled bool
	}{
		{name: "absent", yaml: "buckets:\n  - name: images\n", want: []string{"second"}, wantEnabled: true},
		{name: "null", yaml: "buckets:\n  - name: images\n    replication_provider_ids:\n", want: []string{"second"}, wantEnabled: true},
		{name: "explicit empty list", yaml: "buckets:\n  - name: images\n    replication_provider_ids: []\n"},
		{name: "explicit targets", yaml: "buckets:\n  - name: images\n    replication_provider_ids: [third]\n", want: []string{"third"}, wantEnabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, nil)
			if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "images", ReplicationEnabled: true, ReplicationProviderIDs: []string{"second"}}); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tt.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			// Load also validates the whole configuration, which is not under test.
			file, _ := config.Load(path)
			if err := svc.Bootstrap(t.Context(), config.Config{Buckets: file.Buckets}); err != nil {
				t.Fatal(err)
			}
			bucket, err := svc.Store.GetBucket(t.Context(), "images")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(bucket.ReplicationProviderIDs, tt.want) || bucket.ReplicationEnabled != tt.wantEnabled {
				t.Fatalf("targets=%v enabled=%v, want %v %v", bucket.ReplicationProviderIDs, bucket.ReplicationEnabled, tt.want, tt.wantEnabled)
			}
		})
	}
}
