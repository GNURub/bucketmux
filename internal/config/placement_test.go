package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

const placementProviders = `
providers:
  - {id: r2-a, kind: s3-compatible, endpoint: "https://one.example.test", bucket: media}
  - {id: s3-a, kind: s3-compatible, endpoint: "https://two.example.test", bucket: media}
  - {id: r2-b, kind: s3-compatible, endpoint: "https://three.example.test", bucket: media}
  - {id: s3-b, kind: s3-compatible, endpoint: "https://four.example.test", bucket: media}
  - {id: stage, kind: local, bucket: media, settings: {role: staging}}
  - {id: twin, kind: s3-compatible, endpoint: "https://one.example.test/", region: eu, bucket: media}
`

func loadPlacement(t *testing.T, bucket string) (Config, error) {
	t.Helper()
	setRequiredEnv(t)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("server: {addr: \"127.0.0.1:8080\"}\n"+placementProviders+"buckets:\n  - name: media\n"+bucket), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestLoadPlacement(t *testing.T) {
	cfg, err := loadPlacement(t, `    placement:
      shards: [{provider: r2-a, weight: 3}, {provider: s3-a}]
      replicas:
        - to: [r2-b, s3-b]
`)
	if err != nil {
		t.Fatal(err)
	}
	want := &domain.BucketPlacement{Shards: []domain.PlacementShard{{Provider: "r2-a", Weight: 3}, {Provider: "s3-a", Weight: 1}}, Replicas: []domain.PlacementReplicaRule{{To: []string{"r2-b", "s3-b"}}}}
	if got := cfg.Buckets[0].Placement.Domain(); !got.Equal(want) || got.Strategy != domain.PlacementStrategyRendezvous {
		t.Fatalf("placement = %+v", got)
	}
	if cfg, err = loadPlacement(t, ""); err != nil || cfg.Buckets[0].Placement.Domain() != nil {
		t.Fatalf("without a placement: %+v, %v", cfg.Buckets[0].Placement, err)
	}
	// An explicit empty list of legacy targets, as the examples have, sets none.
	if _, err = loadPlacement(t, "    replication_provider_ids: []\n    placement: {shards: [{provider: r2-a}]}\n"); err != nil {
		t.Fatal(err)
	}
	// Providers added through the admin API are only known at startup.
	if _, err = loadPlacement(t, "    placement: {shards: [{provider: added-later}]}\n"); err != nil {
		t.Fatal(err)
	}
}

func TestLoadRefusesAnInvalidPlacement(t *testing.T) {
	for name, tt := range map[string]struct{ yaml, want string }{
		"no shards":     {"    placement: {}\n", "at least one shard"},
		"weight zero":   {"    placement: {shards: [{provider: r2-a, weight: 0}]}\n", "weight"},
		"mistyped key":  {"    placement: {shards: [{provider: r2-a}], replica: [{to: [r2-b]}]}\n", "replica"},
		"not a mapping": {"    placement: [r2-a]\n", "placement"},
		"staging":       {"    placement: {shards: [{provider: stage}]}\n", "staging"},
		"same storage":  {"    placement: {shards: [{provider: r2-a}], replicas: [{to: [twin]}]}\n", "same storage"},
		"both settings": {"    replication_provider_ids: [r2-b]\n    placement: {shards: [{provider: r2-a}], replicas: [{to: [r2-b]}]}\n", "replication_provider_ids"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := loadPlacement(t, tt.yaml)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}
