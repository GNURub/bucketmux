package app

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

func placementProviders() []config.ProviderConfig {
	return []config.ProviderConfig{localProviderConfig("a", 1), localProviderConfig("b", 2), localProviderConfig("c", 3), localProviderConfig("d", 4)}
}

func pairedPlacement() *domain.BucketPlacement {
	return &domain.BucketPlacement{
		Strategy: domain.PlacementStrategyRendezvous,
		Shards:   []domain.PlacementShard{{Provider: "a", Weight: 1}, {Provider: "b", Weight: 1}},
		Replicas: []domain.PlacementReplicaRule{{From: []string{"a"}, To: []string{"c"}}, {From: []string{"b"}, To: []string{"d"}}},
	}
}

func requirePlacement(t *testing.T, svc *Service, name string, want *domain.BucketPlacement, targets ...string) {
	t.Helper()
	bucket := storedBucket(t, svc, name)
	if !bucket.Placement.Equal(want) || !slices.Equal(bucket.ReplicationProviderIDs, targets) {
		t.Fatalf("stored placement=%+v targets=%v, want %+v and %v", bucket.Placement, bucket.ReplicationProviderIDs, want, targets)
	}
}

func TestSaveBucketValidatesAndMirrorsAPlacement(t *testing.T) {
	providers := append(placementProviders(), config.ProviderConfig{ID: "twin", Name: "twin", Kind: "local", Bucket: "storage", Settings: map[string]string{"path": "providers/a"}})
	staged := localProviderConfig("staged", 9)
	staged.Settings["role"] = "staging"
	svc, dataDir := newBlobTestService(t, append(providers, staged), config.BucketConfig{Name: "images"})
	ctx := t.Context()

	one := func(shard string, to ...string) *domain.BucketPlacement {
		p := &domain.BucketPlacement{Shards: []domain.PlacementShard{{Provider: shard, Weight: 1}}}
		if len(to) > 0 {
			p.Replicas = []domain.PlacementReplicaRule{{To: to}}
		}
		return p
	}
	for want, bucket := range map[string]domain.Bucket{
		"does not exist":             {Name: "x", Placement: one("nowhere")},
		"staging":                    {Name: "x", Placement: one("a", "staged")},
		"same storage":               {Name: "x", Placement: one("a", "twin")},
		"at least one shard":         {Name: "x", Placement: &domain.BucketPlacement{}},
		"determines its replication": {Name: "x", Placement: one("a", "b"), ReplicationProviderIDs: []string{"c"}},
	} {
		if err := svc.SaveBucket(ctx, bucket); !errors.Is(err, ErrInvalidBucketState) || !strings.Contains(err.Error(), want) {
			t.Errorf("SaveBucket() = %v, want %q", err, want)
		}
		if created, err := svc.CreateBucket(ctx, bucket); created || !errors.Is(err, ErrInvalidBucketState) {
			t.Errorf("CreateBucket() = %t, %v, want refused", created, err)
		}
	}
	if _, err := svc.Store.GetBucket(ctx, "x"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a refused placement created the bucket: %v", err)
	}

	if err := svc.SaveBucket(ctx, domain.Bucket{Name: "images", Placement: pairedPlacement()}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if !storedBucket(t, svc, "images").ReplicationEnabled {
		t.Fatal("replication must be enabled")
	}

	// A legacy edit never drops or contradicts the placement.
	for _, targets := range [][]string{{"c"}, {}, {"a", "c", "d"}} {
		err := svc.ModifyBucket(ctx, "images", func(b *domain.Bucket) { b.ReplicationProviderIDs = targets })
		if !errors.Is(err, ErrInvalidBucketState) {
			t.Fatalf("legacy edit %v = %v", targets, err)
		}
	}
	// A record without a placement, as older clients send, keeps it.
	if err := svc.SaveBucket(ctx, domain.Bucket{Name: "images", VersioningEnabled: true}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")

	// Providers can still go after the placement was saved, through an older
	// release or a racing instance. Saves that do not touch the placement keep
	// working.
	execSQL(t, dataDir, `DELETE FROM provider_accounts WHERE id = 'd'`)
	if err := svc.ModifyBucket(ctx, "images", func(b *domain.Bucket) { b.TrashEnabled = true }); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	report, err := svc.BucketPlacementReport(ctx, "images")
	if err != nil {
		t.Fatal(err)
	}
	if joined := strings.Join(report.Warnings, "\n"); !strings.Contains(joined, `provider "d" does not exist`) {
		t.Fatalf("warnings = %q", joined)
	}
}

func TestSetBucketPlacement(t *testing.T) {
	svc, _ := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"d"}})
	ctx := t.Context()
	if _, err := svc.SetBucketPlacement(ctx, "absent", pairedPlacement(), nil); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("err = %v", err)
	}
	if _, err := svc.SetBucketPlacement(ctx, "images", &domain.BucketPlacement{Shards: []domain.PlacementShard{{Provider: "nowhere", Weight: 1}}}, nil); !errors.Is(err, ErrInvalidBucketState) {
		t.Fatalf("err = %v", err)
	}

	// The expectation covers the placement and the targets that were read.
	stale := []string{"c"}
	if _, err := svc.SetBucketPlacement(ctx, "images", pairedPlacement(), &PlacementExpectation{CheckPlacement: true, ReplicationProviderIDs: &stale}); !errors.Is(err, store.ErrBucketChanged) {
		t.Fatalf("stale targets: %v", err)
	}
	read := []string{"d"}
	bucket, err := svc.SetBucketPlacement(ctx, "images", pairedPlacement(), &PlacementExpectation{CheckPlacement: true, ReplicationProviderIDs: &read})
	if err != nil || !bucket.Placement.Equal(pairedPlacement()) {
		t.Fatalf("bucket = %+v, %v", bucket, err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if _, err := svc.SetBucketPlacement(ctx, "images", nil, &PlacementExpectation{CheckPlacement: true}); !errors.Is(err, store.ErrBucketChanged) {
		t.Fatalf("expected no placement: %v", err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")

	// Removal is explicit and keeps the targets as legacy ones, so that no
	// replication stops.
	if _, err := svc.SetBucketPlacement(ctx, "images", nil, &PlacementExpectation{CheckPlacement: true, Placement: pairedPlacement()}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, svc, "images", nil, "c", "d")
	if err := svc.ModifyBucket(ctx, "images", func(b *domain.Bucket) { b.ReplicationProviderIDs = []string{"c"} }); err != nil {
		t.Fatalf("legacy edits work again: %v", err)
	}
	if _, err := svc.SetBucketPlacement(ctx, "images", nil, nil); err != nil {
		t.Fatalf("removing nothing: %v", err)
	}
	requirePlacement(t, svc, "images", nil, "c")
}

func TestBucketPlacementReport(t *testing.T) {
	svc, _ := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images"})
	ctx := t.Context()
	report, err := svc.BucketPlacementReport(ctx, "images")
	if err != nil || report.Placement != nil || len(report.Copies) != 0 || len(report.Warnings) != 0 || report.RoutingEnforced {
		t.Fatalf("report = %+v, %v", report, err)
	}
	if _, err := svc.BucketPlacementReport(ctx, "absent"); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("err = %v", err)
	}
	if _, err := svc.SetBucketPlacement(ctx, "images", pairedPlacement(), nil); err != nil {
		t.Fatal(err)
	}
	if report, err = svc.BucketPlacementReport(ctx, "images"); err != nil {
		t.Fatal(err)
	}
	if !report.RoutingEnforced || len(report.Copies) != 2 || report.Copies[0].Shard != "a" || report.Copies[0].Copies != 2 || !slices.Equal(report.Copies[0].Replicas, []string{"c"}) || !slices.Equal(report.Copies[1].Replicas, []string{"d"}) {
		t.Fatalf("report = %+v", report)
	}
	warnings := strings.Join(report.Warnings, "\n")
	for _, want := range []string{"failure domain"} {
		if !strings.Contains(warnings, want) {
			t.Fatalf("warnings = %q, want %q", warnings, want)
		}
	}
	if strings.Contains(warnings, "differ") {
		t.Fatalf("warnings = %q", warnings)
	}
	// An older release edits only the legacy targets.
	previous, err := svc.Store.BucketPlacement(ctx, "images")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Store.UpdateBucketPlacement(ctx, "images", previous.Placement, []string{"c"}, previous); err != nil {
		t.Fatal(err)
	}
	if report, err = svc.BucketPlacementReport(ctx, "images"); err != nil || !strings.Contains(strings.Join(report.Warnings, "\n"), "differ") {
		t.Fatalf("report = %+v, %v", report, err)
	}
}

// A save that does not mention the placement must not undo one that another
// instance stores while it runs.
func TestSaveBucketKeepsAPlacementStoredConcurrently(t *testing.T) {
	svc, _ := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images"})
	ctx := t.Context()
	raced := false
	svc.onBucketRead = func() {
		if raced {
			return
		}
		raced = true
		// Written through the store, as another instance would: it does not hold
		// this instance's bucket lock.
		previous, err := svc.Store.BucketPlacement(ctx, "images")
		if err != nil {
			t.Fatal(err)
		}
		if written, err := svc.Store.UpdateBucketPlacement(ctx, "images", pairedPlacement(), []string{"c", "d"}, previous); err != nil || !written {
			t.Fatal(written, err)
		}
	}
	if err := svc.SaveBucket(ctx, domain.Bucket{Name: "images", VersioningEnabled: true}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if !storedBucket(t, svc, "images").VersioningEnabled {
		t.Fatal("the save was lost")
	}
}

func placementConfig(p *domain.BucketPlacement) *config.PlacementConfig {
	return (*config.PlacementConfig)(p)
}

func TestBootstrapPlacement(t *testing.T) {
	dataDir := t.TempDir()
	cfg := func(buckets ...config.BucketConfig) config.Config {
		return config.Config{
			Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "store.db"), MasterKey: "blob-master"},
			S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
			Buckets:   buckets,
			Providers: placementProviders(),
		}
	}
	start := func(t *testing.T, buckets ...config.BucketConfig) (*Service, string) {
		t.Helper()
		var logged bytes.Buffer
		log.SetOutput(&logged)
		defer log.SetOutput(os.Stderr)
		svc, err := NewService(context.Background(), cfg(buckets...))
		if err != nil {
			t.Fatal(err)
		}
		svc.cancelWorkers()
		svc.workerWG.Wait()
		t.Cleanup(func() { _ = svc.Close() })
		return svc, logged.String()
	}
	stop := func(svc *Service) {
		t.Helper()
		if err := svc.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// The providers are declared in the same file as the placement.
	svc, logged := start(t, config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())})
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if strings.Contains(logged, "not implemented") || !strings.Contains(logged, "failure domain") {
		t.Fatalf("log = %q", logged)
	}
	stop(svc)

	// The file restores the targets that an older release changed, and names the
	// replication that stops.
	svc, _ = start(t)
	previous, err := svc.Store.BucketPlacement(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	if written, err := svc.Store.UpdateBucketPlacement(t.Context(), "images", previous.Placement, []string{"c", "d", "a"}, previous); err != nil || !written {
		t.Fatal(written, err)
	}
	stop(svc)
	svc, logged = start(t, config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())})
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if !strings.Contains(logged, "replication to a stops") {
		t.Fatalf("log = %q", logged)
	}
	stop(svc)

	// A file that does not mention the placement keeps it, even with the legacy
	// targets of the example files, and says so.
	for _, legacy := range [][]string{nil, {}, {"a"}} {
		svc, logged = start(t, config.BucketConfig{Name: "images", ReplicationProviderIDs: legacy, ReplicationEnabled: true})
		requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
		if got := strings.Contains(logged, "replication_provider_ids is ignored"); got != (legacy != nil) {
			t.Fatalf("legacy %#v: log = %q", legacy, logged)
		}
		stop(svc)
	}

	for want, bucket := range map[string]config.BucketConfig{
		`provider "nowhere" does not exist`: {Name: "unplaced", Placement: placementConfig(&domain.BucketPlacement{Shards: []domain.PlacementShard{{Provider: "nowhere", Weight: 1}}})},
		"at least one shard":                {Name: "images", Placement: placementConfig(&domain.BucketPlacement{})},
		"not both":                          {Name: "images", ReplicationProviderIDs: []string{"c"}, Placement: placementConfig(pairedPlacement())},
		"bootstrap bucket other":            {Name: "other", Placement: placementConfig(&domain.BucketPlacement{Shards: []domain.PlacementShard{{Provider: "a", Weight: 2000}}})},
	} {
		failed, err := NewService(context.Background(), cfg(bucket))
		if err == nil {
			_ = failed.Close()
			t.Fatalf("startup accepted %+v", bucket)
		}
		if !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "placement") {
			t.Fatalf("err = %v, want %q", err, want)
		}
	}

	svc, _ = start(t)
	requirePlacement(t, svc, "images", pairedPlacement(), "c", "d")
	if _, err := svc.Store.GetBucket(t.Context(), "other"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a refused bucket was created: %v", err)
	}
}
