package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// headBucketsDDL is the buckets table of the last release without placements,
// with PostgreSQL and Turso reading it alike.
const headBucketsDDL = `CREATE TABLE buckets (
  name TEXT PRIMARY KEY,
  replication_enabled INTEGER NOT NULL DEFAULT 0,
  replication_provider_ids_json TEXT NOT NULL DEFAULT '[]',
  versioning_enabled INTEGER NOT NULL DEFAULT 0,
  trash_enabled INTEGER NOT NULL DEFAULT 0,
  trash_retention_days INTEGER NOT NULL DEFAULT 30,
  object_lock_enabled INTEGER NOT NULL DEFAULT 0,
  default_retention_mode TEXT NOT NULL DEFAULT '',
  default_retention_days INTEGER NOT NULL DEFAULT 0,
  lifecycle_rules_json TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
)`

const headBucketInsert = `INSERT INTO buckets (name, replication_enabled, replication_provider_ids_json, versioning_enabled, lifecycle_rules_json, created_at, updated_at) VALUES (?, 1, '["replica"]', 1, '[{"id":"tmp","expire_after_days":3,"enabled":true}]', '2026-11-26T17:18:46.5Z', '2026-11-26T17:18:46.5Z')`

func testPlacement() *domain.BucketPlacement {
	return &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: "a", Weight: 3}, {Provider: "b", Weight: 1}}, Replicas: []domain.PlacementReplicaRule{{From: []string{"a"}, To: []string{"c"}}}}
}

func TestUpgradeAddsAnEmptyPlacementToHeadBuckets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "head.db")
	raw, err := newTursoDB(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{headBucketsDDL, headBucketInsert} {
		var args []any
		if statement == headBucketInsert {
			args = []any{"old"}
		}
		if _, err := raw.ExecContext(t.Context(), statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		s, err := OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		assertUpgradedHeadBucket(t, s, "old")
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostgresUpgradeAddsAnEmptyPlacementToHeadBuckets(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	cfg := config.PostgresStoreConfig{DSN: os.Getenv("POSTGRES_DSN"), MaxOpenConns: 5, MaxIdleConns: 2}
	s, err := OpenPostgres(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// The database is shared: only the column is removed, which is what the last
	// release lacks, and the migration adds it again.
	if _, err := s.exec(t.Context(), `ALTER TABLE buckets DROP COLUMN placement_json`); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("head-%d", time.Now().UnixNano())
	if _, err := s.exec(t.Context(), headBucketInsert, name); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err = OpenPostgres(cfg); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	assertUpgradedHeadBucket(t, s, name)
	assertPlacementPersistence(t, s, name+"-persisted")
}

func assertUpgradedHeadBucket(t *testing.T, s *Store, name string) {
	t.Helper()
	seedProviders(t, s, "a", "b", "c")
	bucket, err := s.GetBucket(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	if bucket.Placement != nil || !bucket.VersioningEnabled || !slices.Equal(bucket.ReplicationProviderIDs, []string{"replica"}) || len(bucket.LifecycleRules) != 1 {
		t.Fatalf("upgraded bucket = %+v", bucket)
	}
	// The added column is usable on the old row.
	place := func(placement *domain.BucketPlacement, targets []string) {
		t.Helper()
		previous, err := s.BucketPlacement(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if written, err := s.UpdateBucketPlacement(t.Context(), name, placement, targets, previous); err != nil || !written {
			t.Fatalf("UpdateBucketPlacement() = %t, %v", written, err)
		}
		if bucket, err = s.GetBucket(t.Context(), name); err != nil || !bucket.Placement.Equal(placement) {
			t.Fatalf("placed = %+v, %v", bucket, err)
		}
	}
	place(testPlacement(), []string{"c"})
	place(nil, []string{"replica"})
}

func TestBucketPlacementPersistence(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	assertPlacementPersistence(t, s, "placed")
}

// assertPlacementGuardsAndProviderUse leaves the bucket without a placement. Its
// provider ids are the bucket name with a suffix, as the database is shared.
func assertPlacementGuardsAndProviderUse(t *testing.T, s *Store, name string) {
	t.Helper()
	ctx := t.Context()
	place := func(placement *domain.BucketPlacement) {
		t.Helper()
		previous, err := s.BucketPlacement(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		if written, err := s.UpdateBucketPlacement(ctx, name, placement, placement.ReplicaProviders(), previous); err != nil || !written {
			t.Fatal(written, err)
		}
	}
	shard, target, unnamed := name+"-shard", name+"-target", name+"-unnamed"
	for _, id := range []string{shard, target, unnamed} {
		if err := s.UpsertProvider(ctx, domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "storage", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	placement := &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: shard, Weight: 1}}, Replicas: []domain.PlacementReplicaRule{{To: []string{target}}}}
	place(placement)

	object := domain.ObjectRecord{Bucket: name, Key: "guarded", ProviderAccountID: shard, RemoteBucket: "storage", RemoteKey: name + "-blob", Generation: "g1"}
	add := func(guard *PlacementGuard) error {
		next := object
		_, err := s.ApplyObjectChange(ctx, ObjectChange{Bucket: name, Key: object.Key, Next: &next, Placement: guard})
		return err
	}
	other := testPlacement()
	for _, stale := range []*domain.BucketPlacement{nil, other} {
		if err := add(&PlacementGuard{Expected: stale}); !errors.Is(err, ErrPlacementChanged) {
			t.Fatalf("stale guard %+v: %v", stale, err)
		}
	}
	if _, err := s.GetObject(ctx, name, object.Key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a refused change was written: %v", err)
	}
	if err := add(&PlacementGuard{Expected: placement}); err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{shard, target} {
		if err := s.DeleteProvider(ctx, id); !errors.Is(err, ErrProviderInUse) || !strings.Contains(err.Error(), `placement of bucket(s) "`+name+`" names it`) {
			t.Fatalf("DeleteProvider(%s) = %v", id, err)
		}
	}
	if err := s.DeleteProvider(ctx, unnamed); err != nil {
		t.Fatal(err)
	}

	stored, err := s.GetObject(ctx, name, object.Key)
	if err != nil {
		t.Fatal(err)
	}
	move := func(guard *PlacementGuard) error {
		intent := domain.BlobCleanup{ID: name + "-intent", ProviderAccountID: target, Bucket: name, Key: object.Key, RemoteBucket: "storage", RemoteKey: name + "-moved", NextAttemptAt: time.Now().Add(time.Hour)}
		if err := s.CreateBlobIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		to := stored
		to.ProviderAccountID, to.RemoteKey = target, intent.RemoteKey
		_, err := s.RelocateObject(ctx, Relocation{From: stored, To: to, IntentID: intent.ID, Placement: guard})
		if err != nil {
			if _, cleanupErr := s.exec(ctx, `DELETE FROM blob_cleanups WHERE id = ?`, intent.ID); cleanupErr != nil {
				t.Fatal(cleanupErr)
			}
		}
		return err
	}
	if err := move(&PlacementGuard{}); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("stale move: %v", err)
	}
	if got, err := s.GetObject(ctx, name, object.Key); err != nil || got.ProviderAccountID != shard {
		t.Fatalf("a refused move was written: %+v, %v", got, err)
	}
	if err := move(&PlacementGuard{Expected: placement}); err != nil {
		t.Fatal(err)
	}

	for _, statement := range []string{`DELETE FROM objects WHERE bucket = ?`, `DELETE FROM blob_cleanups WHERE bucket = ?`} {
		if _, err := s.exec(ctx, statement, name); err != nil {
			t.Fatal(err)
		}
	}
	place(nil)
	for _, id := range []string{shard, target} {
		if err := s.DeleteProvider(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
}

func assertPlacementPersistence(t *testing.T, s *Store, name string) {
	t.Helper()
	seedProviders(t, s, "a", "b", "c")
	ctx := t.Context()
	get := func() domain.Bucket {
		t.Helper()
		bucket, err := s.GetBucket(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		listed, err := s.ListBuckets(ctx)
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(listed, func(b domain.Bucket) bool { return b.Name == name })
		if i < 0 || !listed[i].Placement.Equal(bucket.Placement) {
			t.Fatalf("ListBuckets() disagrees with GetBucket(): %+v", listed)
		}
		return bucket
	}
	if created, err := s.CreateBucket(ctx, domain.Bucket{Name: name, Placement: testPlacement(), ReplicationProviderIDs: []string{"c"}}); err != nil || !created {
		t.Fatal(created, err)
	}
	if !get().Placement.Equal(testPlacement()) {
		t.Fatalf("created placement = %+v", get().Placement)
	}

	// A full update carries the placement, and stays conditional.
	read := get()
	read.VersioningEnabled = true
	if updated, err := s.UpdateBucket(ctx, read); err != nil || !updated || !get().Placement.Equal(testPlacement()) {
		t.Fatalf("UpdateBucket() = %t, %v", updated, err)
	}
	if updated, err := s.UpdateBucket(ctx, read); err != nil || updated {
		t.Fatalf("stale UpdateBucket() = %t, %v", updated, err)
	}

	// An unconditional upsert without a placement never removes one stored
	// meanwhile.
	if err := s.UpsertBucket(ctx, domain.Bucket{Name: name, VersioningEnabled: true, ReplicationProviderIDs: []string{"c"}}); err != nil {
		t.Fatal(err)
	}
	if !get().Placement.Equal(testPlacement()) {
		t.Fatalf("upsert removed the placement: %+v", get())
	}
	replaced := testPlacement()
	replaced.Strategy = domain.PlacementStrategyPriority
	if err := s.UpsertBucket(ctx, domain.Bucket{Name: name, VersioningEnabled: true, Placement: replaced, ReplicationProviderIDs: []string{"c"}}); err != nil {
		t.Fatal(err)
	}
	if !get().Placement.Equal(replaced) {
		t.Fatalf("upsert placement = %+v", get().Placement)
	}

	// The compare-and-swap writes only the placement and the targets.
	previous, err := s.BucketPlacement(ctx, name)
	if err != nil || !previous.Placement.Equal(replaced) || !slices.Equal(previous.ReplicationProviderIDs, []string{"c"}) {
		t.Fatalf("BucketPlacement() = %+v, %v", previous, err)
	}
	before := get()
	if written, err := s.UpdateBucketPlacement(ctx, name, testPlacement(), []string{"c", "d"}, previous); err != nil || !written {
		t.Fatalf("UpdateBucketPlacement() = %t, %v", written, err)
	}
	after := get()
	if !after.Placement.Equal(testPlacement()) || !slices.Equal(after.ReplicationProviderIDs, []string{"c", "d"}) || !after.ReplicationEnabled || !after.VersioningEnabled || !after.UpdatedAt.After(before.UpdatedAt) {
		t.Fatalf("after = %+v", after)
	}
	if written, err := s.UpdateBucketPlacement(ctx, name, nil, nil, previous); err != nil || written {
		t.Fatalf("stale UpdateBucketPlacement() = %t, %v", written, err)
	}
	// A change of the targets alone also conflicts.
	previous, err = s.BucketPlacement(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.exec(ctx, `UPDATE buckets SET replication_provider_ids_json = '["z"]' WHERE name = ?`, name); err != nil {
		t.Fatal(err)
	}
	if written, err := s.UpdateBucketPlacement(ctx, name, nil, nil, previous); err != nil || written {
		t.Fatalf("UpdateBucketPlacement() over changed targets = %t, %v", written, err)
	}
	previous, err = s.BucketPlacement(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if written, err := s.UpdateBucketPlacement(ctx, name, nil, []string{"z"}, previous); err != nil || !written {
		t.Fatalf("removal = %t, %v", written, err)
	}
	if removed := get(); removed.Placement != nil || !slices.Equal(removed.ReplicationProviderIDs, []string{"z"}) {
		t.Fatalf("removed = %+v", removed)
	}
	if _, err := s.BucketPlacement(ctx, name+"-absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}

	assertPlacementGuardsAndProviderUse(t, s, name)

	// An unreadable placement is an error: reading it as absent would let the
	// next save drop it.
	if _, err := s.exec(ctx, `UPDATE buckets SET placement_json = '{' WHERE name = ?`, name); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetBucket(ctx, name); err == nil {
		t.Fatal("GetBucket() accepted an unreadable placement")
	}
	if _, err := s.exec(ctx, `DELETE FROM buckets WHERE name = ?`, name); err != nil {
		t.Fatal(err)
	}
}
