package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// TestPostgresSafetyAcrossInstances covers the conditional writes that must hold
// between two instances sharing one PostgreSQL database.
func TestPostgresSafetyAcrossInstances(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("POSTGRES_DSN is required")
	}
	open := func() *Store {
		s, err := OpenPostgres(config.PostgresStoreConfig{DSN: dsn, MaxOpenConns: 10, MaxIdleConns: 5})
		if err != nil {
			t.Fatalf("OpenPostgres() error = %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	first, second := open(), open()
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UTC().UnixNano())
	providerID, bucket := "pg-safety-"+suffix, "pg-safety-bucket-"+suffix
	if err := first.UpsertProvider(ctx, domain.ProviderAccount{ID: providerID, Name: providerID, Kind: domain.ProviderKindS3Compat, Bucket: "remote", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateBucket(ctx, domain.Bucket{Name: bucket}); err != nil {
		t.Fatal(err)
	}
	// seed makes a current object that is also its only version.
	seed := func(key string) domain.ObjectRecord {
		t.Helper()
		object := domain.ObjectRecord{Bucket: bucket, Key: key, ProviderAccountID: providerID, RemoteBucket: "remote", RemoteKey: "bucketmux-blobs/v1/x/" + suffix + key, Size: 3, ETag: "e", Generation: "g-" + key, VersionID: "v-" + key, ReplicaStatus: "none", CreatedAt: time.Now().UTC()}
		if _, err := first.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Next: &object, AddVersions: []domain.ObjectRecord{object}}); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		stored, err := first.GetObject(ctx, bucket, key)
		if err != nil {
			t.Fatal(err)
		}
		if err := first.HydrateObjectAttributes(ctx, &stored); err != nil {
			t.Fatal(err)
		}
		return stored
	}
	version := func(key string) domain.ObjectRecord {
		t.Helper()
		stored, err := first.GetObjectVersion(ctx, bucket, key, "v-"+key)
		if err != nil {
			t.Fatal(err)
		}
		return stored
	}
	hold := func(s *Store, key string) error {
		return s.RewriteObjectAttributes(ctx, bucket, key, "v-"+key, func(current, version *domain.ObjectRecord) error {
			for _, row := range []*domain.ObjectRecord{current, version} {
				if row != nil {
					row.LegalHold = true
				}
			}
			return nil
		})
	}

	t.Run("stale commits lose to a lock", func(t *testing.T) {
		current := seed("stale")
		stale := version("stale")
		if err := hold(second, "stale"); err != nil {
			t.Fatal(err)
		}
		for name, change := range map[string]ObjectChange{
			"version delete":    {RemoveVersion: &stale},
			"current delete":    {Current: &current},
			"restore elsewhere": {Next: &stale, RequireVersionID: stale.VersionID},
		} {
			change.Bucket, change.Key = bucket, "stale"
			if _, err := first.ApplyObjectChange(ctx, change); !errors.Is(err, ErrGenerationConflict) {
				t.Errorf("%s error = %v, want ErrGenerationConflict", name, err)
			}
		}
		// A rewrite reads under the row locks, so it cannot work on stale state.
		if err := first.RewriteObjectAttributes(ctx, bucket, "stale", "v-stale", func(current, version *domain.ObjectRecord) error {
			if current == nil || !current.LegalHold || !version.LegalHold {
				t.Errorf("rewrite saw current=%+v version=%+v, want the hold", current, version)
			}
			return nil
		}); err != nil {
			t.Errorf("rewrite error = %v", err)
		}
		if err := first.PutCurrentObjectAttributes(ctx, current); !errors.Is(err, ErrGenerationConflict) {
			t.Errorf("stale current attribute write error = %v", err)
		}
		if got := version("stale"); !got.LegalHold {
			t.Error("the hold was lost")
		}
	})

	t.Run("a hold and a delete never both succeed", func(t *testing.T) {
		for round := range 60 {
			key := fmt.Sprintf("race-%d", round)
			current := seed(key)
			previous := version(key)
			change := ObjectChange{Bucket: bucket, Key: key, RemoveVersion: &previous}
			if round%2 == 0 {
				change.Current = &current
			}
			var wait sync.WaitGroup
			var holdErr, deleteErr error
			wait.Go(func() { holdErr = hold(second, key) })
			wait.Go(func() { _, deleteErr = first.ApplyObjectChange(ctx, change) })
			wait.Wait()
			// Anything else, a deadlock included, is a failure.
			for _, err := range []error{holdErr, deleteErr} {
				if err != nil && !errors.Is(err, ErrGenerationConflict) && !errors.Is(err, ErrNotFound) {
					t.Fatalf("round %d: unexpected error %v", round, err)
				}
			}
			if (holdErr == nil) == (deleteErr == nil) {
				t.Fatalf("round %d: hold error = %v, delete error = %v, want exactly one success", round, holdErr, deleteErr)
			}
		}
	})

	t.Run("a restore and a version removal never both succeed", func(t *testing.T) {
		for round := range 60 {
			key := fmt.Sprintf("restore-%d", round)
			current := seed(key)
			if _, err := first.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Current: &current}); err != nil {
				t.Fatal(err)
			}
			previous := version(key)
			restored := previous
			restored.Generation = "restored-" + key
			var wait sync.WaitGroup
			var restoreErr, removeErr error
			wait.Go(func() {
				_, restoreErr = second.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Next: &restored, RequireVersionID: previous.VersionID})
			})
			wait.Go(func() {
				_, removeErr = first.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, RemoveVersion: &previous})
			})
			wait.Wait()
			for _, err := range []error{restoreErr, removeErr} {
				if err != nil && !errors.Is(err, ErrGenerationConflict) && !errors.Is(err, ErrNotFound) {
					t.Fatalf("round %d: unexpected error %v", round, err)
				}
			}
			if (restoreErr == nil) == (removeErr == nil) {
				t.Fatalf("round %d: restore error = %v, removal error = %v, want exactly one success", round, restoreErr, removeErr)
			}
		}
	})

	t.Run("a hold racing a restore reaches the restored object", func(t *testing.T) {
		for round := range 60 {
			key := fmt.Sprintf("held-restore-%d", round)
			current := seed(key)
			if _, err := first.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Current: &current}); err != nil {
				t.Fatal(err)
			}
			restored := version(key)
			restored.Generation = "restored-" + key
			var wait sync.WaitGroup
			var restoreErr, holdErr error
			wait.Go(func() {
				_, restoreErr = second.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Next: &restored, RequireVersionID: restored.VersionID})
			})
			wait.Go(func() {
				for range 8 {
					if holdErr = hold(first, key); !errors.Is(holdErr, ErrGenerationConflict) {
						return
					}
				}
			})
			wait.Wait()
			if holdErr != nil || restoreErr != nil && !errors.Is(restoreErr, ErrGenerationConflict) {
				t.Fatalf("round %d: hold error = %v, restore error = %v", round, holdErr, restoreErr)
			}
			if restoreErr != nil {
				continue
			}
			object, err := first.GetObject(ctx, bucket, key)
			if err != nil {
				t.Fatal(err)
			}
			if err := first.HydrateObjectAttributes(ctx, &object); err != nil {
				t.Fatal(err)
			}
			if !object.LegalHold {
				t.Fatalf("round %d: the restored object is not held", round)
			}
		}
	})

	t.Run("abandoning cleanups", func(t *testing.T) {
		dead := "pg-dead-" + suffix
		if err := first.UpsertProvider(ctx, domain.ProviderAccount{ID: dead, Name: dead, Kind: domain.ProviderKindS3Compat, Bucket: "remote"}); err != nil {
			t.Fatal(err)
		}
		if err := first.CreateBlobIntent(ctx, domain.BlobCleanup{ID: "dead-" + suffix, ProviderAccountID: dead, RemoteKey: "bucketmux-blobs/v1/x/dead" + suffix, NextAttemptAt: time.Now().Add(-time.Minute)}); err != nil {
			t.Fatal(err)
		}
		if _, err := second.AbandonBlobCleanups(ctx, providerID, nil); !errors.Is(err, ErrProviderInUse) {
			t.Fatalf("abandoning on a referenced provider error = %v", err)
		}
		dropped, err := second.AbandonBlobCleanups(ctx, dead, func([]domain.BlobCleanup) []domain.AuditEvent {
			return []domain.AuditEvent{{ID: "audit-" + suffix, Action: domain.AuditActionProviderCleanupsAbandoned, TargetID: dead, CreatedAt: time.Now().UTC()}}
		})
		if err != nil || len(dropped) != 1 {
			t.Fatalf("AbandonBlobCleanups() = %v, %v", dropped, err)
		}
		if err := first.DeleteProvider(ctx, dead); err != nil {
			t.Fatalf("DeleteProvider() error = %v", err)
		}
	})

	t.Run("version pages", func(t *testing.T) {
		// Dedicated keys: the races above may delete any of theirs.
		for _, key := range []string{"page-1", "page-2", "page-3"} {
			seed(key)
		}
		groups, err := first.VersionsByKey(ctx, bucket, "page-", "page-1", true, 2)
		if err != nil || len(groups) != 2 || groups[0][0].Key != "page-1" || groups[1][0].Key != "page-2" {
			t.Fatalf("VersionsByKey() = %+v, %v", groups, err)
		}
	})

	t.Run("blob intents and tombstones", func(t *testing.T) {
		intent := domain.BlobCleanup{ID: "intent-" + suffix, ProviderAccountID: providerID, Bucket: bucket, Key: "k", RemoteBucket: "remote", RemoteKey: "legacy-" + suffix, NextAttemptAt: time.Now().Add(time.Hour)}
		if err := first.CreateBlobIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		if err := first.RenewBlobIntent(ctx, intent.ID, time.Now().Add(2*time.Hour)); err != nil {
			t.Fatal(err)
		}
		imported := domain.ObjectRecord{Bucket: bucket, Key: "imported", ProviderAccountID: providerID, RemoteBucket: "remote", RemoteKey: intent.RemoteKey, Size: 7, ReplicaStatus: "none", Generation: "g"}
		listedAt := time.Now().Add(-time.Minute)
		if ok, err := second.ImportObject(ctx, imported, listedAt); err != nil || ok {
			t.Fatalf("import over an intent = %v, %v", ok, err)
		}
		if _, err := first.ActivateBlobCleanup(ctx, intent.ID); err != nil {
			t.Fatal(err)
		}
		if err := first.RenewBlobIntent(ctx, intent.ID, time.Now()); !errors.Is(err, ErrBlobIntentLost) {
			t.Fatalf("renewing a claimed intent error = %v", err)
		}
		if err := first.ScheduleBlobCleanup(ctx, intent); err != nil {
			t.Fatal(err)
		}
		job, err := first.GetBlobCleanup(ctx, intent.ID)
		if err != nil {
			t.Fatal(err)
		}
		claimed, ok, err := first.ClaimBlobCleanup(ctx, job, time.Now().Add(time.Minute))
		if err != nil || !ok {
			t.Fatalf("claim = %v, %v", ok, err)
		}
		if err := first.CompleteBlobCleanup(ctx, claimed, true); err != nil {
			t.Fatal(err)
		}
		if ok, err := second.ImportObject(ctx, imported, listedAt); err != nil || ok {
			t.Fatalf("import of a deleted blob = %v, %v", ok, err)
		}
		if ok, err := second.ImportObject(ctx, imported, time.Now().Add(time.Minute)); err != nil || !ok {
			t.Fatalf("import listed after the delete = %v, %v", ok, err)
		}
		account, err := first.GetProvider(ctx, providerID)
		if err != nil || account.UsedBytes < 7 {
			t.Fatalf("account = %+v, %v", account, err)
		}
	})

	t.Run("provider deletion", func(t *testing.T) {
		if err := second.DeleteProvider(ctx, providerID); !errors.Is(err, ErrProviderInUse) {
			t.Fatalf("DeleteProvider() error = %v, want ErrProviderInUse", err)
		}
		unused := "pg-unused-" + suffix
		if err := first.UpsertProvider(ctx, domain.ProviderAccount{ID: unused, Name: unused, Kind: domain.ProviderKindS3Compat, Bucket: "remote"}); err != nil {
			t.Fatal(err)
		}
		if err := second.DeleteProvider(ctx, unused); err != nil {
			t.Fatalf("DeleteProvider(unused) error = %v", err)
		}
	})
}
