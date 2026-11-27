package app

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

func lockedBucket() config.BucketConfig {
	return config.BucketConfig{Name: "images", VersioningEnabled: new(true), ObjectLockEnabled: new(true)}
}

func TestSaveBucketRejectsUnusableDefaultRetention(t *testing.T) {
	svc, _ := newBlobTestService(t, nil, lockedBucket())
	for name, tt := range map[string]struct {
		mode string
		days int
	}{
		"overflowing days":  {"COMPLIANCE", 200000},
		"negative days":     {"COMPLIANCE", -1},
		"days without mode": {"", 1},
		"unknown mode":      {"FOREVER", 1},
	} {
		t.Run(name, func(t *testing.T) {
			bucket := domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true, DefaultRetentionMode: tt.mode, DefaultRetentionDays: tt.days}
			if err := svc.SaveBucket(t.Context(), bucket); !errors.Is(err, ErrInvalidBucketState) {
				t.Errorf("SaveBucket() error = %v, want ErrInvalidBucketState", err)
			}
		})
	}
	valid := domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true, DefaultRetentionMode: "GOVERNANCE", DefaultRetentionDays: 36500}
	if err := svc.SaveBucket(t.Context(), valid); err != nil {
		t.Fatal(err)
	}
}

func TestBootstrapRejectsUnusableDefaultRetention(t *testing.T) {
	svc, _ := newBlobTestService(t, nil, lockedBucket())
	bad := lockedBucket()
	bad.DefaultRetentionMode, bad.DefaultRetentionDays = new("COMPLIANCE"), new(200000)
	if err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{bad}}); err == nil {
		t.Fatal("Bootstrap() accepted an overflowing default retention")
	}
}

func TestPersistedBadDefaultRetentionFailsClosed(t *testing.T) {
	for name, days := range map[string]int{"overflowing": 200000, "negative": -5} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, nil, lockedBucket())
			if err := svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true, DefaultRetentionMode: "COMPLIANCE", DefaultRetentionDays: days}); err != nil {
				t.Fatal(err)
			}
			_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("x"))
			if !errors.Is(err, ErrInvalidBucketState) {
				t.Fatalf("PutObject() error = %v, want ErrInvalidBucketState", err)
			}
		})
	}
}

// A wrapped deadline lies before the object it was meant to protect.
func TestPersistedWrappedRetentionStaysLocked(t *testing.T) {
	svc, dir := newBlobTestService(t, nil, lockedBucket())
	object := putString(t, svc, "images", "k", "one")
	for _, table := range []string{"object_versions", "object_attributes"} {
		execSQL(t, dir, `UPDATE `+table+` SET retention_mode = 'COMPLIANCE', retain_until = '1900-01-01T00:00:00Z'`)
	}
	for _, options := range []DeleteObjectOptions{{VersionID: object.VersionID, BypassGovernance: true}, {Permanent: true, BypassGovernance: true}} {
		if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "k", options); !errors.Is(err, ErrObjectLocked) {
			t.Errorf("DeleteObjectWithOptions(%+v) error = %v, want ErrObjectLocked", options, err)
		}
	}
	assertContent(t, svc, "images", "k", "one")
}

// secondInstance opens another service over the same database, as a replica of
// a multi-instance deployment does.
func secondInstance(t *testing.T, first *Service) *Service {
	t.Helper()
	other, err := NewService(t.Context(), first.Config)
	if err != nil {
		t.Fatal(err)
	}
	other.cancelWorkers()
	other.workerWG.Wait()
	t.Cleanup(func() { _ = other.Close() })
	return other
}

func TestStaleDeleteCannotIgnoreAConcurrentLock(t *testing.T) {
	type commit func(stale domain.ObjectRecord) store.ObjectChange
	removeVersion := func(stale domain.ObjectRecord) store.ObjectChange {
		return store.ObjectChange{Bucket: "images", Key: "k", RemoveVersion: &stale}
	}
	removeCurrent := func(stale domain.ObjectRecord) store.ObjectChange {
		return store.ObjectChange{Bucket: "images", Key: "k", Current: &stale}
	}
	for name, tt := range map[string]struct {
		current bool
		commit  commit
		lock    func(t *testing.T, other *Service, id string)
	}{
		"version delete after legal hold":   {false, removeVersion, holdVersion},
		"version delete after retention":    {false, removeVersion, retainVersion},
		"permanent delete after legal hold": {true, removeCurrent, holdVersion},
		"permanent delete after retention":  {true, removeCurrent, retainVersion},
	} {
		t.Run(name, func(t *testing.T) {
			first, _ := newBlobTestService(t, nil, lockedBucket())
			other := secondInstance(t, first)
			version := putString(t, first, "images", "k", "one")
			if !tt.current {
				putString(t, first, "images", "k", "two")
			}
			var stale domain.ObjectRecord
			var err error
			if tt.current {
				stale, err = first.GetProtectedObject(t.Context(), "images", "k", "")
			} else {
				stale, err = first.GetProtectedObject(t.Context(), "images", "k", version.VersionID)
			}
			if err != nil {
				t.Fatal(err)
			}
			tt.lock(t, other, version.VersionID)
			if err := first.applyObjectChange(t.Context(), tt.commit(stale)); !errors.Is(err, store.ErrGenerationConflict) {
				t.Errorf("stale commit error = %v, want ErrGenerationConflict", err)
			}
			if _, err := first.GetProtectedObject(t.Context(), "images", "k", version.VersionID); err != nil {
				t.Errorf("locked version is gone: %v", err)
			}
			// The same commit still works when nothing changed.
			fresh, err := first.GetProtectedObject(t.Context(), "images", "k", map[bool]string{false: version.VersionID}[tt.current])
			if err != nil {
				t.Fatal(err)
			}
			if err := first.applyObjectChange(t.Context(), tt.commit(fresh)); err != nil {
				t.Errorf("fresh commit error = %v", err)
			}
		})
	}
}

func holdVersion(t *testing.T, svc *Service, id string) {
	t.Helper()
	if err := svc.SetObjectLegalHold(t.Context(), "images", "k", id, true); err != nil {
		t.Fatal(err)
	}
}

func retainVersion(t *testing.T, svc *Service, id string) {
	t.Helper()
	if err := svc.SetObjectRetention(t.Context(), "images", "k", id, "COMPLIANCE", time.Now().UTC().Add(time.Hour), false); err != nil {
		t.Fatal(err)
	}
}

func TestStaleAttributeWriteCannotReleaseALegalHold(t *testing.T) {
	first, _ := newBlobTestService(t, nil, lockedBucket())
	other := secondInstance(t, first)
	version := putString(t, first, "images", "k", "one")
	stale, err := first.GetProtectedObject(t.Context(), "images", "k", "")
	if err != nil {
		t.Fatal(err)
	}
	holdVersion(t, other, version.VersionID)
	stale.Tags = map[string]string{"a": "b"}
	if err := first.Store.PutCurrentObjectAttributes(t.Context(), stale); !errors.Is(err, store.ErrGenerationConflict) {
		t.Errorf("stale write error = %v, want ErrGenerationConflict", err)
	}
	if current, err := first.GetProtectedObject(t.Context(), "images", "k", ""); err != nil || !current.LegalHold {
		t.Errorf("current=%+v err=%v, want the hold kept", current, err)
	}
}

func TestStaleRestoreKeepsTheLockOfTheVersion(t *testing.T) {
	first, _ := newBlobTestService(t, nil, lockedBucket())
	other := secondInstance(t, first)
	version := putString(t, first, "images", "k", "one")
	stale, err := first.GetProtectedObject(t.Context(), "images", "k", version.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	holdVersion(t, other, version.VersionID)
	stale.Generation = newGeneration()
	err = first.applyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "k", Next: &stale, RequireVersionID: version.VersionID})
	if !errors.Is(err, store.ErrGenerationConflict) {
		t.Errorf("stale restore error = %v, want ErrGenerationConflict", err)
	}
}

// An acknowledged hold must keep its version whatever the interleaving.
func TestConcurrentHoldAndVersionDeleteAcrossInstances(t *testing.T) {
	first, _ := newBlobTestService(t, nil, lockedBucket())
	other := secondInstance(t, first)
	for i := range 20 {
		key := fmt.Sprintf("k%d", i)
		version := putString(t, first, "images", key, "one")
		putString(t, first, "images", key, "two")
		var wait sync.WaitGroup
		var holdErr, deleteErr error
		wait.Go(func() {
			holdErr = other.SetObjectLegalHold(t.Context(), "images", key, version.VersionID, true)
		})
		wait.Go(func() {
			_, deleteErr = first.DeleteObjectWithOptions(t.Context(), "images", key, DeleteObjectOptions{VersionID: version.VersionID})
		})
		wait.Wait()
		if holdErr == nil && deleteErr == nil {
			t.Fatalf("round %d: both the hold and the delete were acknowledged", i)
		}
	}
}

// Objects written before versioning have no version id; their lock lives only in
// the current attributes.
func TestUnversionedObjectCanBeHeldAndKeptAcrossAnOverwrite(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	putString(t, svc, "images", "k", "original")
	if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true}); err != nil {
		t.Fatal(err)
	}
	holdVersion(t, svc, "")
	if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{Permanent: true}); !errors.Is(err, ErrObjectLocked) {
		t.Fatalf("permanent delete error = %v, want ErrObjectLocked", err)
	}
	putString(t, svc, "images", "k", "newer")
	if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{VersionID: "null"}); !errors.Is(err, ErrObjectLocked) {
		t.Fatalf("null version delete error = %v, want ErrObjectLocked", err)
	}
	if err := svc.SetObjectLegalHold(t.Context(), "images", "k", "null", false); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "k", DeleteObjectOptions{VersionID: "null"}); err != nil {
		t.Fatalf("delete after release error = %v", err)
	}
}
