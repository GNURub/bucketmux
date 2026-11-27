package app

import (
	"context"
	"errors"
	"fmt"
	"github.com/gnurub/bucketmux/internal/store/storetest"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

const hookedKind = domain.ProviderKind("test-hooked")

// hookedAdapter is a local adapter with injectable behaviour.
type hookedAdapter struct {
	*provider.LocalAdapter
	afterPut  func()
	corrupt   bool
	headErr   error
	deleteErr error
}

func (a *hookedAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	if a.corrupt {
		data, err := io.ReadAll(body)
		if err != nil {
			return domain.StoredObject{}, err
		}
		body = strings.NewReader(strings.Repeat("?", len(data)))
	}
	stored, err := a.LocalAdapter.Put(ctx, account, input, body)
	if a.corrupt {
		// A provider that echoes the declared checksum hides the corruption.
		stored.ChecksumSHA256 = input.ChecksumSHA256
	}
	if hook := a.afterPut; hook != nil && err == nil {
		a.afterPut = nil
		hook()
	}
	return stored, err
}

// PutPrepared is routed through Put so that the hooks also apply to uploads.
func (a *hookedAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func (a *hookedAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	if a.headErr != nil {
		return obj, a.headErr
	}
	return a.LocalAdapter.Head(ctx, account, obj)
}

func (a *hookedAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	if a.deleteErr != nil {
		return a.deleteErr
	}
	return a.LocalAdapter.Delete(ctx, account, obj)
}

// newHookedService has a plain local primary and a hooked secondary provider.
func newHookedService(t *testing.T, buckets ...config.BucketConfig) (*Service, string, *hookedAdapter) {
	t.Helper()
	secondary := localProviderConfig("second", 100)
	secondary.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{localProviderConfig("local", 1), secondary}, buckets...)
	hooked := &hookedAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(
		provider.Entry(domain.ProviderKindLocal, provider.Adapter(provider.NewLocalAdapter(dataDir))),
		provider.Entry(hookedKind, provider.Adapter(hooked)),
	)
	return svc, dataDir, hooked
}

// removePrimaryBlob destroys the primary copy of the current object.
func removePrimaryBlob(t *testing.T, svc *Service, bucket, key string) {
	t.Helper()
	object, account, err := svc.Store.GetObjectWithProvider(t.Context(), bucket, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := provider.NewLocalAdapter(svc.Config.Server.DataDir).Delete(t.Context(), account, object); err != nil {
		t.Fatal(err)
	}
}

func replicated(targets ...string) []config.BucketConfig {
	return []config.BucketConfig{{Name: "images", ReplicationProviderIDs: targets}}
}

func TestFailedBookkeepingKeepsTheCommittedObject(t *testing.T) {
	for _, tt := range []struct {
		name string
		fail func(t *testing.T, svc *Service, cancel context.CancelFunc)
	}{
		{name: "cancelled context", fail: func(_ *testing.T, _ *Service, cancel context.CancelFunc) { cancel() }},
		{name: "expired reservation", fail: func(t *testing.T, svc *Service, _ context.CancelFunc) {
			if _, err := svc.Store.RecoverExpiredProviderReservations(t.Context(), time.Now().Add(48*time.Hour)); err != nil {
				t.Error(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			account := localProviderConfig("second", 1)
			account.Kind = string(hookedKind)
			svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
			hooked := &hookedAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
			svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(hooked)))
			putString(t, svc, "images", "k", "committed")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			hooked.afterPut = func() { tt.fail(t, svc, cancel) }
			if _, err := svc.PutObject(ctx, domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("replacement")); err == nil {
				t.Fatal("PutObject() error = nil, want bookkeeping failure")
			}
			assertContent(t, svc, "images", "k", "committed")
			if files := providerFiles(t, dataDir, "second"); !slices.Equal(files, []string{"committed"}) {
				t.Errorf("provider files = %q, want only the committed blob", files)
			}
			if used := usedBytes(t, svc, "second"); used != int64(len("committed")) {
				t.Errorf("used_bytes = %d, want %d", used, len("committed"))
			}
		})
	}
}

func TestTrashGenerationsAreIndependent(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil, config.BucketConfig{Name: "images", TrashEnabled: new(true)})
	for _, content := range []string{"first", "second!"} {
		putString(t, svc, "images", "k", content)
		if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
			t.Fatal(err)
		}
	}
	putString(t, svc, "images", "k", "live-content")
	trash, err := svc.Store.ListTrashObjects(t.Context(), 10)
	if err != nil || len(trash) != 2 {
		t.Fatalf("trash=%+v err=%v", trash, err)
	}
	// Newest first: purge the oldest generation.
	if err := svc.PurgeTrashObject(t.Context(), trash[1].ID); err != nil {
		t.Fatal(err)
	}
	drainCleanups(t, svc)
	assertContent(t, svc, "images", "k", "live-content")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RestoreTrashObject(t.Context(), trash[0].ID); err != nil {
		t.Fatal(err)
	}
	drainCleanups(t, svc)
	assertContent(t, svc, "images", "k", "second!")
	files := providerFiles(t, dataDir, "local")
	slices.Sort(files)
	if !slices.Equal(files, []string{"live-content", "second!"}) {
		t.Errorf("files = %q", files)
	}
	if used := usedBytes(t, svc, "local"); used != int64(len("live-content")+len("second!")) {
		t.Errorf("used_bytes = %d", used)
	}
}

func TestMoveOntoAReplicaTargetDropsTheReplica(t *testing.T) {
	svc, dataDir, _ := newHookedService(t)
	object := putString(t, svc, "images", "k", "payload")
	if err := svc.migrateObjectToProvider(t.Context(), object, "second", domain.MigrationModeCopy); err != nil {
		t.Fatal(err)
	}
	if err := svc.migrateObjectToProvider(t.Context(), object, "second", domain.MigrationModeMove); err != nil {
		t.Fatal(err)
	}
	replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", "k")
	if err != nil || len(replicas) != 0 {
		t.Errorf("replicas = %+v err=%v, the primary provider must not hold a replica row", replicas, err)
	}
	assertContent(t, svc, "images", "k", "payload")
	if files := providerFiles(t, dataDir, "second"); !slices.Equal(files, []string{"payload"}) {
		t.Errorf("target files = %q", files)
	}
	if used := usedBytes(t, svc, "second"); used != int64(len("payload")) {
		t.Errorf("target used_bytes = %d", used)
	}
}

func TestReplicationOntoThePrimaryProviderNeverTouchesThePrimary(t *testing.T) {
	svc, _, hooked := newHookedService(t)
	object := putString(t, svc, "images", "k", "payload")
	if err := svc.migrateObjectToProvider(t.Context(), object, "second", domain.MigrationModeMove); err != nil {
		t.Fatal(err)
	}
	current := mustObject(t, svc, "images", "k")
	// A replica queued on the provider that is now the primary.
	next := current
	if err := svc.Store.HydrateObjectAttributes(t.Context(), &current); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Store.ApplyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "k", Current: &current, Next: &next, ReplicaTargets: []string{"second"}}); err != nil {
		t.Fatal(err)
	}
	hooked.corrupt = true
	_ = svc.RunObjectReplication(t.Context(), "images", "k", "second")
	assertContent(t, svc, "images", "k", "payload")
	replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", "k")
	if err != nil || len(replicas) != 0 {
		t.Errorf("replicas = %+v err=%v, want none on the primary provider", replicas, err)
	}
}

func mustObject(t *testing.T, svc *Service, bucket, key string) domain.ObjectRecord {
	t.Helper()
	object, err := svc.Store.GetObject(t.Context(), bucket, key)
	if err != nil {
		t.Fatal(err)
	}
	return object
}

func TestReplicationFinishingAfterAChangeIsDiscarded(t *testing.T) {
	for _, change := range []string{"overwrite", "delete"} {
		t.Run(change, func(t *testing.T) {
			svc, dataDir, hooked := newHookedService(t, replicated("second")...)
			putString(t, svc, "images", "k", "old-bytes")
			hooked.afterPut = func() {
				if change == "delete" {
					if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
						t.Error(err)
					}
					return
				}
				putString(t, svc, "images", "k", "new-bytes")
			}
			_ = svc.RunObjectReplication(t.Context(), "images", "k", "second")
			replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", "k")
			if err != nil {
				t.Fatal(err)
			}
			for _, replica := range replicas {
				if replica.Status == replicaStatusSucceeded {
					t.Errorf("stale replica was recorded as succeeded: %+v", replica)
				}
			}
			if change == "delete" && len(replicas) != 0 {
				t.Errorf("deleted object has replicas again: %+v", replicas)
			}
			if files := providerFiles(t, dataDir, "second"); len(files) != 0 {
				t.Errorf("stale replica blob was left behind: %q", files)
			}
			if used := usedBytes(t, svc, "second"); used != 0 {
				t.Errorf("second used_bytes = %d, want 0", used)
			}
			if change == "overwrite" {
				removePrimaryBlob(t, svc, "images", "k")
				if body, _, err := svc.GetObject(t.Context(), "images", "k"); err == nil {
					data, _ := io.ReadAll(body)
					_ = body.Close()
					t.Errorf("failover served %q for the new generation", data)
				}
			}
		})
	}
}

// repairFixture returns an object on the hooked provider with a replica on the
// plain local provider.
func repairFixture(t *testing.T) (*Service, string, *hookedAdapter) {
	t.Helper()
	svc, dataDir, hooked := newHookedService(t)
	object := putString(t, svc, "images", "k", "original")
	if err := svc.migrateObjectToProvider(t.Context(), object, "second", domain.MigrationModeMove); err != nil {
		t.Fatal(err)
	}
	if err := svc.migrateObjectToProvider(t.Context(), mustObject(t, svc, "images", "k"), "local", domain.MigrationModeCopy); err != nil {
		t.Fatal(err)
	}
	return svc, dataDir, hooked
}

func TestRepairFinishingAfterAChangeIsDiscarded(t *testing.T) {
	for _, change := range []string{"overwrite", "delete"} {
		t.Run(change, func(t *testing.T) {
			svc, _, hooked := repairFixture(t)
			removePrimaryBlob(t, svc, "images", "k")
			hooked.afterPut = func() {
				if change == "delete" {
					if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
						t.Error(err)
					}
					return
				}
				putString(t, svc, "images", "k", "newer-bytes")
			}
			if result, err := svc.RepairObject(t.Context(), "images", "k"); err == nil {
				t.Errorf("RepairObject() = %+v, want a superseded error", result)
			}
			if change == "delete" {
				if object, err := svc.Store.GetObject(t.Context(), "images", "k"); err == nil {
					t.Errorf("repair resurrected %+v", object)
				}
				return
			}
			assertContent(t, svc, "images", "k", "newer-bytes")
		})
	}
}

func TestRepairVerifiesTheReplicaBeforeUsingIt(t *testing.T) {
	svc, dataDir, _ := repairFixture(t)
	removePrimaryBlob(t, svc, "images", "k")
	replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", "k")
	if err != nil || len(replicas) != 1 {
		t.Fatalf("replicas=%+v err=%v", replicas, err)
	}
	account, err := svc.Store.GetProvider(t.Context(), "local")
	if err != nil {
		t.Fatal(err)
	}
	record := objectRecordForReplica(mustObject(t, svc, "images", "k"), replicas[0])
	local := provider.NewLocalAdapter(dataDir)
	// Same size, different bytes.
	if err := local.Delete(t.Context(), account, record); err != nil {
		t.Fatal(err)
	}
	if _, err := local.Put(t.Context(), account, domain.PutObjectInput{Bucket: record.Bucket, Key: record.Key, RemoteKey: record.RemoteKey}, strings.NewReader("XXXXXXXX")); err != nil {
		t.Fatal(err)
	}
	// The overwrite above must land where the replica row points.
	if body, _, err := local.Get(t.Context(), account, record); err != nil {
		t.Fatal(err)
	} else {
		_ = body.Close()
	}
	before := mustObject(t, svc, "images", "k")
	if result, err := svc.RepairObject(t.Context(), "images", "k"); err == nil {
		t.Errorf("RepairObject() = %+v from a corrupt replica, want error", result)
	}
	if after := mustObject(t, svc, "images", "k"); after.RemoteKey != before.RemoteKey {
		t.Errorf("index repointed to a corrupt copy: %+v", after)
	}
	if files := providerFiles(t, dataDir, "second"); len(files) != 0 {
		t.Errorf("corrupt bytes were written to the primary: %q", files)
	}
}

func TestRepairDoesNotTreatAFailedHeadAsCorruption(t *testing.T) {
	svc, _, hooked := repairFixture(t)
	hooked.headErr = &provider.Error{Op: "head", Kind: provider.FailureThrottled, StatusCode: 429, Err: errors.New("slow down")}
	before := mustObject(t, svc, "images", "k")
	if result, err := svc.RepairObject(t.Context(), "images", "k"); err == nil {
		t.Errorf("RepairObject() = %+v, want the Head error", result)
	}
	if after := mustObject(t, svc, "images", "k"); after.RemoteKey != before.RemoteKey {
		t.Errorf("a throttled Head rewrote the primary: %+v", after)
	}
}

func TestMoveVerifiesTheTargetBeforeDeletingTheSource(t *testing.T) {
	svc, dataDir, hooked := newHookedService(t)
	object := putString(t, svc, "images", "k", "precious")
	hooked.corrupt = true
	if err := svc.migrateObjectToProvider(t.Context(), object, "second", domain.MigrationModeMove); err == nil {
		t.Error("moving through a corrupting provider must fail")
	}
	assertContent(t, svc, "images", "k", "precious")
	if files := providerFiles(t, dataDir, "second"); len(files) != 0 {
		t.Errorf("corrupt target blob was left behind: %q", files)
	}
	if used := usedBytes(t, svc, "second"); used != 0 {
		t.Errorf("target used_bytes = %d, want 0", used)
	}
}

func TestSuspendingVersioningPreservesStoredVersions(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	setVersioning := func(enabled bool) {
		t.Helper()
		if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "images", VersioningEnabled: enabled}); err != nil {
			t.Fatal(err)
		}
	}
	putString(t, svc, "images", "k", "null-version")
	setVersioning(true)
	second := putString(t, svc, "images", "k", "version-two")
	third := putString(t, svc, "images", "k", "version-three")
	setVersioning(false)
	putString(t, svc, "images", "k", "suspended-one")
	putString(t, svc, "images", "k", "suspended-two")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	drainCleanups(t, svc)
	// As in S3, the suspended writes and the delete replaced the "null" version.
	if _, _, err := svc.GetObjectVersion(t.Context(), "images", "k", "null"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetObjectVersion(null) error = %v, want ErrNotFound", err)
	}
	for id, want := range map[string]string{second.VersionID: "version-two", third.VersionID: "version-three"} {
		body, _, err := svc.GetObjectVersion(t.Context(), "images", "k", id)
		if err != nil {
			t.Errorf("GetObjectVersion(%s) error = %v", id, err)
			continue
		}
		data, _ := io.ReadAll(body)
		_ = body.Close()
		if string(data) != want {
			t.Errorf("version %s = %q, want %q", id, data, want)
		}
	}
}

func TestLifecycleTerminatesWhenProviderDeletesKeepFailing(t *testing.T) {
	account := localProviderConfig("second", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	hooked := &hookedAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), deleteErr: errors.New("provider refuses deletes")}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(hooked)))
	past := time.Now().UTC().Add(-time.Hour)
	for i := range 120 {
		record := domain.ObjectRecord{Bucket: "images", Key: fmt.Sprintf("k%03d", i), ProviderAccountID: "second", RemoteBucket: "storage", RemoteKey: fmt.Sprintf("k%03d", i), Size: 1}
		storetest.AddTrash(t, svc.Store, domain.TrashRecord{ID: fmt.Sprintf("trash-%03d", i), Object: record, DeletedAt: past, PurgeAfter: past})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	result, err := svc.RunLifecycleOnce(ctx, time.Now().UTC())
	if err != nil || ctx.Err() != nil {
		t.Fatalf("lifecycle did not terminate: result=%+v err=%v", result, err)
	}
	if result.PurgedTrash+result.Failures != 120 {
		t.Errorf("result = %+v, want every item handled exactly once", result)
	}
}
