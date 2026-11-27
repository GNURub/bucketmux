package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/gnurub/bucketmux/internal/store/storetest"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

// execSQL runs a statement over a second connection, to inject database faults.
func execSQL(t *testing.T, dataDir, statement string) {
	t.Helper()
	db, err := sql.Open("turso", filepath.Join(dataDir, "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(t.Context(), statement); err != nil {
		t.Fatalf("exec %q: %v", statement, err)
	}
}

func pendingCleanups(t *testing.T, svc *Service) []domain.BlobCleanup {
	t.Helper()
	jobs, err := svc.Store.ListBlobCleanups(t.Context(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func TestIndexWriteFailureIsAtomicAndReclaimsTheNewBlob(t *testing.T) {
	for _, tt := range []struct{ name, trigger string }{
		{name: "current object row", trigger: `BEFORE UPDATE ON objects`},
		// Fails after the current row was swapped: everything must roll back.
		{name: "attributes row", trigger: `BEFORE INSERT ON object_attributes`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newBlobTestService(t, nil)
			committed := putString(t, svc, "images", "k", "committed")
			execSQL(t, dataDir, `CREATE TRIGGER refuse `+tt.trigger+` BEGIN SELECT RAISE(ABORT, 'index write refused'); END`)
			_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k", Metadata: map[string]string{"a": "b"}}, strings.NewReader("replacement"))
			if err == nil || !strings.Contains(err.Error(), "index write refused") {
				t.Fatalf("PutObject() error = %v", err)
			}
			execSQL(t, dataDir, `DROP TRIGGER refuse`)
			assertContent(t, svc, "images", "k", "committed")
			if current := mustObject(t, svc, "images", "k"); current.Generation != committed.Generation || current.RemoteKey != committed.RemoteKey {
				t.Errorf("current = %+v, want the committed generation", current)
			}
			if files := providerFiles(t, dataDir, "local"); !slices.Equal(files, []string{"committed"}) {
				t.Errorf("files = %q", files)
			}
			if used := usedBytes(t, svc, "local"); used != int64(len("committed")) {
				t.Errorf("used_bytes = %d", used)
			}
			if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
				t.Errorf("cleanups = %+v", jobs)
			}
		})
	}
}

func TestFailedPhysicalDeletesAreRetriedAndReleaseQuotaOnce(t *testing.T) {
	account := localProviderConfig("second", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	hooked := &hookedAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(hooked)))
	putString(t, svc, "images", "k", "doomed")
	hooked.deleteErr = errors.New("provider is down")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatalf("DeleteObject() error = %v", err)
	}
	later := time.Now().Add(2 * time.Hour)
	for range blobCleanupAlertAt + 1 {
		if err := svc.RunDueBlobCleanups(t.Context(), later); err == nil {
			t.Fatal("RunDueBlobCleanups() error = nil while deletes fail")
		}
	}
	jobs := pendingCleanups(t, svc)
	if len(jobs) != 1 || !strings.Contains(jobs[0].LastError, "provider is down") {
		t.Fatalf("cleanups = %+v", jobs)
	}
	if used := usedBytes(t, svc, "second"); used != int64(len("doomed")) {
		t.Errorf("used_bytes = %d, the blob still occupies the provider", used)
	}
	if alerts, err := svc.Store.ListAlerts(t.Context(), domain.AlertStatusOpen, 10); err != nil || len(alerts) != 1 || alerts[0].Type != domain.AlertTypeBlobCleanupFailed {
		t.Errorf("alerts = %+v err=%v", alerts, err)
	}
	hooked.deleteErr = nil
	if err := svc.RunDueBlobCleanups(t.Context(), later); err != nil {
		t.Fatal(err)
	}
	if err := svc.RunDueBlobCleanups(t.Context(), later); err != nil {
		t.Fatal(err)
	}
	if files := providerFiles(t, dataDir, "second"); len(files) != 0 {
		t.Errorf("files = %q", files)
	}
	if used := usedBytes(t, svc, "second"); used != 0 {
		t.Errorf("used_bytes = %d", used)
	}
	if alerts, err := svc.Store.ListAlerts(t.Context(), domain.AlertStatusOpen, 10); err != nil || len(alerts) != 0 {
		t.Errorf("alerts = %+v err=%v", alerts, err)
	}
}

func TestAbandonedUploadsAreReclaimedAndCannotBeIndexedLate(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	putString(t, svc, "images", "kept", "kept")
	account, err := svc.Store.GetProvider(t.Context(), "local")
	if err != nil {
		t.Fatal(err)
	}
	// A crash between the upload and the index commit leaves only the intent.
	stored, intent, err := svc.writeBlob(t.Context(), account, domain.PutObjectInput{Bucket: "images", Key: "crashed"}, func(input domain.PutObjectInput) (domain.StoredObject, error) {
		return svc.putOnProvider(t.Context(), account, input, strings.NewReader("orphan"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != 2 {
		t.Fatalf("an upload still within its time limit was reclaimed: %q", files)
	}
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(blobIntentTTL+time.Minute)); err != nil {
		t.Fatal(err)
	}
	if files := providerFiles(t, dataDir, "local"); !slices.Equal(files, []string{"kept"}) {
		t.Errorf("files = %q", files)
	}
	late := domain.ObjectRecord{Bucket: "images", Key: "crashed", ProviderAccountID: "local", RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Generation: newGeneration()}
	if err := svc.applyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "crashed", Next: &late, IntentID: intent.ID}); !errors.Is(err, store.ErrBlobIntentLost) {
		t.Errorf("late index commit error = %v, want ErrBlobIntentLost", err)
	}
}

func TestConcurrentWritersAcrossInstancesLeaveExactlyOneBlob(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	putString(t, svc, "images", "k", "seed")
	arrived := &sync.WaitGroup{}
	arrived.Add(2)
	registry := provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(barrierAdapter{Adapter: provider.NewLocalAdapter(dataDir), arrived: arrived})))
	svc.Providers = registry
	// A second Service value shares no in-process lock with the first.
	other := &Service{Store: svc.Store, Secrets: svc.Secrets, Providers: registry, Router: svc.Router, Config: svc.Config}
	var wait sync.WaitGroup
	errs := make([]error, 2)
	for i, instance := range []*Service{svc, other} {
		wait.Go(func() {
			_, errs[i] = instance.PutObject(context.Background(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader(fmt.Sprintf("writer-%d", i)))
		})
	}
	wait.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("unconditional writes must both succeed: %v", err)
	}
	svc.Providers = provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(provider.NewLocalAdapter(dataDir))))
	drainCleanups(t, svc)
	files := providerFiles(t, dataDir, "local")
	if len(files) != 1 {
		t.Fatalf("files = %q, want only the winner", files)
	}
	assertContent(t, svc, "images", "k", files[0])
	if used := usedBytes(t, svc, "local"); used != int64(len(files[0])) {
		t.Errorf("used_bytes = %d", used)
	}
}

func TestParallelObjectChangesKeepTheIndexAndBlobsConsistent(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil, config.BucketConfig{Name: "images", TrashEnabled: new(true)})
	var wait sync.WaitGroup
	for worker := range 8 {
		wait.Go(func() {
			for round := range 6 {
				key := fmt.Sprintf("k%d", (worker+round)%3)
				if _, err := svc.PutObject(context.Background(), domain.PutObjectInput{Bucket: "images", Key: key}, strings.NewReader(fmt.Sprintf("%s-%d-%d", key, worker, round))); err != nil {
					t.Errorf("put: %v", err)
				}
				if round%3 == 2 {
					if err := svc.DeleteObject(context.Background(), "images", key); err != nil && !errors.Is(err, store.ErrNotFound) {
						t.Errorf("delete: %v", err)
					}
				}
			}
		})
	}
	wait.Wait()
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	objects, err := svc.Store.ListObjects(t.Context(), "images", "", 100)
	if err != nil {
		t.Fatal(err)
	}
	trash, err := svc.Store.ListTrashObjects(t.Context(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, entry := range trash {
		total += entry.Object.Size
	}
	for _, object := range objects {
		total += object.Size
		body, _, err := svc.GetObject(t.Context(), "images", object.Key)
		if err != nil {
			t.Fatalf("get %s: %v", object.Key, err)
		}
		data, _ := io.ReadAll(body)
		_ = body.Close()
		if !strings.HasPrefix(string(data), object.Key+"-") {
			t.Errorf("%s holds %q", object.Key, data)
		}
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != len(objects)+len(trash) {
		t.Errorf("%d files for %d objects and %d trash entries", len(files), len(objects), len(trash))
	}
	if used := usedBytes(t, svc, "local"); used != total {
		t.Errorf("used_bytes = %d, want %d", used, total)
	}
}

func TestInventorySkipsInternalAndReferencedBlobs(t *testing.T) {
	svc, _ := newBlobTestService(t, nil, config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{}}, config.BucketConfig{Name: "catalog"})
	putString(t, svc, "images", "photos/a.txt", "managed")
	run := func(bucket, mode, prefix string) domain.InventoryJob {
		t.Helper()
		job, err := svc.CreateInventoryJob(t.Context(), CreateInventoryJobInput{ProviderAccountID: "local", Bucket: bucket, Mode: mode, Prefix: prefix})
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.RunInventoryJob(t.Context(), job.ID); err != nil {
			t.Fatal(err)
		}
		job, err = svc.Store.GetInventoryJob(t.Context(), job.ID)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	for _, bucket := range []string{"images", "catalog"} {
		if job := run(bucket, domain.InventoryModeImport, ""); job.ImportedObjects != 0 || job.DiscoveredObjects != 0 {
			t.Errorf("import into %s = %+v, internal blobs are not objects", bucket, job)
		}
	}
	// A managed object whose key shares no prefix with its blob is not missing.
	for _, prefix := range []string{"", "photos/"} {
		if job := run("images", domain.InventoryModeReconcile, prefix); job.MissingObjects != 0 {
			t.Errorf("reconcile prefix %q = %+v", prefix, job)
		}
	}
	if used := usedBytes(t, svc, "local"); used != int64(len("managed")) {
		t.Errorf("used_bytes = %d", used)
	}
	quota, err := svc.ReconcileProviderQuota(t.Context(), "local")
	if err != nil || quota.Reliable && quota.Source == "remote-inventory" && quota.UsedBytes < int64(len("managed")) {
		t.Errorf("quota = %+v err=%v", quota, err)
	}
	if used := usedBytes(t, svc, "local"); used != int64(len("managed")) {
		t.Errorf("reconciled used_bytes = %d, blobs must still be counted", used)
	}
	removePrimaryBlob(t, svc, "images", "photos/a.txt")
	if job := run("images", domain.InventoryModeReconcile, ""); job.MissingObjects != 1 {
		t.Errorf("reconcile after loss = %+v", job)
	}
}

func TestLifecycleTerminatesWhenPurgingKeepsFailing(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	past := time.Now().UTC().Add(-48 * time.Hour)
	for i := range 230 {
		record := domain.ObjectRecord{Bucket: "images", Key: fmt.Sprintf("k%03d", i), ProviderAccountID: "local", RemoteBucket: "storage", RemoteKey: fmt.Sprintf("k%03d", i), Size: 1}
		// Equal timestamps exercise the id part of the page cursor.
		storetest.AddTrash(t, svc.Store, domain.TrashRecord{ID: fmt.Sprintf("trash-%03d", i), Object: record, DeletedAt: past, PurgeAfter: past})
	}
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	bucket.LifecycleRules = []domain.LifecycleRule{{ID: "purge", PurgeTrashAfterDays: 1, Enabled: true}}
	if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	// Only the last entry can be purged, behind two full pages of failures.
	execSQL(t, dataDir, `CREATE TRIGGER keep BEFORE DELETE ON trash_objects WHEN OLD.id <> 'trash-229' BEGIN SELECT RAISE(ABORT, 'purge refused'); END`)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	result, err := svc.RunLifecycleOnce(ctx, time.Now().UTC())
	if err != nil || ctx.Err() != nil {
		t.Fatalf("lifecycle did not terminate: result=%+v err=%v", result, err)
	}
	// The rule pass and the retention pass each visit every entry once.
	if result.PurgedTrash != 1 || result.Failures != 458 {
		t.Errorf("result = %+v", result)
	}
}
