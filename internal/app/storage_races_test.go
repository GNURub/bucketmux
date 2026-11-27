package app

import (
	"context"
	"errors"
	"github.com/gnurub/bucketmux/internal/store/storetest"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

// raceAdapter is a local adapter that runs one-shot hooks to interleave work.
type raceAdapter struct {
	*provider.LocalAdapter
	beforePut, afterList func()
}

func fire(hook *func()) {
	if run := *hook; run != nil {
		*hook = nil
		run()
	}
}

func (a *raceAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	fire(&a.beforePut)
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *raceAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func (a *raceAdapter) ListObjects(ctx context.Context, account domain.ProviderAccount, bucket, prefix, token string, limit int) (domain.ProviderObjectPage, error) {
	page, err := a.LocalAdapter.ListObjects(ctx, account, bucket, prefix, token, limit)
	fire(&a.afterList)
	return page, err
}

func newRaceService(t *testing.T, buckets ...config.BucketConfig) (*Service, string, *raceAdapter) {
	t.Helper()
	svc, dataDir := newBlobTestService(t, nil, buckets...)
	adapter := &raceAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(adapter)))
	return svc, dataDir, adapter
}

func TestLifecycleKeepsAnObjectOverwrittenAfterListing(t *testing.T) {
	for name, versioned := range map[string]bool{"unversioned": false, "versioned": true} {
		t.Run(name, func(t *testing.T) {
			svc, dataDir, _ := newRaceService(t, config.BucketConfig{Name: "images", VersioningEnabled: &versioned, LifecycleRules: []config.LifecycleRuleConfig{{ID: "r", ExpireAfterDays: 1, Enabled: true}}})
			putString(t, svc, "images", "a", "old-a")
			putString(t, svc, "images", "b", "old-b")
			execSQL(t, dataDir, `UPDATE objects SET updated_at = '2000-01-01T00:00:00Z'`)
			now := time.Now().UTC()
			overwrite := func() { putString(t, svc, "images", "b", "FRESH") }
			if versioned {
				// A versioned expiry deletes no blob, so the overwrite is
				// injected between the listing and the delete.
				object := mustObject(t, svc, "images", "b")
				overwrite()
				if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "b", DeleteObjectOptions{Expected: &object, ModifiedBefore: now.Add(-24 * time.Hour)}); !errors.Is(err, ErrExpectationFailed) {
					t.Fatalf("expiry of a superseded object error = %v", err)
				}
				assertContent(t, svc, "images", "b", "FRESH")
				return
			}
			// After the expiry of "a" committed, "b" is still to be deleted.
			svc.afterObjectChange = func(change store.ObjectChange) {
				if change.Key == "a" {
					svc.afterObjectChange = nil
					overwrite()
				}
			}
			result, err := svc.RunLifecycleOnce(t.Context(), now)
			if err != nil || result.ExpiredObjects != 1 || result.Failures != 0 {
				t.Errorf("result=%+v err=%v, want one expiry and no failure", result, err)
			}
			assertContent(t, svc, "images", "b", "FRESH")
			if _, err := svc.Store.GetObject(t.Context(), "images", "a"); err == nil {
				t.Error("the expired object survived")
			}
		})
	}
}

// fakeS3 stores blobs by request path, so two endpoint spellings of one server
// name the same blob.
func fakeS3(t *testing.T) (*httptest.Server, func(path string) bool, map[string]string, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	blobs := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodDelete:
			delete(blobs, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case http.MethodGet, http.MethodHead:
			value, ok := blobs[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = io.WriteString(w, value)
		}
	}))
	t.Cleanup(server.Close)
	has := func(path string) bool {
		mu.Lock()
		defer mu.Unlock()
		_, ok := blobs[path]
		return ok
	}
	return server, has, blobs, &mu
}

func TestLegacyBlobSharedThroughEndpointAliasIsKept(t *testing.T) {
	server, has, blobs, mu := fakeS3(t)
	parsed, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	account := func(id, endpoint string) config.ProviderConfig {
		return config.ProviderConfig{ID: id, Name: id, Kind: string(domain.ProviderKindS3Compat), Endpoint: endpoint, Bucket: "rb", AccessKey: "a", SecretKey: "b", Priority: 1, Enabled: new(true)}
	}
	svc, _ := newBlobTestService(t, []config.ProviderConfig{account("one", server.URL), account("two", "http://localhost:"+parsed.Port())})
	mu.Lock()
	blobs["/rb/photo"], blobs["/rb/alone"] = "legacy", "alone"
	mu.Unlock()
	for _, row := range []domain.ObjectRecord{
		{Bucket: "images", Key: "photo", ProviderAccountID: "one", RemoteKey: "photo", Size: 6},
		{Bucket: "videos", Key: "photo", ProviderAccountID: "two", RemoteKey: "photo", Size: 6},
		{Bucket: "images", Key: "alone", ProviderAccountID: "one", RemoteKey: "alone", Size: 5},
	} {
		row.RemoteBucket = "rb"
		storetest.IndexObject(t, svc.Store, row)
	}
	for _, key := range []string{"photo", "alone"} {
		if err := svc.DeleteObject(t.Context(), "images", key); err != nil {
			t.Fatal(err)
		}
	}
	drainCleanups(t, svc)
	assertContent(t, svc, "videos", "photo", "legacy")
	if has("/rb/alone") {
		t.Error("an unshared legacy blob was not reclaimed")
	}
	// Once the last reference goes, the shared blob is reclaimed too.
	if err := svc.DeleteObject(t.Context(), "videos", "photo"); err != nil {
		t.Fatal(err)
	}
	drainCleanups(t, svc)
	if has("/rb/photo") {
		t.Error("the blob outlived its last reference")
	}
}

func runInventory(t *testing.T, svc *Service) (domain.InventoryJob, error) {
	t.Helper()
	job, err := svc.CreateInventoryJob(t.Context(), CreateInventoryJobInput{ProviderAccountID: "local", Bucket: "images", RemoteBucket: "images"})
	if err != nil {
		t.Fatal(err)
	}
	err = svc.RunInventoryJob(t.Context(), job.ID)
	job, getErr := svc.Store.GetInventoryJob(t.Context(), job.ID)
	if getErr != nil {
		t.Fatal(getErr)
	}
	return job, err
}

// putLegacyBlob writes a blob under the key layout of older releases.
func putLegacyBlob(t *testing.T, svc *Service, adapter *raceAdapter, key, content string) domain.StoredObject {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), "local")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := adapter.LocalAdapter.Put(t.Context(), account, domain.PutObjectInput{Bucket: "images", Key: key, RemoteKey: key}, strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func TestInventoryDoesNotResurrectABlobDeletedAfterListing(t *testing.T) {
	for name, reclaimed := range map[string]bool{"blob already reclaimed": true, "cleanup still pending": false} {
		t.Run(name, func(t *testing.T) { testInventoryDuringADelete(t, reclaimed) })
	}
}

func testInventoryDuringADelete(t *testing.T, reclaimed bool) {
	svc, _, adapter := newRaceService(t)
	stored := putLegacyBlob(t, svc, adapter, "photo", "legacy")
	storetest.IndexObject(t, svc.Store, domain.ObjectRecord{Bucket: "images", Key: "photo", ProviderAccountID: "local", RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Size: stored.Size})
	adapter.afterList = func() {
		if err := svc.DeleteObject(t.Context(), "images", "photo"); err != nil {
			t.Fatal(err)
		}
		if reclaimed {
			drainCleanups(t, svc)
		}
	}
	job, err := runInventory(t, svc)
	if err != nil || job.ImportedObjects != 0 {
		t.Fatalf("job=%+v err=%v", job, err)
	}
	if object, err := svc.Store.GetObject(t.Context(), "images", "photo"); err == nil {
		t.Fatalf("deleted object came back: %+v", object)
	}
	drainCleanups(t, svc)
	// A blob written again at the same place by someone else is imported by a
	// job that lists it after the deletion.
	putLegacyBlob(t, svc, adapter, "photo", "uploaded again")
	execSQL(t, svc.Config.Server.DataDir, `UPDATE blob_tombstones SET deleted_at = 0`)
	if job, err := runInventory(t, svc); err != nil || job.ImportedObjects != 1 {
		t.Fatalf("second job=%+v err=%v", job, err)
	}
	assertContent(t, svc, "images", "photo", "uploaded again")
}

func TestInventoryImportAndUsageAreAtomic(t *testing.T) {
	svc, dataDir, adapter := newRaceService(t)
	putLegacyBlob(t, svc, adapter, "photo", "legacy")
	execSQL(t, dataDir, `CREATE TRIGGER refuse BEFORE UPDATE OF used_bytes ON provider_accounts BEGIN SELECT RAISE(ABORT, 'accounting refused'); END`)
	if _, err := runInventory(t, svc); err == nil {
		t.Fatal("job succeeded although accounting failed")
	}
	if _, err := svc.Store.GetObject(t.Context(), "images", "photo"); err == nil {
		t.Error("object was indexed without its usage")
	}
	execSQL(t, dataDir, `DROP TRIGGER refuse`)
	if job, err := runInventory(t, svc); err != nil || job.ImportedObjects != 1 || usedBytes(t, svc, "local") != 6 {
		t.Fatalf("retry job=%+v err=%v used=%d", job, err, usedBytes(t, svc, "local"))
	}
}

func TestUploadOutlivingItsIntentLeavesNoOrphan(t *testing.T) {
	svc, dataDir, adapter := newRaceService(t)
	adapter.beforePut = func() {
		// The cleanup worker reclaims the intent before the blob exists.
		if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(25*time.Hour)); err != nil {
			t.Error(err)
		}
	}
	if _, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("slow-upload")); err == nil {
		t.Fatal("PutObject() succeeded without its intent")
	}
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if files, jobs, used := providerFiles(t, dataDir, "local"), pendingCleanups(t, svc), usedBytes(t, svc, "local"); len(files) != 0 || len(jobs) != 0 || used != 0 {
		t.Errorf("files=%q jobs=%+v used=%d, want nothing left", files, jobs, used)
	}
}

// A remote server may finish a PUT after the client gave up on it, and after
// the first cleanup already ran.
func TestAmbiguousRemotePutFailureIsCleanedUpTwice(t *testing.T) {
	for name, tt := range map[string]struct {
		err       error
		ambiguous bool
	}{
		"connection lost": {&provider.Error{Op: "put", Kind: provider.FailureUnavailable, Err: io.ErrUnexpectedEOF}, true},
		"gateway timeout": {&provider.Error{Op: "put", Kind: provider.FailureUnavailable, StatusCode: http.StatusGatewayTimeout, Err: io.ErrUnexpectedEOF}, true},
		"rejected":        {&provider.Error{Op: "put", Kind: provider.FailureCredentials, StatusCode: http.StatusForbidden, Err: io.ErrUnexpectedEOF}, false},
	} {
		t.Run(name, func(t *testing.T) {
			account := localProviderConfig("second", 1)
			account.Kind = string(hookedKind)
			svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
			remote := &failingPutAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), err: tt.err}
			svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(remote)))
			if _, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("late")); err == nil {
				t.Fatal("PutObject() error = nil")
			}
			if err := svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
				t.Fatal(err)
			}
			if !tt.ambiguous {
				if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
					t.Fatalf("jobs=%+v, want none after a definitive rejection", jobs)
				}
				return
			}
			remote.completeLate(t)
			if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(2*time.Hour)); err != nil {
				t.Fatal(err)
			}
			if files, jobs := providerFiles(t, dataDir, "second"), pendingCleanups(t, svc); len(files) != 0 || len(jobs) != 0 {
				t.Errorf("files=%q jobs=%+v, want the late blob reclaimed", files, jobs)
			}
		})
	}
}

type failingPutAdapter struct {
	*provider.LocalAdapter
	err     error
	account domain.ProviderAccount
	input   domain.PutObjectInput
}

func (a *failingPutAdapter) Put(_ context.Context, account domain.ProviderAccount, input domain.PutObjectInput, _ io.Reader) (domain.StoredObject, error) {
	a.account, a.input = account, input
	return domain.StoredObject{}, a.err
}

func (a *failingPutAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func (a *failingPutAdapter) completeLate(t *testing.T) {
	t.Helper()
	input := a.input
	input.Size, input.ChecksumSHA256 = 4, ""
	if _, err := a.LocalAdapter.Put(t.Context(), a.account, input, strings.NewReader("late")); err != nil {
		t.Fatal(err)
	}
}

func TestRunningUploadKeepsRenewingItsIntent(t *testing.T) {
	svc, _, adapter := newRaceService(t)
	svc.blobIntentRenewEvery = 5 * time.Millisecond
	adapter.beforePut = func() {
		first := pendingCleanups(t, svc)[0].NextAttemptAt
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if pendingCleanups(t, svc)[0].NextAttemptAt.After(first) {
				return
			}
		}
		t.Error("the intent of a running upload was not renewed")
	}
	putString(t, svc, "images", "k", "slow")
	assertContent(t, svc, "images", "k", "slow")
	if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
		t.Errorf("jobs=%+v", jobs)
	}
}
