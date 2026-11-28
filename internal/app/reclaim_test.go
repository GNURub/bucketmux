package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	placement "github.com/gnurub/bucketmux/internal/router"
)

// hangingDeleteAdapter hangs the deletes of one provider account until the test
// ends or the delete is canceled.
type hangingDeleteAdapter struct {
	*provider.LocalAdapter
	account string
	started chan struct{}
	release chan struct{}
}

func (a *hangingDeleteAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	if account.ID != a.account {
		return a.LocalAdapter.Delete(ctx, account, obj)
	}
	select {
	case a.started <- struct{}{}:
	default:
	}
	select {
	case <-a.release:
		return a.LocalAdapter.Delete(ctx, account, obj)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(8 * time.Second):
		return errors.New("the test never released the delete")
	}
}

func hookedProvider(id string, priority int, capacity int64) config.ProviderConfig {
	account := localProviderConfig(id, priority)
	account.Kind, account.CapacityBytes = string(hookedKind), capacity
	return account
}

func newHangingService(t *testing.T, hung string, providers ...config.ProviderConfig) (*Service, *hangingDeleteAdapter) {
	t.Helper()
	svc, dataDir := newBlobTestService(t, providers)
	adapter := &hangingDeleteAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), account: hung, started: make(chan struct{}, 1), release: make(chan struct{})}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	// Registered after the service cleanup, so it runs before Close.
	t.Cleanup(func() { close(adapter.release) })
	return svc, adapter
}

func deleteKey(t *testing.T, svc *Service, key string) {
	t.Helper()
	if err := svc.DeleteObject(t.Context(), "images", key); err != nil {
		t.Fatal(err)
	}
}

func startCleanupWorker(t *testing.T, svc *Service) {
	t.Helper()
	svc.blobCleanupEvery = time.Hour
	svc.blobCleanupSettleFor = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.StartBlobCleanupWorker(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func waitStarted(t *testing.T, adapter *hangingDeleteAdapter) {
	t.Helper()
	select {
	case <-adapter.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the hung delete did not start")
	}
}

type putOutcome struct {
	object  domain.ObjectRecord
	err     error
	elapsed time.Duration
}

func timedPut(ctx context.Context, svc *Service, key, content string) putOutcome {
	started := time.Now()
	object, err := svc.PutObject(ctx, domain.PutObjectInput{Bucket: "images", Key: key, Size: int64(len(content))}, strings.NewReader(content))
	return putOutcome{object: object, err: err, elapsed: time.Since(started)}
}

func TestAHungProviderDoesNotDelayCleanupsOfOtherProviders(t *testing.T) {
	svc, adapter := newHangingService(t, "hung", hookedProvider("hung", 1, 4), hookedProvider("healthy", 2, 1<<20))
	putString(t, svc, "images", "first", "aaaa")
	putString(t, svc, "images", "second", "bbbbbbbb")
	deleteKey(t, svc, "first")
	startCleanupWorker(t, svc)
	waitStarted(t, adapter)
	deleteKey(t, svc, "second")
	deadline := time.Now().Add(3 * time.Second)
	for usedBytes(t, svc, "healthy") != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the cleanup of a healthy provider waited for the hung one")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAReclaimIsNotStalledByAnotherProvidersBatch(t *testing.T) {
	svc, adapter := newHangingService(t, "hung", hookedProvider("hung", 1, 4), hookedProvider("healthy", 2, 10))
	putString(t, svc, "images", "first", "aaaa")
	putString(t, svc, "images", "second", "bbbbbbbb")
	deleteKey(t, svc, "first")
	startCleanupWorker(t, svc)
	// Only the wait for a write nobody else can take is stretched. The worker may
	// release the bytes of healthy before the write is placed; the write then
	// rightly gives the preferred provider its short chance before spilling over,
	// which must keep its own short bound.
	svc.reclaimWaitFor = 30 * time.Second
	waitStarted(t, adapter)
	deleteKey(t, svc, "second")
	// Needs the bytes that the cleanup of the healthy provider releases.
	got := timedPut(t.Context(), svc, "third", "cccccccc")
	if got.err != nil || got.object.ProviderAccountID != "healthy" || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() = %s, %v after %s", got.object.ProviderAccountID, got.err, got.elapsed)
	}
}

// A release is only visible as a change of the pending bytes when it happens
// between two reads of them. These interleavings hide it from that comparison
// while the hung provider keeps its bytes pending.
func TestAReclaimSeesBytesReleasedOutsideItsComparison(t *testing.T) {
	releaseHealthy := func(t *testing.T, svc *Service) {
		if err := svc.drainBlobCleanups(t.Context(), time.Now().UTC(), "healthy"); err != nil {
			t.Error(err)
		}
	}
	for _, tt := range []struct {
		name string
		// whileWaiting runs act once the baseline was taken and checked, and
		// otherwise before it is read.
		whileWaiting bool
		act          func(*testing.T, *Service)
	}{
		{name: "released before the baseline", act: releaseHealthy},
		{name: "released while another provider queues as many bytes", whileWaiting: true, act: func(t *testing.T, svc *Service) {
			releaseHealthy(t, svc)
			deleteKey(t, svc, "later")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newHangingService(t, "hung", hookedProvider("hung", 1, 12), hookedProvider("healthy", 2, 10))
			putString(t, svc, "images", "first", "aaaa")
			putString(t, svc, "images", "later", "llllllll")
			if second := putString(t, svc, "images", "second", "bbbbbbbb"); second.ProviderAccountID != "healthy" {
				t.Fatalf("second placed on %s", second.ProviderAccountID)
			}
			deleteKey(t, svc, "first")
			// No cleanup worker runs, so the test alone decides when healthy is
			// drained. This run holds the turn of the hung provider.
			ran := make(chan struct{}, 1)
			svc.startCleanupRun(t.Context(), "hung", ran)
			waitStarted(t, adapter)
			deleteKey(t, svc, "second")
			// Only the PUT below, on this goroutine, calls the hook.
			acted, waitedAnyway := false, false
			svc.onReclaimBaseline = func(waiting bool) {
				// What was released before the baseline needs no wait at all.
				waitedAnyway = waitedAnyway || waiting && !tt.whileWaiting
				if waiting == tt.whileWaiting && !acted {
					acted = true
					tt.act(t, svc)
				}
			}
			svc.reclaimWaitFor, svc.reclaimFallbackWaitFor = 30*time.Second, 30*time.Second
			got := timedPut(t.Context(), svc, "third", "cccccccc")
			if !acted {
				t.Fatal("the write did not reclaim")
			}
			if waitedAnyway {
				t.Error("the write waited for bytes that were already released")
			}
			if got.err != nil || got.object.ProviderAccountID != "healthy" || got.elapsed > 3*time.Second {
				t.Fatalf("PutObject() = %s, %v after %s", got.object.ProviderAccountID, got.err, got.elapsed)
			}
		})
	}
}

func TestAReclaimHasOneBoundedDeadline(t *testing.T) {
	svc, _ := newHangingService(t, "hung", hookedProvider("hung", 1, 10))
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	svc.reclaimWaitFor = 300 * time.Millisecond
	got := timedPut(t.Context(), svc, "second", "abcdefgh")
	if !errors.Is(got.err, placement.ErrNoProviderAvailable) || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
	// A second write waits for the batch that still runs, within its own bound.
	got = timedPut(t.Context(), svc, "third", "abcdefgh")
	if !errors.Is(got.err, placement.ErrNoProviderAvailable) || got.elapsed > 3*time.Second {
		t.Fatalf("second PutObject() error = %v after %s", got.err, got.elapsed)
	}
}

func TestAReclaimHonoursRequestCancellation(t *testing.T) {
	svc, adapter := newHangingService(t, "hung", hookedProvider("hung", 1, 10))
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	svc.reclaimWaitFor = 30 * time.Second
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-adapter.started
		cancel()
	}()
	got := timedPut(ctx, svc, "second", "abcdefgh")
	if !errors.Is(got.err, context.Canceled) || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
}

func TestAWriteNeverWaitsWhenAnEqualProviderCanTakeIt(t *testing.T) {
	small, spare := hookedProvider("small", 1, 10), hookedProvider("spare", 1, 9)
	svc, _ := newHangingService(t, "small", small, spare)
	// The larger provider ranks first among equals.
	if first := putString(t, svc, "images", "first", "12345678"); first.ProviderAccountID != "small" {
		t.Fatalf("seed placed on %s", first.ProviderAccountID)
	}
	deleteKey(t, svc, "first")
	svc.reclaimWaitFor, svc.reclaimFallbackWaitFor = 30*time.Second, 30*time.Second
	got := timedPut(t.Context(), svc, "second", "abcdefgh")
	if got.err != nil || got.object.ProviderAccountID != "spare" || got.elapsed > 2*time.Second {
		t.Fatalf("PutObject() = %s, %v after %s", got.object.ProviderAccountID, got.err, got.elapsed)
	}
}

// A lower priority is only used once the preferred provider had a short chance
// to release its bytes, and a provider that did not use it is not waited for
// again.
func TestAHungPreferredProviderDelaysSpillOverOnlyOnce(t *testing.T) {
	svc, _ := newHangingService(t, "small", hookedProvider("small", 1, 10), hookedProvider("spare", 2, 1<<20))
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	svc.reclaimWaitFor, svc.reclaimFallbackWaitFor = 30*time.Second, 500*time.Millisecond
	got := timedPut(t.Context(), svc, "second", "abcdefgh")
	if got.err != nil || got.object.ProviderAccountID != "spare" || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() = %s, %v after %s", got.object.ProviderAccountID, got.err, got.elapsed)
	}
	got = timedPut(t.Context(), svc, "third", "abcdefgh")
	if got.err != nil || got.object.ProviderAccountID != "spare" || got.elapsed >= 500*time.Millisecond {
		t.Fatalf("second PutObject() = %s, %v after %s", got.object.ProviderAccountID, got.err, got.elapsed)
	}
}

// claimElsewhere claims the only pending cleanup as another replica would.
func claimElsewhere(t *testing.T, svc *Service) domain.BlobCleanup {
	t.Helper()
	jobs := pendingCleanups(t, svc)
	if len(jobs) != 1 {
		t.Fatalf("cleanups = %+v", jobs)
	}
	claimed, ok, err := svc.Store.ClaimBlobCleanup(t.Context(), jobs[0], time.Now().UTC().Add(blobCleanupLease))
	if err != nil || !ok {
		t.Fatalf("ClaimBlobCleanup() = %v, %v", ok, err)
	}
	return claimed
}

func TestAWriteWaitsForCleanupsClaimedElsewhere(t *testing.T) {
	small := localProviderConfig("small", 1)
	small.CapacityBytes = 10
	svc, _ := newBlobTestService(t, []config.ProviderConfig{small})
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	claimed := claimElsewhere(t, svc)
	svc.reclaimWaitFor = 10 * time.Second
	finished := make(chan error, 1)
	go func() {
		time.Sleep(400 * time.Millisecond)
		if _, err := svc.deleteUnreferencedBlob(context.Background(), claimed); err != nil {
			finished <- err
			return
		}
		finished <- svc.Store.CompleteBlobCleanup(context.Background(), claimed, true)
	}()
	got := timedPut(t.Context(), svc, "second", "abcdefgh")
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if got.err != nil || got.elapsed > 5*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
	if used := usedBytes(t, svc, "small"); used != 8 {
		t.Errorf("used_bytes = %d, want 8: bytes must be released exactly once", used)
	}
}

// A replica that died keeps its claim until the lease ends.
func TestAWriteGivesUpOnACleanupThatStaysClaimed(t *testing.T) {
	small := localProviderConfig("small", 1)
	small.CapacityBytes = 10
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{small})
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	claimElsewhere(t, svc)
	svc.reclaimWaitFor = 400 * time.Millisecond
	got := timedPut(t.Context(), svc, "second", "abcdefgh")
	if !errors.Is(got.err, placement.ErrNoProviderAvailable) || got.elapsed < 300*time.Millisecond || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
	if files := providerFiles(t, dataDir, "small"); len(files) != 1 {
		t.Errorf("files = %q, a claimed cleanup belongs to its claimer", files)
	}
}

func TestReclaimFindsCleanupsBehindALargeBacklogOfAnotherProvider(t *testing.T) {
	small := localProviderConfig("small", 1)
	small.CapacityBytes = 10
	for name, act := range map[string]func(*testing.T, *Service){
		"write": func(t *testing.T, svc *Service) { putString(t, svc, "images", "second", "abcdefgh") },
		"delete provider": func(t *testing.T, svc *Service) {
			if err := svc.DeleteBucket(t.Context(), "images"); err != nil {
				t.Fatal(err)
			}
			if err := svc.DeleteProvider(t.Context(), "small"); err != nil {
				t.Fatalf("DeleteProvider() error = %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, []config.ProviderConfig{small}, config.BucketConfig{Name: "images"})
			past := time.Now().UTC().Add(-time.Hour)
			for i := range blobCleanupDrainLimit + 5 {
				job := domain.BlobCleanup{ID: fmt.Sprintf("backlog-%04d", i), ProviderAccountID: "other", Bucket: "elsewhere", Key: "k", RemoteBucket: "r", RemoteKey: fmt.Sprintf("backlog/%d", i), NextAttemptAt: past}
				if err := svc.Store.ScheduleBlobCleanup(t.Context(), job); err != nil {
					t.Fatal(err)
				}
			}
			putString(t, svc, "images", "first", "12345678")
			deleteKey(t, svc, "first")
			act(t, svc)
		})
	}
}

// movingAdapter stores a blob somewhere else than it was asked to.
type movingAdapter struct {
	*provider.LocalAdapter
	moved atomic.Bool
}

func (a *movingAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	input.RemoteKey += "-elsewhere"
	a.moved.Store(true)
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *movingAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func TestAMovedBlobIsReclaimedWhenItsLocationCannotBeRecorded(t *testing.T) {
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{hookedProvider("moving", 1, 1<<20)})
	adapter := &movingAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	execSQL(t, dataDir, `CREATE TRIGGER refuse BEFORE UPDATE OF remote_key ON blob_cleanups BEGIN SELECT RAISE(ABORT, 'location refused'); END`)
	_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("moved"))
	if err == nil || !strings.Contains(err.Error(), "location refused") || !adapter.moved.Load() {
		t.Fatalf("PutObject() error = %v", err)
	}
	execSQL(t, dataDir, `DROP TRIGGER refuse`)
	drainCleanups(t, svc)
	if files := providerFiles(t, dataDir, "moving"); len(files) != 0 {
		t.Errorf("files = %q, the moved blob leaked", files)
	}
	if used := usedBytes(t, svc, "moving"); used != 0 {
		t.Errorf("used_bytes = %d", used)
	}
	if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
		t.Errorf("cleanups = %+v", jobs)
	}
}
