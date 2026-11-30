package app

import (
	"context"
	"errors"
	"fmt"
	"io"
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

// writeTransactions returns how many write transactions run starts. Workers are
// stopped in test services, so nothing else writes.
func writeTransactions(svc *Service, run func()) uint64 {
	before := svc.Store.WriteTransactions()
	run()
	return svc.Store.WriteTransactions() - before
}

func reservedBytes(t *testing.T, svc *Service, id string) int64 {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return account.ReservedBytes
}

func drainCleanups(t *testing.T, svc *Service) {
	t.Helper()
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
}

// Every write transaction costs durable latency on the request path, so the
// hot paths have a fixed budget: PUT records the intent with the capacity
// reservation and commits quota with the index change, and DELETE only commits
// the index change.
func TestObjectHotPathsStayWithinTheirWriteTransactionBudget(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	putString(t, svc, "images", "seed", "seed")
	for _, tt := range []struct {
		name string
		want uint64
		run  func()
	}{
		{name: "put new key", want: 2, run: func() { putString(t, svc, "images", "k", "first") }},
		{name: "overwrite", want: 2, run: func() { putString(t, svc, "images", "k", "second") }},
		{name: "delete", want: 1, run: func() {
			if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		if got := writeTransactions(svc, tt.run); got != tt.want {
			t.Errorf("%s: %d write transactions, want %d", tt.name, got, tt.want)
		}
	}
}

// Every statement is a round trip on the request path, so the basic bucket has
// a fixed budget that features which are off must not change. Only statements
// run for the context of the request are counted, which excludes workers.
func TestObjectRequestsStayWithinTheirStatementBudget(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	putString(t, svc, "images", "seed", "seed")
	put := func(content string) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := svc.PutObject(ctx, domain.PutObjectInput{Bucket: "images", Key: "k", Size: int64(len(content))}, strings.NewReader(content))
			return err
		}
	}
	for _, tt := range []struct {
		name string
		want uint64
		run  func(context.Context) error
	}{
		{name: "put new key", want: 16, run: put("first")},
		{name: "overwrite", want: 21, run: put("second")},
		{name: "get", want: 2, run: func(ctx context.Context) error {
			body, _, err := svc.GetObject(ctx, "images", "k")
			if err != nil {
				return err
			}
			return body.Close()
		}},
		{name: "head", want: 2, run: func(ctx context.Context) error {
			_, err := svc.HeadObject(ctx, "images", "k")
			return err
		}},
		{name: "delete", want: 12, run: func(ctx context.Context) error { return svc.DeleteObject(ctx, "images", "k") }},
	} {
		ctx, counter := store.WithStatementCounter(t.Context())
		if err := tt.run(ctx); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if got := counter.Statements(); got != tt.want {
			t.Errorf("%s: %d statements, want %d", tt.name, got, tt.want)
		}
	}
}

func TestDueCleanupsAreClaimedAndCompletedInBatches(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		putString(t, svc, "images", key, key)
		if err := svc.DeleteObject(t.Context(), "images", key); err != nil {
			t.Fatal(err)
		}
	}
	if jobs := pendingCleanups(t, svc); len(jobs) != 5 {
		t.Fatalf("pending cleanups = %d, want 5", len(jobs))
	}
	if got := writeTransactions(svc, func() { drainCleanups(t, svc) }); got != 2 {
		t.Errorf("draining 5 cleanups took %d write transactions, want one claim and one completion", got)
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != 0 {
		t.Errorf("files = %q", files)
	}
	if used := usedBytes(t, svc, "local"); used != 0 {
		t.Errorf("used_bytes = %d", used)
	}
}

func TestDeleteLeavesPhysicalCleanupToTheDurableOutbox(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	putString(t, svc, "images", "k", "doomed")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	jobs := pendingCleanups(t, svc)
	if len(jobs) != 1 || jobs[0].Status != domain.BlobCleanupPending {
		t.Fatalf("cleanups = %+v, want one pending", jobs)
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != 1 || usedBytes(t, svc, "local") != 6 {
		t.Fatalf("files = %q used = %d, the request must not delete the blob itself", files, usedBytes(t, svc, "local"))
	}
	drainCleanups(t, svc)
	if files := providerFiles(t, dataDir, "local"); len(files) != 0 || usedBytes(t, svc, "local") != 0 || len(pendingCleanups(t, svc)) != 0 {
		t.Errorf("files = %q used = %d cleanups = %+v", files, usedBytes(t, svc, "local"), pendingCleanups(t, svc))
	}
}

func TestDeleteWakesTheCleanupWorker(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	// The poll interval is far beyond the deadline: only a wake-up can pass.
	svc.blobCleanupEvery = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.StartBlobCleanupWorker(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	putString(t, svc, "images", "k", "doomed")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(pendingCleanups(t, svc)) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the cleanup worker was not woken")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != 0 {
		t.Errorf("files = %q", files)
	}
}

// gatedDeleteAdapter blocks deletes until released.
type gatedDeleteAdapter struct {
	*provider.LocalAdapter
	started, release chan struct{}
}

func (a *gatedDeleteAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	select {
	case a.started <- struct{}{}:
	default:
	}
	select {
	case <-a.release:
	case <-time.After(15 * time.Second):
		return errors.New("the test never released the delete")
	}
	return a.LocalAdapter.Delete(ctx, account, obj)
}

func TestDrainingWaitsForTheBatchTheWorkerIsRunning(t *testing.T) {
	account := localProviderConfig("gated", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	gated := &gatedDeleteAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), started: make(chan struct{}, 1), release: make(chan struct{})}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(gated)))
	svc.blobCleanupEvery = time.Hour
	putString(t, svc, "images", "k", "doomed")
	returned := make(chan error, 1)
	go func() { returned <- svc.DeleteObject(context.Background(), "images", "k") }()
	select {
	case err := <-returned:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(gated.release)
		t.Fatalf("the delete waited for the physical cleanup, then returned %v", <-returned)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.StartBlobCleanupWorker(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case <-gated.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the worker did not start the cleanup")
	}
	drained := make(chan error, 1)
	go func() { drained <- svc.RunDueBlobCleanups(context.Background(), time.Now()) }()
	select {
	case err := <-drained:
		t.Fatalf("RunDueBlobCleanups() returned while a batch was running: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(gated.release)
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
	if used := usedBytes(t, svc, "gated"); used != 0 {
		t.Errorf("used_bytes = %d after draining", used)
	}
}

func TestCapacityOfPendingCleanupsIsReclaimedBeforeAProviderIsRejected(t *testing.T) {
	small := localProviderConfig("small", 1)
	small.CapacityBytes = 10
	for _, tt := range []struct {
		name      string
		providers []config.ProviderConfig
	}{
		{name: "only provider", providers: []config.ProviderConfig{small}},
		{name: "no spill over to a lower priority", providers: []config.ProviderConfig{small, localProviderConfig("spare", 2)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newBlobTestService(t, tt.providers)
			putString(t, svc, "images", "first", "12345678")
			if err := svc.DeleteObject(t.Context(), "images", "first"); err != nil {
				t.Fatal(err)
			}
			second := putString(t, svc, "images", "second", "abcdefgh")
			if second.ProviderAccountID != "small" {
				t.Errorf("placed on %s, want small", second.ProviderAccountID)
			}
			if files := providerFiles(t, dataDir, "small"); !slices.Equal(files, []string{"abcdefgh"}) || usedBytes(t, svc, "small") != 8 || reservedBytes(t, svc, "small") != 0 {
				t.Errorf("files = %q used = %d reserved = %d", files, usedBytes(t, svc, "small"), reservedBytes(t, svc, "small"))
			}
		})
	}
}

func TestProviderCanBeDeletedRightAfterItWasEmptied(t *testing.T) {
	svc, dataDir := newBlobTestService(t, nil)
	putString(t, svc, "images", "k", "doomed")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	// Pending cleanups never block the bucket.
	if err := svc.DeleteBucket(t.Context(), "images"); err != nil {
		t.Fatalf("DeleteBucket() error = %v", err)
	}
	if err := svc.DeleteProvider(t.Context(), "local"); err != nil {
		t.Fatalf("DeleteProvider() error = %v", err)
	}
	if files := providerFiles(t, dataDir, "local"); len(files) != 0 {
		t.Errorf("files = %q", files)
	}
}

// interceptingAdapter runs before and after hooks around a local upload.
type interceptingAdapter struct {
	*provider.LocalAdapter
	beforePut func(domain.PutObjectInput)
}

func (a *interceptingAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	if hook := a.beforePut; hook != nil {
		a.beforePut = nil
		hook(input)
	}
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *interceptingAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func newInterceptedService(t *testing.T) (*Service, string, *interceptingAdapter) {
	t.Helper()
	account := localProviderConfig("intercepted", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	adapter := &interceptingAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	return svc, dataDir, adapter
}

func TestADurableIntentExistsBeforeBytesAreUploaded(t *testing.T) {
	svc, _, adapter := newInterceptedService(t)
	var seen []domain.BlobCleanup
	var remoteKey string
	adapter.beforePut = func(input domain.PutObjectInput) {
		remoteKey = input.RemoteKey
		seen = pendingCleanups(t, svc)
	}
	putString(t, svc, "images", "k", "content")
	if len(seen) != 1 || seen[0].Status != domain.BlobCleanupIntent || seen[0].RemoteKey != remoteKey || !seen[0].NextAttemptAt.After(time.Now().Add(blobIntentTTL-time.Hour)) {
		t.Errorf("intents during the upload = %+v, key %q", seen, remoteKey)
	}
	if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
		t.Errorf("the commit must consume the intent: %+v", jobs)
	}
}

// The cleanup of an expired intent may run before the blob exists. The commit
// must then fail, and the blob that appears later must still be reclaimed.
func TestAnIntentLostDuringTheUploadFailsTheCommitAndReclaimsTheBlob(t *testing.T) {
	svc, dataDir, adapter := newInterceptedService(t)
	putString(t, svc, "images", "k", "committed")
	adapter.beforePut = func(domain.PutObjectInput) {
		if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(blobIntentTTL+time.Minute)); err != nil {
			t.Error(err)
		}
	}
	_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("replacement"))
	if !errors.Is(err, store.ErrBlobIntentLost) {
		t.Fatalf("PutObject() error = %v, want ErrBlobIntentLost", err)
	}
	drainCleanups(t, svc)
	assertContent(t, svc, "images", "k", "committed")
	if files := providerFiles(t, dataDir, "intercepted"); !slices.Equal(files, []string{"committed"}) {
		t.Errorf("files = %q", files)
	}
	if used, reserved := usedBytes(t, svc, "intercepted"), reservedBytes(t, svc, "intercepted"); used != 9 || reserved != 0 {
		t.Errorf("used = %d reserved = %d", used, reserved)
	}
	if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
		t.Errorf("cleanups = %+v", jobs)
	}
}

// A writer that learns of a lost intent only when it gives the blob up must
// still schedule its deletion.
func TestDiscardingABlobWithALostIntentStillReclaimsIt(t *testing.T) {
	svc, dataDir, adapter := newInterceptedService(t)
	account, err := svc.Store.GetProvider(t.Context(), "intercepted")
	if err != nil {
		t.Fatal(err)
	}
	adapter.beforePut = func(domain.PutObjectInput) {
		if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(blobIntentTTL+time.Minute)); err != nil {
			t.Error(err)
		}
	}
	_, intent, err := svc.writeBlob(t.Context(), account, domain.PutObjectInput{Bucket: "images", Key: "copy"}, func(input domain.PutObjectInput) (domain.StoredObject, error) {
		return svc.putOnProvider(t.Context(), account, input, strings.NewReader("orphan"))
	})
	if err == nil {
		svc.discardBlob(t.Context(), intent)
	}
	drainCleanups(t, svc)
	if files := providerFiles(t, dataDir, "intercepted"); len(files) != 0 {
		t.Errorf("files = %q, want the orphan reclaimed", files)
	}
}

// A process that dies after the upload and before the commit leaves the intent
// and the reservation, and both are recovered.
func TestACrashBetweenUploadAndCommitIsReclaimed(t *testing.T) {
	svc, dataDir, adapter := newInterceptedService(t)
	crashed := make(chan struct{})
	adapter.beforePut = func(input domain.PutObjectInput) {
		if _, err := adapter.LocalAdapter.Put(t.Context(), mustAccount(t, svc, "intercepted"), input, strings.NewReader("orphan")); err != nil {
			t.Error(err)
		}
		close(crashed)
		panic("crash")
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k", Size: 6}, strings.NewReader("orphan"))
	}()
	<-crashed
	if _, err := svc.Store.RecoverExpiredProviderReservations(t.Context(), time.Now().Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now().Add(blobIntentTTL+time.Minute)); err != nil {
		t.Fatal(err)
	}
	if files := providerFiles(t, dataDir, "intercepted"); len(files) != 0 {
		t.Errorf("files = %q", files)
	}
	if used, reserved := usedBytes(t, svc, "intercepted"), reservedBytes(t, svc, "intercepted"); used != 0 || reserved != 0 {
		t.Errorf("used = %d reserved = %d", used, reserved)
	}
}

func mustAccount(t *testing.T, svc *Service, id string) domain.ProviderAccount {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return account
}

// parallelDeleteAdapter records how many deletes run at once.
type parallelDeleteAdapter struct {
	*provider.LocalAdapter
	mu            sync.Mutex
	running, peak int
	both          chan struct{}
}

func (a *parallelDeleteAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	a.mu.Lock()
	a.running++
	if a.running > a.peak {
		a.peak = a.running
		if a.peak == 2 {
			close(a.both)
		}
	}
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.running--
		a.mu.Unlock()
	}()
	select {
	case <-a.both:
	case <-time.After(5 * time.Second):
	}
	return a.LocalAdapter.Delete(ctx, account, obj)
}

// One slow remote delete must not limit the outbox to one delete at a time.
func TestACleanupBatchDeletesWithBoundedConcurrency(t *testing.T) {
	account := localProviderConfig("slow", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	slow := &parallelDeleteAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), both: make(chan struct{})}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(slow)))
	for i := range 3 * blobCleanupConcurrency {
		key := fmt.Sprintf("k%d", i)
		putString(t, svc, "images", key, key)
		if err := svc.DeleteObject(t.Context(), "images", key); err != nil {
			t.Fatal(err)
		}
	}
	drainCleanups(t, svc)
	if slow.peak < 2 || slow.peak > blobCleanupConcurrency {
		t.Errorf("peak concurrent deletes = %d, want between 2 and %d", slow.peak, blobCleanupConcurrency)
	}
	if files := providerFiles(t, dataDir, "slow"); len(files) != 0 || usedBytes(t, svc, "slow") != 0 {
		t.Errorf("files = %q used = %d", files, usedBytes(t, svc, "slow"))
	}
}

// Physical deletes that happened are recorded even when the drain is canceled,
// so their bytes are released without waiting for the lease to expire.
func TestFinishedCleanupsAreRecordedAfterTheContextEnds(t *testing.T) {
	account := localProviderConfig("canceling", 1)
	account.Kind = string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{account})
	hooked := &cancelingDeleteAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(hooked)))
	putString(t, svc, "images", "k", "doomed")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	hooked.cancel = cancel
	_ = svc.RunDueBlobCleanups(ctx, time.Now())
	if jobs := pendingCleanups(t, svc); len(jobs) != 0 || usedBytes(t, svc, "canceling") != 0 {
		t.Errorf("cleanups = %+v used = %d", jobs, usedBytes(t, svc, "canceling"))
	}
}

type cancelingDeleteAdapter struct {
	*provider.LocalAdapter
	cancel context.CancelFunc
}

func (a *cancelingDeleteAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	err := a.LocalAdapter.Delete(ctx, account, obj)
	a.cancel()
	return err
}

// The worker never waits for a drain while it holds the claim lease, and the
// drain wakes it again when it ends.
func TestAWakeUpDuringADrainIsNotLost(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	svc.blobCleanupEvery = time.Hour
	putString(t, svc, "images", "k", "doomed")
	unlock, err := svc.lockCleanups(t.Context(), "local")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.StartBlobCleanupWorker(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	// The worker consumes the wake-up of the delete while the gate is held.
	deadline := time.Now().Add(5 * time.Second)
	for len(svc.blobCleanupWake) != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	unlock()
	deadline = time.Now().Add(10 * time.Second)
	for len(pendingCleanups(t, svc)) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the wake-up was lost")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Cleanups that arrive close together must share their claim and completion:
// one pair of transactions per delete would cost as much as running inline.
func TestTheWorkerGathersCloseWakeUpsIntoOneBatch(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	svc.blobCleanupEvery = time.Hour
	// Long enough to hold every delete below, even under the race detector.
	svc.blobCleanupSettleFor = 2 * time.Second
	keys := []string{"a", "b", "c", "d", "e", "f"}
	for _, key := range keys {
		putString(t, svc, "images", key, key)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.StartBlobCleanupWorker(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	writes := writeTransactions(svc, func() {
		for _, key := range keys {
			if err := svc.DeleteObject(t.Context(), "images", key); err != nil {
				t.Fatal(err)
			}
			// Gives a worker that does not wait the chance to run each alone.
			time.Sleep(20 * time.Millisecond)
		}
		deadline := time.Now().Add(15 * time.Second)
		for len(pendingCleanups(t, svc)) != 0 {
			if time.Now().After(deadline) {
				t.Fatal("cleanups were not run")
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	if cleanupWrites := writes - uint64(len(keys)); cleanupWrites > 4 {
		t.Errorf("%d cleanup write transactions for %d deletes, want them batched", cleanupWrites, len(keys))
	}
}
