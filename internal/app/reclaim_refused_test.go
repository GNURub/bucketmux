package app

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	placement "github.com/gnurub/bucketmux/internal/router"
)

// marginPair returns two equally preferred providers whose quota margin the
// router ignores: it approves writes that the reservation refuses.
func marginPair(kind domain.ProviderKind) []config.ProviderConfig {
	pair := []config.ProviderConfig{localProviderConfig("a", 1), localProviderConfig("b", 1)}
	for i := range pair {
		pair[i].Kind, pair[i].CapacityBytes = string(kind), 100
		pair[i].Settings["quota_margin_bytes"] = "10"
	}
	return pair
}

// fillPair leaves 80 deleted but unreclaimed bytes on a and 85 bytes in use on b.
func fillPair(t *testing.T, svc *Service) {
	t.Helper()
	first := putString(t, svc, "images", "first", strings.Repeat("x", 80))
	keep := putString(t, svc, "images", "keep", strings.Repeat("y", 85))
	if first.ProviderAccountID != "a" || keep.ProviderAccountID != "b" {
		t.Fatalf("seeds placed on %s and %s", first.ProviderAccountID, keep.ProviderAccountID)
	}
	deleteKey(t, svc, "first")
}

const twelve = "abcdefghijkl"

func TestAProviderSkippedWithoutWaitingIsReconsidered(t *testing.T) {
	svc, _ := newBlobTestService(t, marginPair(domain.ProviderKindLocal))
	fillPair(t, svc)
	got := timedPut(t.Context(), svc, "second", twelve)
	if got.err != nil || got.object.ProviderAccountID != "a" {
		t.Fatalf("PutObject() = %s, %v", got.object.ProviderAccountID, got.err)
	}
	if used := usedBytes(t, svc, "a"); used != 12 {
		t.Errorf("used_bytes = %d, want 12", used)
	}
	usedBytes(t, svc, "b") // no reservation may be left behind
}

// staleLister hides reservations, as a snapshot taken before concurrent writes
// reserved their bytes would.
type staleLister struct{ lister placement.ProviderLister }

func (l staleLister) ListProviders(ctx context.Context, enabledOnly bool) ([]domain.ProviderAccount, error) {
	accounts, err := l.lister.ListProviders(ctx, enabledOnly)
	for i := range accounts {
		accounts[i].ReservedBytes = 0
	}
	return accounts, err
}

func TestAReservationLostToAConcurrentWriteIsReconsidered(t *testing.T) {
	a, b := localProviderConfig("a", 1), localProviderConfig("b", 1)
	a.CapacityBytes, b.CapacityBytes = 100, 100
	svc, _ := newBlobTestService(t, []config.ProviderConfig{a, b})
	putString(t, svc, "images", "first", strings.Repeat("x", 70))
	putString(t, svc, "images", "keep", strings.Repeat("y", 80))
	deleteKey(t, svc, "first")
	for id, size := range map[string]int64{"a": 25, "b": 15} {
		reservation := domain.ProviderReservation{ID: "concurrent-" + id, ProviderAccountID: id, Bytes: size}
		if ok, err := svc.Store.ReserveProviderCapacity(t.Context(), reservation, 0, 0, time.Now().UTC().Format("2006-01")); err != nil || !ok {
			t.Fatalf("ReserveProviderCapacity(%s) = %v, %v", id, ok, err)
		}
	}
	svc.Router = placement.NewPlacementRouter(staleLister{svc.Store})
	got := timedPut(t.Context(), svc, "second", twelve)
	if got.err != nil || got.object.ProviderAccountID != "a" {
		t.Fatalf("PutObject() = %s, %v", got.object.ProviderAccountID, got.err)
	}
}

func TestReconsideringRefusedProvidersTerminates(t *testing.T) {
	svc, _ := newBlobTestService(t, marginPair(domain.ProviderKindLocal))
	putString(t, svc, "images", "first", strings.Repeat("x", 85))
	putString(t, svc, "images", "keep", strings.Repeat("y", 85))
	svc.reclaimWaitFor = 30 * time.Second
	got := timedPut(t.Context(), svc, "second", twelve)
	if !errors.Is(got.err, placement.ErrNoProviderAvailable) || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
	usedBytes(t, svc, "a")
	usedBytes(t, svc, "b")
}

func hangingPair(t *testing.T) (*Service, *hangingDeleteAdapter) {
	t.Helper()
	svc, adapter := newHangingService(t, "a", marginPair(hookedKind)...)
	fillPair(t, svc)
	return svc, adapter
}

func TestReconsideringRefusedProvidersHasOneBoundedWait(t *testing.T) {
	svc, _ := hangingPair(t)
	svc.reclaimWaitFor = 400 * time.Millisecond
	got := timedPut(t.Context(), svc, "second", twelve)
	if !errors.Is(got.err, placement.ErrNoProviderAvailable) || got.elapsed < 300*time.Millisecond || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
}

func TestReconsideringRefusedProvidersHonoursCancellation(t *testing.T) {
	svc, adapter := hangingPair(t)
	svc.reclaimWaitFor = 30 * time.Second
	ctx, abort := context.WithCancel(t.Context())
	defer abort()
	go func() {
		select {
		case <-adapter.started:
			abort()
		case <-ctx.Done():
		}
	}()
	got := timedPut(ctx, svc, "second", twelve)
	if !errors.Is(got.err, context.Canceled) || got.elapsed > 3*time.Second {
		t.Fatalf("PutObject() error = %v after %s", got.err, got.elapsed)
	}
}

// failingLateAdapter fails its deletes once released.
type failingLateAdapter struct {
	*provider.LocalAdapter
	started, release chan struct{}
	failure          error
}

func (a *failingLateAdapter) Delete(context.Context, domain.ProviderAccount, domain.ObjectRecord) error {
	a.started <- struct{}{}
	<-a.release
	return a.failure
}

func TestACanceledCleanupRunStillReportsRealFailures(t *testing.T) {
	for _, tt := range []struct {
		name     string
		failure  error
		reported bool
	}{
		{name: "provider error", failure: errors.New("provider refused the delete"), reported: true},
		{name: "cancellation only", failure: context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, dataDir := newBlobTestService(t, []config.ProviderConfig{hookedProvider("failing", 1, 1<<20)})
			adapter := &failingLateAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir), started: make(chan struct{}, 1), release: make(chan struct{}), failure: tt.failure}
			svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
			putString(t, svc, "images", "first", "12345678")
			deleteKey(t, svc, "first")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ran := make(chan struct{}, 1)
			svc.startCleanupRun(ctx, "failing", ran)
			<-adapter.started
			cancel()
			close(adapter.release)
			select {
			case <-ran:
			case <-time.After(5 * time.Second):
				t.Fatal("the cleanup run did not end")
			}
			svc.workerState.mu.RLock()
			failures, last := svc.workerState.failures[blobCleanupWorkerName], svc.workerState.lastError[blobCleanupWorkerName]
			svc.workerState.mu.RUnlock()
			if !tt.reported && failures != 0 {
				t.Fatalf("cancellation was reported: %q", last)
			}
			if tt.reported && (failures == 0 || !strings.Contains(last, tt.failure.Error()) || strings.Contains(last, context.Canceled.Error())) {
				t.Fatalf("failures = %d, last error = %q", failures, last)
			}
		})
	}
}

// Only a full fallback wait shows that a provider is stalled.
func TestALeftoverWaitDoesNotMarkAProviderStalled(t *testing.T) {
	svc, _ := newHangingService(t, "a", hookedProvider("a", 1, 10))
	putString(t, svc, "images", "first", "12345678")
	deleteKey(t, svc, "first")
	svc.reclaimFallbackWaitFor = 500 * time.Millisecond
	waited := &reclaimBudget{spent: 499 * time.Millisecond}
	if err := svc.reclaimCapacity(t.Context(), waited, reclaimBeforeSpillOver, []string{"a"}, func() (bool, error) { return false, nil }); err != nil {
		t.Fatal(err)
	}
	if _, stalled := svc.cleanupStalled.Load("a"); stalled {
		t.Fatal("a 1ms wait marked the provider stalled")
	}
}
