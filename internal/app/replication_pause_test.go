package app

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

// rejectingAdapter refuses the uploads of the logical keys it was told to, and
// reports the configured health.
type rejectingAdapter struct {
	*provider.LocalAdapter
	mu      sync.Mutex
	rejects func(providerID, key string) error
	health  string
	puts    []string
}

func (a *rejectingAdapter) set(health string, rejects func(string, string) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.health, a.rejects, a.puts = health, rejects, nil
}

func (a *rejectingAdapter) attempted() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.puts)
}

func (a *rejectingAdapter) refusal(providerID, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.puts = append(a.puts, providerID+"/"+key)
	if a.rejects == nil {
		return nil
	}
	return a.rejects(providerID, key)
}

func (a *rejectingAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	if err := a.refusal(account.ID, input.Key); err != nil {
		return domain.StoredObject{}, err
	}
	return a.LocalAdapter.Put(ctx, account, input, body)
}

func (a *rejectingAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload provider.PreparedUpload) (domain.StoredObject, error) {
	return a.Put(ctx, account, input, upload.File)
}

func (a *rejectingAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	health := a.LocalAdapter.Health(ctx, account)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.health != "" {
		health.Status, health.Message = a.health, "injected health"
	}
	return health
}

func newRejectingService(t *testing.T) (*Service, *rejectingAdapter) {
	t.Helper()
	primary, replica := localProviderConfig("primary", 1), localProviderConfig("replica", 100)
	primary.Kind, replica.Kind = string(hookedKind), string(hookedKind)
	svc, dataDir := newBlobTestService(t, []config.ProviderConfig{primary, replica}, config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"replica"}})
	adapter := &rejectingAdapter{LocalAdapter: provider.NewLocalAdapter(dataDir)}
	svc.Providers = provider.NewRegistry(provider.Entry(hookedKind, provider.Adapter(adapter)))
	return svc, adapter
}

func refuse(kind provider.FailureKind, keyPrefix string) func(string, string) error {
	return func(providerID, key string) error {
		if providerID != "replica" || !strings.HasPrefix(key, keyPrefix) {
			return nil
		}
		return &provider.Error{Op: "put", Kind: kind, StatusCode: 403, Err: errors.New("rejected")}
	}
}

func replicaOf(t *testing.T, svc *Service, key string) domain.ObjectReplica {
	t.Helper()
	return replicaRow(t, svc, key)
}

// attempt runs the replica of key as a worker that just claimed it does. earlier
// is the number of attempts before this one.
func attempt(t *testing.T, svc *Service, key string, earlier int) error {
	t.Helper()
	execSQL(t, svc.Config.Server.DataDir, `UPDATE object_replicas SET status = 'running', next_attempt_at = '', attempts = `+strconv.Itoa(earlier+1)+` WHERE key = '`+key+`'`)
	return svc.RunObjectReplication(t.Context(), "images", key, "replica")
}

func providerStatus(t *testing.T, svc *Service) string {
	t.Helper()
	return mustAccount(t, svc, "replica").AvailabilityStatus
}

// An object the target always rejects, such as one under a denied prefix, says
// nothing about the target: neither one such row nor many may pause it.
func TestPoisonReplicasNeverPauseAHealthyTarget(t *testing.T) {
	for _, kind := range []provider.FailureKind{provider.FailureCredentials, provider.FailureUnavailable} {
		t.Run(string(kind), func(t *testing.T) {
			svc, adapter := newRejectingService(t)
			keys := []string{"denied-a", "denied-b", "denied-c", "allowed"}
			for _, key := range keys {
				putString(t, svc, "images", key, key)
			}
			adapter.set("", refuse(kind, "denied-"))
			for _, earlier := range []int{0, 1, 5, 40} {
				for _, key := range keys[:3] {
					if err := attempt(t, svc, key, earlier); err == nil {
						t.Fatalf("%s succeeded", key)
					}
					if status := providerStatus(t, svc); status != "" {
						t.Fatalf("%s after %d attempts paused the target: %s", key, earlier, status)
					}
				}
			}
			if err := attempt(t, svc, "allowed", 0); err != nil || replicaOf(t, svc, "allowed").Status != replicaStatusSucceeded {
				t.Errorf("a healthy copy failed: %v", err)
			}
		})
	}
}

// A probe that confirms the failure keeps protecting writes from an outage,
// however old the failing row is.
func TestAReplicaWriteFailurePausesATargetThatFailsItsHealthProbe(t *testing.T) {
	for _, kind := range []provider.FailureKind{provider.FailureCredentials, provider.FailureUnavailable} {
		t.Run(string(kind), func(t *testing.T) {
			svc, adapter := newRejectingService(t)
			putString(t, svc, "images", "k", "content")
			adapter.set(domain.ProviderHealthUnhealthy, refuse(kind, ""))
			if err := attempt(t, svc, "k", 20); err == nil {
				t.Fatal("succeeded")
			}
			account := mustAccount(t, svc, "replica")
			if account.AvailabilityStatus != string(kind) || !account.UnavailableUntil.After(time.Now()) {
				t.Errorf("target = %q until %v, want a timed %s pause", account.AvailabilityStatus, account.UnavailableUntil, kind)
			}
		})
	}
}

// Throttling and quota refusals are not visible to a health probe, so only young
// rows may pause the target for them.
func TestOnlyYoungReplicasPauseATargetThatThrottlesOrIsFull(t *testing.T) {
	for _, kind := range []provider.FailureKind{provider.FailureThrottled, provider.FailureQuota} {
		for _, tt := range []struct {
			name      string
			earlier   int
			wantPause string
		}{
			{name: "before the warning threshold", earlier: replicaWarningAttempts - 2, wantPause: string(kind)},
			{name: "from the warning threshold on", earlier: replicaWarningAttempts - 1},
		} {
			t.Run(string(kind)+" "+tt.name, func(t *testing.T) {
				svc, adapter := newRejectingService(t)
				putString(t, svc, "images", "k", "content")
				adapter.set("", refuse(kind, ""))
				if err := attempt(t, svc, "k", tt.earlier); err == nil {
					t.Fatal("succeeded")
				}
				if status := providerStatus(t, svc); status != tt.wantPause {
					t.Errorf("target status = %q, want %q", status, tt.wantPause)
				}
			})
		}
	}
}

// Waiting for a target is not a failed attempt, and one claim defers every due
// copy of that target at once.
func TestWorkForABlockedTargetIsDeferredWithoutAnAttempt(t *testing.T) {
	for _, tt := range []struct {
		name       string
		block      func(*testing.T, *Service)
		wantDelay  time.Duration
		wantReason string
	}{
		{name: "disabled", wantDelay: replicaDisabledDeferral, wantReason: "disabled", block: func(t *testing.T, svc *Service) {
			execSQL(t, svc.Config.Server.DataDir, `UPDATE provider_accounts SET enabled = 0 WHERE id = 'replica'`)
		}},
		{name: "paused until a deadline", wantDelay: 2 * time.Minute, wantReason: "paused", block: func(t *testing.T, svc *Service) { markUnavailable(t, svc, "replica", time.Now().Add(2*time.Minute)) }},
		{name: "paused far ahead", wantDelay: replicaPausedDeferral, wantReason: "paused", block: func(t *testing.T, svc *Service) { markUnavailable(t, svc, "replica", time.Now().Add(48*time.Hour)) }},
		{name: "out of quota", wantDelay: replicaPausedDeferral, wantReason: "paused", block: func(t *testing.T, svc *Service) {
			if err := svc.Store.MarkProviderUnavailable(t.Context(), "replica", "quota", "full", time.Time{}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newRejectingService(t)
			for _, key := range []string{"a", "b", "c"} {
				putString(t, svc, "images", key, key)
			}
			execSQL(t, svc.Config.Server.DataDir, `UPDATE object_replicas SET attempts = 3 WHERE key = 'c'`)
			tt.block(t, svc)
			adapter.set("", nil)
			claimed, ok, err := svc.Store.ClaimNextObjectReplica(t.Context())
			if err != nil || !ok {
				t.Fatalf("claim = %t, %v", ok, err)
			}
			started := time.Now()
			if err := svc.RunObjectReplication(t.Context(), claimed.Bucket, claimed.Key, claimed.ProviderAccountID); err != nil {
				t.Fatalf("deferral reported %v", err)
			}
			for key, attempts := range map[string]int{"a": 0, "b": 0, "c": 3} {
				row := replicaOf(t, svc, key)
				if row.Status != replicaStatusPending || row.Attempts != attempts || !row.FailedSince.IsZero() {
					t.Errorf("%s = %+v, want pending, %d attempts and no failure", key, row, attempts)
				}
				if !strings.Contains(row.Error, tt.wantReason) || strings.Contains(row.Error, "insufficient quota") {
					t.Errorf("%s: error = %q, want it to say %q", key, row.Error, tt.wantReason)
				}
				if delay := row.NextAttemptAt.Sub(started); delay < tt.wantDelay-5*time.Second || delay > tt.wantDelay+time.Minute {
					t.Errorf("%s: deferred by %v, want %v", key, delay, tt.wantDelay)
				}
			}
			if next, ok, err := svc.Store.ClaimNextObjectReplica(t.Context()); err != nil || ok {
				t.Errorf("claim after the deferral = %+v, %t, %v", next, ok, err)
			}
			if puts := adapter.attempted(); len(puts) != 0 {
				t.Errorf("uploads = %q", puts)
			}
			if alerts := replicaAlerts(t, svc, ""); len(alerts) != 0 {
				t.Errorf("alerts = %+v", alerts)
			}
		})
	}
}

func TestSavingAnEnabledProviderWakesItsDeferredReplicas(t *testing.T) {
	for _, tt := range []struct {
		name   string
		enable func(*testing.T, *Service)
	}{
		{name: "admin", enable: func(t *testing.T, svc *Service) {
			account := mustAccount(t, svc, "replica")
			account.Enabled = true
			if err := svc.UpsertProviderFromAdmin(t.Context(), account, ""); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "configuration at startup", enable: func(t *testing.T, svc *Service) {
			if err := svc.Bootstrap(t.Context(), svc.Config); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := newRejectingService(t)
			putString(t, svc, "images", "k", "content")
			execSQL(t, svc.Config.Server.DataDir, `UPDATE provider_accounts SET enabled = 0 WHERE id = 'replica'`)
			if err := attempt(t, svc, "k", 0); err != nil {
				t.Fatal(err)
			}
			select {
			case <-svc.replicationWake:
			default:
			}
			tt.enable(t, svc)
			if len(svc.replicationWake) != 1 {
				t.Error("the replication worker was not woken")
			}
			if claimed, ok, err := svc.Store.ClaimNextObjectReplica(t.Context()); err != nil || !ok || claimed.Key != "k" {
				t.Errorf("claim = %+v, %t, %v, want the woken row", claimed, ok, err)
			}
		})
	}
}

// The provider may be enabled while a worker that read it as disabled is still
// deferring its copies. They must not stay deferred.
func TestADeferralThatRacesWithReenablingWakesTheReplicas(t *testing.T) {
	svc, _ := newRejectingService(t)
	putString(t, svc, "images", "k", "content")
	stale := mustAccount(t, svc, "replica")
	stale.Enabled = false
	if err := svc.deferReplicas(t.Context(), replicaOf(t, svc, "k"), stale); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := svc.Store.ClaimNextObjectReplica(t.Context()); err != nil || !ok {
		t.Errorf("claim = %t, %v, want the row due again", ok, err)
	}
}

// failingReplica leaves the replica of key failing with an open alert.
func failingReplica(t *testing.T, svc *Service, adapter *rejectingAdapter, key string) {
	t.Helper()
	adapter.set("", refuse(provider.FailurePermanent, ""))
	if err := attempt(t, svc, key, replicaWarningAttempts-1); err == nil {
		t.Fatal("succeeded")
	}
	if alerts := replicaAlerts(t, svc, domain.AlertStatusOpen); len(alerts) != 1 {
		t.Fatalf("open alerts = %+v", alerts)
	}
	adapter.set("", nil)
}

func TestAReplicaAlertIsResolvedWithItsRow(t *testing.T) {
	for _, tt := range []struct {
		name   string
		remove func(*testing.T, *Service)
	}{
		{name: "object deleted", remove: func(t *testing.T, svc *Service) {
			if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "overwrite dropping the target", remove: func(t *testing.T, svc *Service) {
			if err := svc.ModifyBucket(t.Context(), "images", func(bucket *domain.Bucket) {
				bucket.ReplicationProviderIDs = nil
				bucket.ReplicationEnabled = false
			}); err != nil {
				t.Fatal(err)
			}
			putString(t, svc, "images", "k", "replaced")
		}},
		{name: "overwrite keeping the target", remove: func(t *testing.T, svc *Service) { putString(t, svc, "images", "k", "replaced") }},
		{name: "replica removed", remove: func(t *testing.T, svc *Service) {
			if err := svc.removeObjectReplica(t.Context(), "images", "k", "replica"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "copy succeeded", remove: func(t *testing.T, svc *Service) {
			if err := attempt(t, svc, "k", replicaWarningAttempts); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newRejectingService(t)
			putString(t, svc, "images", "k", "content")
			failingReplica(t, svc, adapter, "k")
			tt.remove(t, svc)
			if alerts := replicaAlerts(t, svc, domain.AlertStatusOpen); len(alerts) != 0 {
				t.Errorf("open alerts = %+v", alerts)
			}
		})
	}
}

// A copy that never failed has no alert, so its success writes none. An alert
// planted under its key shows whether the table was written.
func TestACopyThatNeverFailedDoesNotWriteAlerts(t *testing.T) {
	svc, _ := newRejectingService(t)
	putString(t, svc, "images", "k", "content")
	if err := svc.Store.UpsertAlert(t.Context(), domain.Alert{ID: "planted", DedupeKey: domain.ReplicaAlertKey("images", "k", "replica"), Type: domain.AlertTypeReplicaFailed, Severity: domain.AlertSeverityWarning, Message: "planted"}); err != nil {
		t.Fatal(err)
	}
	if err := attempt(t, svc, "k", 0); err != nil {
		t.Fatal(err)
	}
	if alerts := replicaAlerts(t, svc, domain.AlertStatusOpen); len(alerts) != 1 {
		t.Errorf("open alerts = %+v, want the planted one untouched", alerts)
	}
}
