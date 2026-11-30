package app

import (
	"fmt"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

func replicaRow(t *testing.T, svc *Service, key string) domain.ObjectReplica {
	t.Helper()
	replicas, err := svc.Store.ListObjectReplicas(t.Context(), "images", key)
	if err != nil || len(replicas) != 1 {
		t.Fatalf("replicas = %+v, %v", replicas, err)
	}
	return replicas[0]
}

// runDueReplica makes the retry of the only replica due, claims it and runs it,
// as the worker does. It returns the row it leaves and the error of the run.
func runDueReplica(t *testing.T, svc *Service, key string) (domain.ObjectReplica, error) {
	t.Helper()
	execSQL(t, svc.Config.Server.DataDir, `UPDATE object_replicas SET next_attempt_at = '' WHERE status = 'pending'`)
	claimed, ok, err := svc.Store.ClaimNextObjectReplica(t.Context())
	if err != nil || !ok {
		t.Fatalf("claim = %t, %v, replica = %+v", ok, err, replicaRow(t, svc, key))
	}
	runErr := svc.RunObjectReplication(t.Context(), claimed.Bucket, claimed.Key, claimed.ProviderAccountID)
	return replicaRow(t, svc, key), runErr
}

func setReplicaAttempts(t *testing.T, svc *Service, attempts int) {
	t.Helper()
	execSQL(t, svc.Config.Server.DataDir, fmt.Sprintf(`UPDATE object_replicas SET attempts = %d`, attempts))
}

// assertPendingRetry checks that the replica waits for delay from a failure that
// happened since started.
func assertPendingRetry(t *testing.T, replica domain.ObjectReplica, started time.Time, delay time.Duration) {
	t.Helper()
	if replica.Status != replicaStatusPending || replica.Error == "" {
		t.Errorf("replica = %+v, want pending with its error", replica)
	}
	if replica.NextAttemptAt.Before(started.Add(delay)) || replica.NextAttemptAt.After(time.Now().Add(delay)) {
		t.Errorf("next attempt in %v, want %v", replica.NextAttemptAt.Sub(started), delay)
	}
}

func replicaAlerts(t *testing.T, svc *Service, status string) []domain.Alert {
	t.Helper()
	alerts, err := svc.Store.ListAlerts(t.Context(), status, 100)
	if err != nil {
		t.Fatal(err)
	}
	var out []domain.Alert
	for _, alert := range alerts {
		if alert.Type == domain.AlertTypeReplicaFailed {
			out = append(out, alert)
		}
	}
	return out
}

func assertObjectReplicaStatus(t *testing.T, svc *Service, key, want string) {
	t.Helper()
	object, err := svc.Store.GetObject(t.Context(), "images", key)
	if err != nil || object.ReplicaStatus != want {
		t.Errorf("object replica status = %q, %v, want %q", object.ReplicaStatus, err, want)
	}
}

func TestReplicationNeverGivesUpAndEscalatesItsAlert(t *testing.T) {
	svc, adapter := newFailoverService(t, config.BucketConfig{})
	putString(t, svc, "images", "k", "content")
	adapter.reset("primary")

	for _, tt := range []struct {
		attempts     int
		delay        time.Duration
		wantSeverity string
	}{
		{attempts: 1, delay: 2 * time.Second},
		{attempts: 4, delay: 16 * time.Second},
		{attempts: 5, delay: 32 * time.Second, wantSeverity: domain.AlertSeverityWarning},
		{attempts: 6, delay: 64 * time.Second, wantSeverity: domain.AlertSeverityWarning},
		{attempts: 11, delay: 2048 * time.Second, wantSeverity: domain.AlertSeverityWarning},
		{attempts: 12, delay: time.Hour, wantSeverity: domain.AlertSeverityWarning},
		{attempts: 64, delay: time.Hour, wantSeverity: domain.AlertSeverityWarning},
		{attempts: 1 << 30, delay: time.Hour, wantSeverity: domain.AlertSeverityWarning},
	} {
		setReplicaAttempts(t, svc, tt.attempts-1)
		started := time.Now()
		replica, err := runDueReplica(t, svc, "k")
		if err == nil {
			t.Fatalf("attempt %d: succeeded", tt.attempts)
		}
		assertPendingRetry(t, replica, started, tt.delay)
		alerts := replicaAlerts(t, svc, domain.AlertStatusOpen)
		switch {
		case tt.wantSeverity == "" && len(alerts) != 0:
			t.Errorf("attempt %d: alerts = %+v, want none", tt.attempts, alerts)
		case tt.wantSeverity != "" && (len(alerts) != 1 || alerts[0].Severity != tt.wantSeverity):
			t.Errorf("attempt %d: alerts = %+v, want one %s", tt.attempts, alerts, tt.wantSeverity)
		}
		assertObjectReplicaStatus(t, svc, "k", "pending")
	}

	// A day of failures makes it critical, in the same alert, and rarer.
	execSQL(t, svc.Config.Server.DataDir, fmt.Sprintf(`UPDATE object_replicas SET failed_since = '%s'`, time.Now().UTC().Add(-25*time.Hour).Format(time.RFC3339Nano)))
	started := time.Now()
	stale, err := runDueReplica(t, svc, "k")
	if err == nil {
		t.Fatal("succeeded")
	}
	assertPendingRetry(t, stale, started, 6*time.Hour)
	if alerts := replicaAlerts(t, svc, ""); len(alerts) != 1 || alerts[0].Severity != domain.AlertSeverityCritical || alerts[0].Status != domain.AlertStatusOpen {
		t.Errorf("alerts = %+v, want one open critical", alerts)
	}

	adapter.reset()
	replica, err := runDueReplica(t, svc, "k")
	if err != nil || replica.Status != replicaStatusSucceeded {
		t.Fatalf("replica = %+v, %v", replica, err)
	}
	assertObjectReplicaStatus(t, svc, "k", "completed")
	if alerts := replicaAlerts(t, svc, domain.AlertStatusOpen); len(alerts) != 0 {
		t.Errorf("alerts after the success = %+v", alerts)
	}
}

func TestReplicationWaitsForADisabledOrUnavailableTarget(t *testing.T) {
	for _, tt := range []struct {
		name            string
		disable, enable func(*testing.T, *Service)
	}{
		{
			name: "disabled",
			disable: func(t *testing.T, svc *Service) {
				execSQL(t, svc.Config.Server.DataDir, `UPDATE provider_accounts SET enabled = 0 WHERE id = 'replica'`)
			},
			enable: func(t *testing.T, svc *Service) {
				execSQL(t, svc.Config.Server.DataDir, `UPDATE provider_accounts SET enabled = 1 WHERE id = 'replica'`)
			},
		},
		{
			name:    "paused",
			disable: func(t *testing.T, svc *Service) { markUnavailable(t, svc, "replica", time.Now().Add(time.Hour)) },
			enable: func(t *testing.T, svc *Service) {
				if err := svc.Store.ClearProviderUnavailable(t.Context(), "replica"); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, adapter := newFailoverService(t, config.BucketConfig{})
			putString(t, svc, "images", "k", "content")
			tt.disable(t, svc)
			adapter.reset()
			// Waiting is not failing, however often the row comes up.
			for range 7 {
				replica, err := runDueReplica(t, svc, "k")
				if err != nil || replica.Status != replicaStatusPending || replica.Attempts != 0 {
					t.Fatalf("replica = %+v, %v", replica, err)
				}
			}
			if reads := adapter.recorded(); len(reads) != 0 {
				t.Errorf("a waiting replica read %q", reads)
			}
			if reserved := reservedBytes(t, svc, "replica"); reserved != 0 {
				t.Errorf("reserved = %d", reserved)
			}
			tt.enable(t, svc)
			if replica, err := runDueReplica(t, svc, "k"); err != nil || replica.Status != replicaStatusSucceeded {
				t.Fatalf("replica = %+v, %v", replica, err)
			}
		})
	}
}

// A deleted target can never receive its copy, so the retries end.
func TestReplicationToADeletedProviderFailsForGood(t *testing.T) {
	svc, _ := newFailoverService(t, config.BucketConfig{})
	putString(t, svc, "images", "k", "content")
	if err := svc.DeleteProvider(t.Context(), "replica"); err != nil {
		t.Fatalf("DeleteProvider() error = %v", err)
	}
	replica, err := runDueReplica(t, svc, "k")
	if err == nil || replica.Status != replicaStatusFailed {
		t.Fatalf("replica = %+v, %v, want failed", replica, err)
	}
	if _, ok, err := svc.Store.ClaimNextObjectReplica(t.Context()); err != nil || ok {
		t.Errorf("claim = %t, %v, want nothing", ok, err)
	}
	if alerts := replicaAlerts(t, svc, domain.AlertStatusOpen); len(alerts) != 1 || alerts[0].Severity != domain.AlertSeverityCritical {
		t.Errorf("alerts = %+v, want one critical", alerts)
	}
	assertObjectReplicaStatus(t, svc, "k", "failed")
}

func TestARestoredTrashObjectIsReplicatedAgain(t *testing.T) {
	svc, _ := newFailoverService(t, config.BucketConfig{TrashEnabled: new(true), TrashRetentionDays: new(7)})
	putString(t, svc, "images", "k", "content")
	replicate(t, svc, "k")
	if err := svc.DeleteObject(t.Context(), "images", "k"); err != nil {
		t.Fatal(err)
	}
	drainCleanups(t, svc)
	trash, err := svc.Store.ListTrashObjects(t.Context(), 10)
	if err != nil || len(trash) != 1 {
		t.Fatalf("trash = %+v, %v", trash, err)
	}
	select {
	case <-svc.replicationWake:
	default:
	}

	restored, err := svc.RestoreTrashObject(t.Context(), trash[0].ID)
	if err != nil {
		t.Fatalf("RestoreTrashObject() error = %v", err)
	}
	if restored.ReplicaStatus != "pending" {
		t.Errorf("restored replica status = %q, want pending", restored.ReplicaStatus)
	}
	assertObjectReplicaStatus(t, svc, "k", "pending")
	if row := replicaRow(t, svc, "k"); row.Status != replicaStatusPending || row.Generation != restored.Generation || row.ProviderAccountID != "replica" {
		t.Errorf("replica row = %+v, generation %q", row, restored.Generation)
	}
	if len(svc.replicationWake) != 1 {
		t.Error("the replication worker was not woken")
	}
	if replica, err := runDueReplica(t, svc, "k"); err != nil || replica.Status != replicaStatusSucceeded {
		t.Fatalf("replica = %+v, %v", replica, err)
	}
	assertObjectReplicaStatus(t, svc, "k", "completed")
}
