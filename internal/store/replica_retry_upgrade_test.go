package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// Older releases gave up on a replica for good. The upgrade makes the failed
// copies of current content retryable, once.
func TestUpgradeRetriesFailedReplicasOfCurrentContentOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	s, err := OpenTurso(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	assertFailedReplicaUpgrade(t, s, "", func() *Store {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = OpenTurso(path); err != nil {
			t.Fatal(err)
		}
		return s
	})
}

func TestPostgresUpgradeRetriesFailedReplicasOfCurrentContentOnce(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	cfg := config.PostgresStoreConfig{DSN: os.Getenv("POSTGRES_DSN"), MaxOpenConns: 5, MaxIdleConns: 2}
	s, err := OpenPostgres(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	// The database is shared with other tests, so the rows need unique names.
	assertFailedReplicaUpgrade(t, s, fmt.Sprintf("-%d", time.Now().UnixNano()), func() *Store {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = OpenPostgres(cfg); err != nil {
			t.Fatal(err)
		}
		return s
	})
}

// assertFailedReplicaUpgrade seeds the rows of an older release, whose names end
// in suffix, and checks what reopening the store makes of them.
func assertFailedReplicaUpgrade(t *testing.T, s *Store, suffix string, reopen func() *Store) {
	t.Helper()
	ctx := t.Context()
	primary, target, gone := "retry-primary"+suffix, "retry-target"+suffix, "retry-gone"+suffix
	for _, id := range []string{primary, target} {
		if err := s.UpsertProvider(ctx, domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "storage", Enabled: id == primary}); err != nil {
			t.Fatal(err)
		}
	}
	bucket := "retry" + suffix
	// A shared database must not keep rows that other tests could claim.
	defer func() {
		if _, err := s.exec(context.Background(), `DELETE FROM object_replicas WHERE bucket = ?`, bucket); err != nil {
			t.Error(err)
		}
	}()
	rows := []struct {
		key, generation, replicaGeneration, provider, status, objectStatus string
		wantStatus, wantObjectStatus                                       string
	}{
		{key: "current", generation: "g1", replicaGeneration: "g1", provider: target, status: "failed", objectStatus: "failed", wantStatus: "pending", wantObjectStatus: "pending"},
		{key: "legacy", provider: target, status: "failed", objectStatus: "failed", wantStatus: "pending", wantObjectStatus: "pending"},
		{key: "stale", generation: "g2", replicaGeneration: "g1", provider: target, status: "failed", objectStatus: "failed", wantStatus: "failed", wantObjectStatus: "failed"},
		{key: "deleted-target", generation: "g1", replicaGeneration: "g1", provider: gone, status: "failed", objectStatus: "failed", wantStatus: "failed", wantObjectStatus: "failed"},
		{key: "done", generation: "g1", replicaGeneration: "g1", provider: target, status: "succeeded", objectStatus: "completed", wantStatus: "succeeded", wantObjectStatus: "completed"},
	}
	failedAt := map[string]time.Time{}
	for _, row := range rows {
		if err := s.PutObject(ctx, domain.ObjectRecord{Bucket: bucket, Key: row.key, ProviderAccountID: primary, RemoteBucket: "storage", RemoteKey: row.key + suffix, Generation: row.generation, ReplicaStatus: row.objectStatus}); err != nil {
			t.Fatal(err)
		}
		if err := s.UpsertObjectReplica(ctx, domain.ObjectReplica{Bucket: bucket, Key: row.key, ProviderAccountID: row.provider, Generation: row.replicaGeneration, Status: row.status, Error: "outage", Attempts: 5}); err != nil {
			t.Fatal(err)
		}
		failedAt[row.key] = onlyReplica(t, s, bucket, row.key).UpdatedAt
	}
	// An older release left the alerts of rows that are gone open for good.
	wantAlerts := map[string]string{"current": domain.AlertStatusOpen, "vanished": domain.AlertStatusResolved}
	for key := range wantAlerts {
		if err := s.UpsertAlert(ctx, domain.Alert{ID: "alert-" + key + suffix, DedupeKey: domain.ReplicaAlertKey(bucket, key, target), Type: domain.AlertTypeReplicaFailed, Severity: domain.AlertSeverityCritical, ProviderAccountID: target, Bucket: bucket, Key: key, Message: "outage"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.exec(ctx, `DELETE FROM schema_upgrades WHERE name = ?`, upgradeReplicaRetries); err != nil {
		t.Fatal(err)
	}

	started := time.Now().UTC()
	s = reopen()
	for _, row := range rows {
		replica := onlyReplica(t, s, bucket, row.key)
		object, err := s.GetObject(ctx, bucket, row.key)
		if err != nil {
			t.Fatal(err)
		}
		if replica.Status != row.wantStatus || object.ReplicaStatus != row.wantObjectStatus || replica.Attempts != 5 {
			t.Errorf("%s: replica = %s after %d attempts, object = %s", row.key, replica.Status, replica.Attempts, object.ReplicaStatus)
		}
		if row.status == "failed" && row.wantStatus == "pending" {
			if replica.NextAttemptAt.Before(started) || replica.NextAttemptAt.After(time.Now()) || !replica.FailedSince.Equal(failedAt[row.key]) {
				t.Errorf("%s: next attempt = %v, failed since = %v, want due now and %v", row.key, replica.NextAttemptAt, replica.FailedSince, failedAt[row.key])
			}
		}
	}

	alerts, err := s.ListAlerts(ctx, "", 500)
	if err != nil {
		t.Fatal(err)
	}
	for _, alert := range alerts {
		if want, ok := wantAlerts[alert.Key]; ok && alert.Bucket == bucket && alert.Status != want {
			t.Errorf("alert of %s = %s, want %s", alert.Key, alert.Status, want)
		}
	}

	failed := onlyReplica(t, s, bucket, "current")
	failed.Status = "failed"
	if applied, err := s.UpdateObjectReplicaState(ctx, failed); err != nil || !applied {
		t.Fatalf("UpdateObjectReplicaState() = %t, %v", applied, err)
	}
	s = reopen()
	if replica := onlyReplica(t, s, bucket, "current"); replica.Status != "failed" {
		t.Errorf("the upgrade ran again: %+v", replica)
	}
}

func onlyReplica(t *testing.T, s *Store, bucket, key string) domain.ObjectReplica {
	t.Helper()
	replicas, err := s.ListObjectReplicas(t.Context(), bucket, key)
	if err != nil || len(replicas) != 1 {
		t.Fatalf("replicas of %s = %+v, %v", key, replicas, err)
	}
	return replicas[0]
}
