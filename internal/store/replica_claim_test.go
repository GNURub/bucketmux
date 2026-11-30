package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

func seedReplica(t *testing.T, s *Store, key string, attempts int, due time.Time) {
	t.Helper()
	if err := s.UpsertObjectReplica(t.Context(), domain.ObjectReplica{Bucket: "images", Key: key, ProviderAccountID: "target", Status: "pending", Attempts: attempts, NextAttemptAt: due}); err != nil {
		t.Fatal(err)
	}
}

func claimKey(t *testing.T, s *Store) string {
	t.Helper()
	replica, ok, err := s.ClaimNextObjectReplica(t.Context())
	if err != nil || !ok {
		t.Fatalf("claim = %t, %v", ok, err)
	}
	return replica.Key
}

// A failing backlog is due long before a new copy, which still goes first.
func TestNewReplicasAreNotDelayedByAFailingBacklog(t *testing.T) {
	s, err := OpenTurso(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	for i := range 20 {
		seedReplica(t, s, fmt.Sprintf("backlog-%02d", i), 5, time.Now().UTC().Add(-time.Hour))
	}
	seedReplica(t, s, "new", 0, time.Now().UTC().Add(-time.Second))
	if got := claimKey(t, s); got != "new" {
		t.Errorf("first claim = %s, want the new replica", got)
	}
}

// The preference must not starve retries while new copies keep arriving.
func TestRetriesAreNotStarvedByNewReplicas(t *testing.T) {
	s, err := OpenTurso(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	seedReplica(t, s, "retry", 5, time.Now().UTC().Add(-time.Hour))
	var claimed []string
	for i := range replicaRetryShare {
		seedReplica(t, s, fmt.Sprintf("new-%d", i), 0, time.Now().UTC().Add(-time.Second))
		claimed = append(claimed, claimKey(t, s))
	}
	if got := claimed[len(claimed)-1]; got != "retry" {
		t.Errorf("claims = %q, want the retry within %d claims", claimed, replicaRetryShare)
	}
	if strings.Count(strings.Join(claimed, " "), "new-") != replicaRetryShare-1 {
		t.Errorf("claims = %q, want new replicas otherwise", claimed)
	}
}

// planOf returns the query plan of a statement.
func planOf(t *testing.T, s *Store, prefix, query string, args ...any) string {
	t.Helper()
	rows, err := s.query(t.Context(), prefix+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintln(&plan, values...)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return plan.String()
}

func assertClaimPlans(t *testing.T, s *Store, prefix string, sortMarker string) {
	t.Helper()
	for index, query := range map[string]string{
		"idx_object_replicas_new": claimNewReplicasQuery,
		"idx_object_replicas_due": claimDueReplicasQuery,
	} {
		plan := planOf(t, s, prefix, query, "pending", time.Now().UTC().Format(time.RFC3339Nano))
		t.Logf("%s:\n%s", index, plan)
		if !strings.Contains(plan, index) || strings.Contains(plan, sortMarker) {
			t.Errorf("plan does not read %s in order:\n%s", index, plan)
		}
	}
}

// The claim runs every tick over a table that may hold a large backlog. An
// existing database gets the indexes when it is reopened.
func TestReplicaClaimsUseTheirIndexesAfterAnUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	s, err := OpenTurso(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, index := range []string{"idx_object_replicas_new", "idx_object_replicas_due"} {
		if _, err := s.exec(t.Context(), `DROP INDEX IF EXISTS `+index); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err = OpenTurso(path); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	assertClaimPlans(t, s, "EXPLAIN QUERY PLAN ", "TEMP B-TREE")
}

func openPostgresForTest(t *testing.T, maxOpen int) *Store {
	t.Helper()
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	s, err := OpenPostgres(config.PostgresStoreConfig{DSN: os.Getenv("POSTGRES_DSN"), MaxOpenConns: maxOpen, MaxIdleConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestPostgresReplicaClaimsUseTheirIndexes(t *testing.T) {
	// One connection, so that the planner setting applies to the EXPLAIN.
	s := openPostgresForTest(t, 1)
	for _, index := range []string{"idx_object_replicas_new", "idx_object_replicas_due"} {
		if _, err := s.exec(t.Context(), `DROP INDEX IF EXISTS `+index); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openPostgresForTest(t, 1)
	// The planner chooses by the data, so it gets a large failing backlog, due
	// long ago, with a few new copies among finished ones.
	bucket := fmt.Sprintf("plans-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanup := openPostgresForTest(t, 1)
		if _, err := cleanup.exec(context.Background(), `DELETE FROM object_replicas WHERE bucket = ?`, bucket); err != nil {
			t.Error(err)
		}
	})
	if _, err := s.exec(t.Context(), `INSERT INTO object_replicas (bucket, key, provider_account_id, status, attempts, next_attempt_at, created_at, updated_at)
SELECT ?, 'k' || n, 'plan-target', CASE WHEN n % 2 = 0 THEN 'succeeded' ELSE 'pending' END, CASE WHEN n < 100 THEN 0 ELSE 5 END, '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z' FROM generate_series(1, 40000) AS n`, bucket); err != nil {
		t.Fatal(err)
	}
	if _, err := s.exec(t.Context(), `ANALYZE object_replicas`); err != nil {
		t.Fatal(err)
	}
	assertClaimPlans(t, s, "EXPLAIN ", "Sort Key: next_attempt_at, updated_at\n")
}

// waitForBlockedStatement waits until a backend waits for a lock in a statement
// that mentions fragment.
func waitForBlockedStatement(t *testing.T, s *Store, fragment string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var blocked int
		if err := s.queryRow(t.Context(), `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE ?`, "%"+fragment+"%").Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no statement mentioning %q waits for a lock", fragment)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ApplyObjectChange locks the object row before its replica rows. The upgrade
// must take them in the same order, or the two deadlock.
func TestPostgresReplicaUpgradeLocksObjectsBeforeReplicas(t *testing.T) {
	s := openPostgresForTest(t, 5)
	ctx := t.Context()
	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())
	bucket, primary, target := "locks"+suffix, "lock-primary"+suffix, "lock-target"+suffix
	for _, id := range []string{primary, target} {
		if err := s.UpsertProvider(ctx, domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "storage", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PutObject(ctx, domain.ObjectRecord{Bucket: bucket, Key: "k", ProviderAccountID: primary, RemoteBucket: "storage", RemoteKey: "k" + suffix, Generation: "g1", ReplicaStatus: "failed"}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertObjectReplica(ctx, domain.ObjectReplica{Bucket: bucket, Key: "k", ProviderAccountID: target, Generation: "g1", Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := s.exec(t.Context(), `DELETE FROM object_replicas WHERE bucket = ?`, bucket); err != nil {
			t.Log(err)
		}
	}()

	// The transaction of an object change, stopped between its two locks.
	change, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = change.Rollback() }()
	if _, err := change.ExecContext(ctx, `UPDATE objects SET replica_status = replica_status WHERE bucket = $1`, bucket); err != nil {
		t.Fatal(err)
	}
	upgraded := make(chan error, 1)
	go func() {
		upgrade, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			upgraded <- err
			return
		}
		defer func() { _ = upgrade.Rollback() }()
		if err := s.retryFailedReplicas(ctx, upgrade); err != nil {
			upgraded <- err
			return
		}
		upgraded <- upgrade.Commit()
	}()
	waitForBlockedStatement(t, s, "UPDATE object")
	if _, err := change.ExecContext(ctx, `UPDATE object_replicas SET status = status WHERE bucket = $1`, bucket); err != nil {
		t.Errorf("object change: %v", err)
	}
	if err := change.Commit(); err != nil {
		t.Errorf("object change commit: %v", err)
	}
	if err := <-upgraded; err != nil {
		t.Errorf("upgrade: %v", err)
	}
	if replica := onlyReplica(t, s, bucket, "k"); replica.Status != "pending" {
		t.Errorf("replica = %+v", replica)
	}
}
