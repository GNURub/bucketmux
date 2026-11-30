package store

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// An index that starts with a column most rows share, such as the target
// provider, can win over the key of a row: the statement then reads a large part
// of the table, and the replica upgrade does so once per alert inside one startup
// transaction. These plans must hold with and without planner statistics.
func TestReplicaAndAlertStatementPlans(t *testing.T) {
	const (
		byKey  = ` USING (COVERING )?INDEX (idx_object_replicas_bucket_key|sqlite_autoindex_object_replicas_1) \(bucket=\? AND key=\?`
		oneRow = `SEARCH object_replicas` + byKey
	)
	statements := []struct{ name, query, want string }{
		{"list the replicas of an object", listObjectReplicasQuery, oneRow},
		{"take the replicas of an object", takeReplicasSelect + replicasOfObject, oneRow},
		{"delete the replicas of an object", takeReplicasDelete + replicasOfObject, oneRow},
		{"take one replica", takeReplicasSelect + oneReplica, oneRow},
		{"delete one replica", takeReplicasDelete + oneReplica, oneRow},
		{"lock one replica", lockReplicaQuery, oneRow},
		{"update a replica", updateReplicaQuery, oneRow},
		{"claim a replica", claimReplicaQuery, oneRow},
		{"defer the claimed replica", deferClaimedReplicaQuery, oneRow},
		{"heartbeat a replica", heartbeatReplicaQuery, oneRow},
		{"recover stale replicas", recoverStaleReplicaQuery, `idx_object_replicas_status \(status=\? AND updated_at<\?\)`},
		{"defer a target", deferTargetReplicasQuery, `idx_object_replicas_due \(status=\? AND next_attempt_at<=\?\)`},
		{"wake a target", wakeTargetReplicasQuery, `idx_object_replicas_due \(status=\? AND next_attempt_at>\?\)`},
		{"upgrade the objects", retryFailedObjectsQuery, `SEARCH r` + byKey},
		{"upgrade the replicas", retryFailedReplicasQuery, `SEARCH o USING (COVERING )?INDEX \S+ \(bucket=\? AND key=\?`},
		{"upgrade the alerts", resolveUnbackedReplicaAlertsQuery, `SEARCH r` + byKey},
		{"resolve an alert", resolveAlertQuery, `sqlite_autoindex_alerts_\d+ \(dedupe_key=\?\)`},
	}
	s, err := OpenTurso(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	assertPlans := func(t *testing.T) {
		for _, statement := range statements {
			t.Run(statement.name, func(t *testing.T) {
				args := make([]any, strings.Count(statement.query, "?"))
				for i := range args {
					args[i] = "value"
				}
				plan := planOf(t, s, "EXPLAIN QUERY PLAN ", statement.query, args...)
				if !regexp.MustCompile(statement.want).MatchString(plan) {
					t.Errorf("plan does not match %s:\n%s", statement.want, plan)
				}
			})
		}
	}
	t.Run("without statistics", assertPlans)

	// Statistics of two targets that hold every object, mostly copied.
	for i := range 200 {
		status := "succeeded"
		switch {
		case i%10 == 0:
			status = "pending"
		case i%25 == 1:
			status = "failed"
		}
		key, target := fmt.Sprintf("k%03d", i/2), []string{"first", "second"}[i%2]
		if err := s.UpsertObjectReplica(t.Context(), domain.ObjectReplica{Bucket: "images", Key: key, ProviderAccountID: target, Status: status, NextAttemptAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
		if err := s.UpsertAlert(t.Context(), domain.Alert{ID: fmt.Sprint(i), DedupeKey: domain.ReplicaAlertKey("images", key, target), Type: domain.AlertTypeReplicaFailed, Severity: domain.AlertSeverityCritical, ProviderAccountID: target, Bucket: "images", Key: key, Message: "outage"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.exec(t.Context(), `ANALYZE`); err != nil {
		t.Fatal(err)
	}
	t.Run("with statistics", assertPlans)
}
