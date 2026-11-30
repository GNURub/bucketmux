package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// upgradeVercelAccess records that Vercel accounts stored before private became
// the default were given the access they were using.
const upgradeVercelAccess = "vercel-access-public"

// upgradeReplicaRetries records that the replicas older releases gave up on were
// made retryable.
const upgradeReplicaRetries = "replica-retries-unlimited"

// applyDataUpgrades changes stored data once for the whole database. Each
// upgrade and its record commit together, and the record is written first, so
// replicas that start at the same time apply it once.
func (s *Store) applyDataUpgrades(ctx context.Context) error {
	for _, upgrade := range []struct {
		name  string
		apply func(context.Context, *sql.Tx) error
	}{
		{name: upgradeVercelAccess, apply: s.keepVercelAccessPublic},
		{name: upgradeReplicaRetries, apply: s.retryFailedReplicas},
	} {
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			// An upgrade must not overlap the schema statements of another
			// starting replica: they lock the same tables in another order.
			if s.dialect == dialectPostgres {
				if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", postgresSchemaLockID); err != nil {
					return fmt.Errorf("lock the upgrade: %w", err)
				}
			}
			result, err := tx.ExecContext(ctx, s.rebind(`INSERT INTO schema_upgrades (name, applied_at) VALUES (?, ?) ON CONFLICT(name) DO NOTHING`), upgrade.name, time.Now().UTC().Format(time.RFC3339Nano))
			if err != nil {
				return err
			}
			if first, err := result.RowsAffected(); err != nil || first == 0 {
				return err
			}
			return upgrade.apply(ctx, tx)
		})
		if err != nil {
			return fmt.Errorf("apply data upgrade %s: %w", upgrade.name, err)
		}
	}
	return nil
}

// The statements of retryFailedReplicas. They run in one startup transaction
// over every replica row and open alert, so plans_test.go checks their plans.
const (
	retryFailedObjectsQuery = `UPDATE objects SET replica_status = CASE WHEN replica_status = 'failed' THEN 'pending' ELSE replica_status END
WHERE EXISTS (SELECT 1 FROM object_replicas r WHERE r.bucket = objects.bucket AND r.key = objects.key AND r.generation = objects.generation AND r.status = 'failed'
  AND EXISTS (SELECT 1 FROM provider_accounts p WHERE p.id = r.provider_account_id))`
	retryFailedReplicasQuery = `UPDATE object_replicas SET status = 'pending', next_attempt_at = ?, failed_since = updated_at, updated_at = ?
WHERE status = 'failed'
  AND EXISTS (SELECT 1 FROM objects o WHERE o.bucket = object_replicas.bucket AND o.key = object_replicas.key AND o.generation = object_replicas.generation)
  AND EXISTS (SELECT 1 FROM provider_accounts p WHERE p.id = object_replicas.provider_account_id)`
	resolveUnbackedReplicaAlertsQuery = `UPDATE alerts SET status = ?, resolved_at = ?, updated_at = ?
WHERE type = ? AND status <> ?
  AND NOT EXISTS (SELECT 1 FROM object_replicas r WHERE r.bucket = alerts.bucket AND r.key = alerts.key AND r.provider_account_id = alerts.provider_account_id AND (r.failed_since <> '' OR r.status = 'failed'))`
)

// retryFailedReplicas queues the failed copies of current content again. A copy
// whose target provider is gone stays failed: it can never succeed. The attempt
// count is kept, so a target that is still broken backs off further, and the
// time the copy was given up on counts as the start of its failure. Alerts that
// no row of a failure backs any more are resolved, as nothing else would.
func (s *Store) retryFailedReplicas(ctx context.Context, tx *sql.Tx) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	// The object rows are locked before their replica rows, the order of
	// ApplyObjectChange: instances already serving may run it meanwhile.
	if _, err := tx.ExecContext(ctx, retryFailedObjectsQuery); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.rebind(retryFailedReplicasQuery), now, now); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, s.rebind(resolveUnbackedReplicaAlertsQuery),
		domain.AlertStatusResolved, now, now, domain.AlertTypeReplicaFailed, domain.AlertStatusResolved)
	return err
}

// keepVercelAccessPublic persists access=public for the accounts without an
// access setting: the releases that created them uploaded public blobs.
func (s *Store) keepVercelAccessPublic(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, s.rebind(`SELECT id, settings_json FROM provider_accounts WHERE kind = ?`), string(domain.ProviderKindVercelBlob))
	if err != nil {
		return err
	}
	changed := map[string]map[string]string{}
	for rows.Next() {
		var id, encoded string
		if err := rows.Scan(&id, &encoded); err != nil {
			_ = rows.Close()
			return err
		}
		var settings map[string]string
		if err := json.Unmarshal([]byte(encoded), &settings); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read the settings of provider %s: %w", id, err)
		}
		if strings.TrimSpace(settings["access"]) != "" {
			continue
		}
		if settings == nil {
			settings = map[string]string{}
		}
		settings["access"] = "public"
		changed[id] = settings
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for id, settings := range changed {
		encoded, err := json.Marshal(settings)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET settings_json = ?, updated_at = ? WHERE id = ?`), string(encoded), time.Now().UTC().Format(time.RFC3339Nano), id); err != nil {
			return err
		}
	}
	return nil
}
