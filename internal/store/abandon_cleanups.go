package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// ListProviderBlobCleanups returns every cleanup and write intent of a provider.
func (s *Store) ListProviderBlobCleanups(ctx context.Context, providerID string) ([]domain.BlobCleanup, error) {
	rows, err := s.query(ctx, `SELECT `+blobCleanupColumns+` FROM blob_cleanups WHERE provider_account_id = ? ORDER BY created_at ASC, id ASC`, providerID)
	if err != nil {
		return nil, err
	}
	return collectBlobCleanups(rows)
}

// AbandonBlobCleanups drops the pending cleanups and expired write intents of a
// provider that cannot be reached, releases their bytes from its usage and
// records the events that audit returns for them, in one transaction. Their
// blobs are never deleted by BucketMux afterwards. It fails with
// ErrProviderInUse while the index references the provider or an upload to it
// may still run, and it never removes the provider.
func (s *Store) AbandonBlobCleanups(ctx context.Context, providerID string, audit func([]domain.BlobCleanup) []domain.AuditEvent) ([]domain.BlobCleanup, error) {
	var abandoned []domain.BlobCleanup
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// The row lock serialises with capacity reservations of new uploads.
		if err := s.txExpectOne(ctx, tx, ErrNotFound, `UPDATE provider_accounts SET updated_at = updated_at WHERE id = ?`, providerID); err != nil {
			return err
		}
		usage, err := s.providerUsage(ctx, tx, providerID)
		if err != nil {
			return err
		}
		if usage.objects+usage.versions+usage.trash+usage.replicas+usage.uploads > 0 {
			return usage.err()
		}
		// Locking the rows stops intent renewals and cleanup claims.
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE blob_cleanups SET revision = revision WHERE provider_account_id = ?`), providerID); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, s.rebind(`SELECT `+blobCleanupColumns+` FROM blob_cleanups WHERE provider_account_id = ? ORDER BY created_at ASC, id ASC`), providerID)
		if err != nil {
			return err
		}
		jobs, err := collectBlobCleanups(rows)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		live := 0
		for _, job := range jobs {
			if job.Status == domain.BlobCleanupIntent && job.NextAttemptAt.After(now) {
				live++
			}
		}
		if live > 0 {
			return fmt.Errorf("%w: %d uploads may still be writing; an upload whose process died expires a day after its last renewal", ErrProviderInUse, live)
		}
		var released int64
		for _, job := range jobs {
			result, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM blob_cleanups WHERE id = ? AND revision = ?`), job.ID, job.Revision)
			if err != nil {
				return err
			}
			changed, err := result.RowsAffected()
			if err != nil {
				return err
			}
			// A cleanup that finished meanwhile released its own bytes.
			if changed != 1 {
				continue
			}
			released += job.Size
			abandoned = append(abandoned, job)
		}
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET used_bytes = CASE WHEN used_bytes < ? THEN 0 ELSE used_bytes - ? END, updated_at = ? WHERE id = ?`), released, released, now.Format(time.RFC3339Nano), providerID); err != nil {
			return err
		}
		for _, event := range audit(abandoned) {
			if _, err := tx.ExecContext(ctx, s.rebind(auditEventInsert), auditEventRow(event)...); err != nil {
				return fmt.Errorf("record abandoned cleanups: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return abandoned, nil
}

// providerReferences counts what still needs a provider.
type providerReferences struct {
	objects, versions, trash, replicas, cleanups, uploads int
}

func (r providerReferences) err() error {
	return fmt.Errorf("%w: %d objects, %d versions, %d trashed objects, %d replicas, %d pending blob cleanups, %d running uploads", ErrProviderInUse, r.objects, r.versions, r.trash, r.replicas, r.cleanups, r.uploads)
}

func (s *Store) providerUsage(ctx context.Context, tx *sql.Tx, id string) (providerReferences, error) {
	var r providerReferences
	err := tx.QueryRowContext(ctx, s.rebind(`SELECT
  (SELECT COUNT(*) FROM objects WHERE provider_account_id = ?),
  (SELECT COUNT(*) FROM object_versions WHERE provider_account_id = ? AND remote_key <> ''),
  (SELECT COUNT(*) FROM trash_objects WHERE provider_account_id = ?),
  (SELECT COUNT(*) FROM object_replicas WHERE provider_account_id = ? AND remote_key <> ''),
  (SELECT COUNT(*) FROM blob_cleanups WHERE provider_account_id = ?),
  (SELECT COUNT(*) FROM provider_reservations WHERE provider_account_id = ? AND expires_at > ?)`),
		id, id, id, id, id, id, time.Now().UTC().Format(time.RFC3339Nano)).Scan(&r.objects, &r.versions, &r.trash, &r.replicas, &r.cleanups, &r.uploads)
	return r, err
}
