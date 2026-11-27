package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// generatedKeyPrefix starts every physical key that BucketMux generates.
const generatedKeyPrefix = "bucketmux-blobs/"

// BlobTombstoneRetention is how long the deletion of a blob is remembered. It
// only has to outlast the processing of one inventory listing page.
const BlobTombstoneRetention = 7 * 24 * time.Hour

func (s *Store) recordBlobTombstone(ctx context.Context, tx *sql.Tx, remoteBucket, remoteKey string, at time.Time) error {
	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM blob_tombstones WHERE deleted_at < ?`), at.Add(-BlobTombstoneRetention).UnixNano()); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, s.rebind(`INSERT INTO blob_tombstones (remote_bucket, remote_key, deleted_at) VALUES (?, ?, ?) ON CONFLICT(remote_bucket, remote_key) DO UPDATE SET deleted_at = excluded.deleted_at`), remoteBucket, remoteKey, at.UnixNano())
	return err
}

var errImportSkipped = errors.New("blob must not be imported")

// ImportObject indexes a blob that an inventory listed, and adds its bytes to
// the provider usage, in one transaction. It reports false and writes nothing
// when the key is taken, a cleanup or write intent targets the blob, or the
// blob was deleted after listedAt, so that a stale listing cannot bring back a
// deleted object.
func (s *Store) ImportObject(ctx context.Context, object domain.ObjectRecord, listedAt time.Time) (bool, error) {
	now := time.Now().UTC()
	if object.CreatedAt.IsZero() {
		object.CreatedAt = now
	}
	object.UpdatedAt = now
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// The insert comes first: it waits for a concurrent delete of the same
		// key, so that the checks below see what that delete committed.
		if err := s.txExpectOne(ctx, tx, errImportSkipped, objectInsert+` ON CONFLICT(bucket, key) DO NOTHING`, objectRow(object)...); err != nil {
			return err
		}
		if err := s.requireBucket(ctx, tx, object.Bucket); err != nil {
			return err
		}
		var blocked int
		if err := tx.QueryRowContext(ctx, s.rebind(`SELECT (SELECT COUNT(*) FROM blob_cleanups WHERE remote_key = ?) + (SELECT COUNT(*) FROM blob_tombstones WHERE remote_bucket = ? AND remote_key = ? AND deleted_at >= ?)`),
			object.RemoteKey, object.RemoteBucket, object.RemoteKey, listedAt.UnixNano()).Scan(&blocked); err != nil {
			return err
		}
		if blocked > 0 {
			return errImportSkipped
		}
		_, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET used_bytes = used_bytes + ?, updated_at = ? WHERE id = ?`), object.Size, now.Format(time.RFC3339Nano), object.ProviderAccountID)
		return err
	})
	if errors.Is(err, errImportSkipped) {
		return false, nil
	}
	return err == nil, err
}
