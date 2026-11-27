package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// ErrMultipartTooLarge reports a part that would take the staged bytes of its
// upload over the limit.
var ErrMultipartTooLarge = errors.New("the parts of the upload exceed the staging limit")

const stagedBytesQuery = `SELECT COALESCE(SUM(size), 0) FROM multipart_parts WHERE upload_id = ? AND part_number <> ?`

// StagedMultipartBytes is the size of the parts of an upload, not counting the
// one that exceptPart would replace.
func (s *Store) StagedMultipartBytes(ctx context.Context, uploadID string, exceptPart int) (int64, error) {
	var staged int64
	err := s.queryRow(ctx, stagedBytesQuery, uploadID, exceptPart).Scan(&staged)
	return staged, err
}

// UpsertMultipartPart records a part and renews the activity of its upload. It
// fails with ErrNotFound when the upload is gone, and with ErrMultipartTooLarge
// when the parts would exceed maxStagedBytes. The row lock of the upload makes
// the check hold for parts arriving at the same time, also on other instances.
func (s *Store) UpsertMultipartPart(ctx context.Context, part domain.MultipartPart, maxStagedBytes int64) error {
	now := time.Now().UTC()
	if part.CreatedAt.IsZero() {
		part.CreatedAt = now
	}
	part.UpdatedAt = now
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, ErrNotFound, `UPDATE multipart_uploads SET updated_at = ? WHERE upload_id = ?`, now.Format(time.RFC3339Nano), part.UploadID); err != nil {
			return err
		}
		var staged int64
		if err := tx.QueryRowContext(ctx, s.rebind(stagedBytesQuery), part.UploadID, part.PartNumber).Scan(&staged); err != nil {
			return err
		}
		if part.Size > maxStagedBytes-staged {
			return ErrMultipartTooLarge
		}
		_, err := tx.ExecContext(ctx, s.rebind(`
INSERT INTO multipart_parts (upload_id, part_number, path, size, etag, checksum_sha256, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(upload_id, part_number) DO UPDATE SET
  path=excluded.path,
  size=excluded.size,
  etag=excluded.etag,
  checksum_sha256=excluded.checksum_sha256,
  updated_at=excluded.updated_at
`), part.UploadID, part.PartNumber, part.Path, part.Size, part.ETag, part.ChecksumSHA256, part.CreatedAt.Format(time.RFC3339Nano), part.UpdatedAt.Format(time.RFC3339Nano))
		return err
	})
}

// TouchMultipartUpload records that an upload is still in use.
func (s *Store) TouchMultipartUpload(ctx context.Context, uploadID string) error {
	_, err := s.exec(ctx, `UPDATE multipart_uploads SET updated_at = ? WHERE upload_id = ?`, time.Now().UTC().Format(time.RFC3339Nano), uploadID)
	return err
}

// ListMultipartUploadsIdleSince returns uploads that may have had no activity
// after cutoff, oldest first. Stored timestamps only sort as text to the second,
// so ExpireMultipartUpload decides.
func (s *Store) ListMultipartUploadsIdleSince(ctx context.Context, cutoff time.Time, limit int) ([]string, error) {
	bound := cutoff.UTC().Truncate(time.Second).Add(2 * time.Second).Format(time.RFC3339Nano)
	rows, err := s.query(ctx, `SELECT upload_id FROM multipart_uploads u WHERE updated_at < ? AND NOT EXISTS (SELECT 1 FROM multipart_parts p WHERE p.upload_id = u.upload_id AND p.updated_at >= ?) ORDER BY updated_at ASC LIMIT ?`, bound, bound, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

var errUploadInUse = errors.New("multipart upload is in use")

// ExpireMultipartUpload removes an upload only while neither it nor any of its
// parts changed after cutoff, and reports whether it did. The row lock keeps a
// part from being recorded between the check and the removal.
func (s *Store) ExpireMultipartUpload(ctx context.Context, uploadID string, cutoff time.Time) (bool, error) {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, errUploadInUse, `UPDATE multipart_uploads SET updated_at = updated_at WHERE upload_id = ?`, uploadID); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, s.rebind(`SELECT updated_at FROM multipart_uploads WHERE upload_id = ? UNION ALL SELECT updated_at FROM multipart_parts WHERE upload_id = ?`), uploadID, uploadID)
		if err != nil {
			return err
		}
		active := false
		for rows.Next() {
			var updated string
			if err := rows.Scan(&updated); err != nil {
				_ = rows.Close()
				return err
			}
			// An unreadable time counts as activity.
			at, err := time.Parse(time.RFC3339Nano, updated)
			active = active || err != nil || at.After(cutoff)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if active {
			return errUploadInUse
		}
		for _, statement := range []string{`DELETE FROM multipart_parts WHERE upload_id = ?`, `DELETE FROM multipart_uploads WHERE upload_id = ?`} {
			if _, err := tx.ExecContext(ctx, s.rebind(statement), uploadID); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errUploadInUse) {
		return false, nil
	}
	return err == nil, err
}
