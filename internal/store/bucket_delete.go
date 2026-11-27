package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

var (
	// ErrNoSuchBucket reports a write into a bucket that does not exist, which
	// another instance may have deleted after the writer read it.
	ErrNoSuchBucket = errors.New("bucket does not exist")
	// ErrBucketNotEmpty reports a bucket that still holds data or pending work.
	ErrBucketNotEmpty = errors.New("bucket is not empty")
)

// requireBucket fails unless the bucket exists, and keeps DeleteBucket from
// removing it until tx ends. Every transaction that adds a row to a bucket must
// call it after its first write. PostgreSQL needs the shared row lock, which
// writers do not contend on; SQLite has a single writer.
func (s *Store) requireBucket(ctx context.Context, tx *sql.Tx, bucket string) error {
	query := `SELECT name FROM buckets WHERE name = ?`
	if s.dialect == dialectPostgres {
		query += ` FOR SHARE`
	}
	var name string
	err := tx.QueryRowContext(ctx, s.rebind(query), bucket).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrNoSuchBucket, bucket)
	}
	return err
}

// execInBucket runs a statement that adds a row to a bucket, which must exist.
// Locking the bucket row first also keeps DeleteBucket from removing it until
// the row is committed.
func (s *Store) execInBucket(ctx context.Context, bucket, query string, args ...any) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, fmt.Errorf("%w: %s", ErrNoSuchBucket, bucket), `UPDATE buckets SET updated_at = updated_at WHERE name = ?`, bucket); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.rebind(query), args...)
		return err
	})
}

// bucketContents counts, in one statement and so from one snapshot, everything
// that keeps a bucket from being deleted. Finished jobs and cleanups of blobs
// that nothing references do not: cleanups need no bucket, and an upload still
// running fails to commit once the bucket is gone.
const bucketContents = `SELECT
  (SELECT COUNT(*) FROM objects WHERE bucket = ?)
+ (SELECT COUNT(*) FROM object_versions WHERE bucket = ?)
+ (SELECT COUNT(*) FROM trash_objects WHERE bucket = ?)
+ (SELECT COUNT(*) FROM object_replicas WHERE bucket = ?)
+ (SELECT COUNT(*) FROM multipart_uploads WHERE bucket = ?)
+ (SELECT COUNT(*) FROM migration_jobs WHERE bucket = ? AND status IN ('pending', 'running'))
+ (SELECT COUNT(*) FROM repair_jobs WHERE bucket = ? AND status IN ('pending', 'running'))
+ (SELECT COUNT(*) FROM inventory_jobs WHERE bucket = ? AND status IN ('pending', 'running'))`

// DeleteBucket removes an empty bucket.
func (s *Store) DeleteBucket(ctx context.Context, name string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// The row lock comes first: it waits for the transactions that are
		// adding to the bucket, so that the count sees what they committed.
		if err := s.txExpectOne(ctx, tx, ErrNoSuchBucket, `UPDATE buckets SET updated_at = updated_at WHERE name = ?`, name); err != nil {
			return err
		}
		args := make([]any, 8)
		for i := range args {
			args[i] = name
		}
		var contents int64
		if err := tx.QueryRowContext(ctx, s.rebind(bucketContents), args...).Scan(&contents); err != nil {
			return err
		}
		if contents > 0 {
			return ErrBucketNotEmpty
		}
		for _, statement := range []string{
			// Finished repair jobs reference the bucket row.
			`DELETE FROM repair_jobs WHERE bucket = ?`,
			`DELETE FROM bucket_notifications WHERE bucket = ?`,
			`DELETE FROM buckets WHERE name = ?`,
		} {
			if _, err := tx.ExecContext(ctx, s.rebind(statement), name); err != nil {
				return fmt.Errorf("delete bucket %s: %w", name, err)
			}
		}
		return nil
	})
}
