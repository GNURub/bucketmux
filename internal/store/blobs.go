package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// ErrBlobIntentLost reports that the write intent of a new blob no longer
// exists, so the blob may already have been reclaimed and must not be indexed.
var ErrBlobIntentLost = errors.New("blob write intent expired before the index commit")

const blobCleanupColumns = `id, status, provider_account_id, bucket, key, remote_bucket, remote_key, checksum_sha256, size, revision, attempts, next_attempt_at, last_error, created_at, updated_at`

func scanBlobCleanup(row scanner) (domain.BlobCleanup, error) {
	var job domain.BlobCleanup
	var next, created, updated string
	if err := row.Scan(&job.ID, &job.Status, &job.ProviderAccountID, &job.Bucket, &job.Key, &job.RemoteBucket, &job.RemoteKey, &job.ChecksumSHA256, &job.Size, &job.Revision, &job.Attempts, &next, &job.LastError, &created, &updated); err != nil {
		return job, err
	}
	job.NextAttemptAt = parseOptionalTime(next)
	job.CreatedAt = parseOptionalTime(created)
	job.UpdatedAt = parseOptionalTime(updated)
	return job, nil
}

// CreateBlobIntent records, before a blob is uploaded, that the blob must be
// reclaimed at job.NextAttemptAt unless an index commit consumes the intent.
func (s *Store) CreateBlobIntent(ctx context.Context, job domain.BlobCleanup) error {
	query, args := blobIntentInsert(job)
	if _, err := s.exec(ctx, query, args...); err != nil {
		return fmt.Errorf("record blob write intent: %w", err)
	}
	return nil
}

func blobIntentInsert(job domain.BlobCleanup) (string, []any) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return `INSERT INTO blob_cleanups (` + blobCleanupColumns + `) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, '', ?, ?)`,
		[]any{job.ID, domain.BlobCleanupIntent, job.ProviderAccountID, job.Bucket, job.Key, job.RemoteBucket, job.RemoteKey, job.ChecksumSHA256, job.Size, formatOptionalTime(job.NextAttemptAt), now, now}
}

// ReclaimableBlobBytes returns the bytes that cleanups which have not failed
// will still release from a provider, including cleanups that are running here
// or on another instance.
func (s *Store) ReclaimableBlobBytes(ctx context.Context, providerID string) (int64, error) {
	var total int64
	err := s.queryRow(ctx, `SELECT CAST(COALESCE(SUM(size), 0) AS BIGINT) FROM blob_cleanups WHERE provider_account_id = ? AND status = ? AND size > 0 AND last_error = ''`, providerID, domain.BlobCleanupPending).Scan(&total)
	return total, err
}

// SetBlobIntentLocation stores where the provider actually put the blob.
func (s *Store) SetBlobIntentLocation(ctx context.Context, id, remoteBucket, remoteKey string) error {
	changed, err := s.execOne(ctx, `UPDATE blob_cleanups SET remote_bucket = ?, remote_key = ?, updated_at = ? WHERE id = ? AND status = ?`, remoteBucket, remoteKey, time.Now().UTC().Format(time.RFC3339Nano), id, domain.BlobCleanupIntent)
	if err == nil && !changed {
		return ErrBlobIntentLost
	}
	return err
}

// AccountBlobIntent adds the bytes of an uploaded blob to the provider usage and
// records them on the intent, so that reclaiming the blob releases them.
func (s *Store) AccountBlobIntent(ctx context.Context, id string, size int64) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, ErrBlobIntentLost, `UPDATE blob_cleanups SET size = ? WHERE id = ? AND status = ?`, size, id, domain.BlobCleanupIntent); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET used_bytes = used_bytes + ?, updated_at = ? WHERE id = (SELECT provider_account_id FROM blob_cleanups WHERE id = ?)`), size, time.Now().UTC().Format(time.RFC3339Nano), id)
		return err
	})
}

// ActivateBlobCleanup makes an unused write intent due immediately. It reports
// false when the intent was already consumed by an index commit.
func (s *Store) ActivateBlobCleanup(ctx context.Context, id string) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return s.execOne(ctx, `UPDATE blob_cleanups SET status = ?, next_attempt_at = ?, updated_at = ? WHERE id = ? AND status = ?`, domain.BlobCleanupPending, now, now, id, domain.BlobCleanupIntent)
}

// RenewBlobIntent postpones the expiry of a write intent that is still in use.
// It fails with ErrBlobIntentLost once the cleanup worker claimed the intent.
func (s *Store) RenewBlobIntent(ctx context.Context, id string, expiresAt time.Time) error {
	changed, err := s.execOne(ctx, `UPDATE blob_cleanups SET next_attempt_at = ?, updated_at = ? WHERE id = ? AND status = ?`, formatOptionalTime(expiresAt), time.Now().UTC().Format(time.RFC3339Nano), id, domain.BlobCleanupIntent)
	if err == nil && !changed {
		return ErrBlobIntentLost
	}
	return err
}

// ScheduleBlobCleanup records a cleanup of job to run at job.NextAttemptAt,
// whether or not one with its ID exists. It is used when a blob may exist
// although its intent is gone, or may still appear after a cleanup ran. Like
// every cleanup it only deletes a blob that nothing references.
func (s *Store) ScheduleBlobCleanup(ctx context.Context, job domain.BlobCleanup) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.exec(ctx, `INSERT INTO blob_cleanups (`+blobCleanupColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, '', ?, ?)
ON CONFLICT(id) DO UPDATE SET status = excluded.status, remote_bucket = excluded.remote_bucket, remote_key = excluded.remote_key, revision = blob_cleanups.revision + 1, next_attempt_at = excluded.next_attempt_at, updated_at = excluded.updated_at`,
		job.ID, domain.BlobCleanupPending, job.ProviderAccountID, job.Bucket, job.Key, job.RemoteBucket, job.RemoteKey, job.ChecksumSHA256, job.Size, formatOptionalTime(job.NextAttemptAt), now, now)
	if err != nil {
		return fmt.Errorf("schedule blob cleanup: %w", err)
	}
	return nil
}

// enqueueBlobCleanup records that a blob lost a reference. Cleanups are
// deduplicated by physical identity; a repeated release bumps the revision so
// that a concurrent run cannot discard it.
func (s *Store) enqueueBlobCleanup(ctx context.Context, tx *sql.Tx, id string, record domain.ObjectRecord) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := tx.ExecContext(ctx, s.rebind(`INSERT INTO blob_cleanups (`+blobCleanupColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, '', ?, ?)
ON CONFLICT(id) DO UPDATE SET status = excluded.status, revision = blob_cleanups.revision + 1, next_attempt_at = excluded.next_attempt_at, updated_at = excluded.updated_at`),
		id, domain.BlobCleanupPending, record.ProviderAccountID, record.Bucket, record.Key, record.RemoteBucket, record.RemoteKey, record.ChecksumSHA256, record.Size, now, now, now)
	if err != nil {
		return fmt.Errorf("enqueue blob cleanup: %w", err)
	}
	return nil
}

// ListDueBlobCleanupProviders returns the providers that have due cleanups.
func (s *Store) ListDueBlobCleanupProviders(ctx context.Context, now time.Time) ([]string, error) {
	rows, err := s.query(ctx, `SELECT DISTINCT provider_account_id FROM blob_cleanups WHERE next_attempt_at <= ?`, now.UTC().Format(time.RFC3339Nano))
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

// ListDueBlobCleanups returns pending cleanups and expired intents of one
// provider.
func (s *Store) ListDueBlobCleanups(ctx context.Context, providerID string, now time.Time, limit int) ([]domain.BlobCleanup, error) {
	rows, err := s.query(ctx, `SELECT `+blobCleanupColumns+` FROM blob_cleanups WHERE provider_account_id = ? AND next_attempt_at <= ? ORDER BY next_attempt_at ASC, id ASC LIMIT ?`, providerID, now.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return nil, err
	}
	return collectBlobCleanups(rows)
}

// ListBlobCleanups returns every recorded cleanup and write intent.
func (s *Store) ListBlobCleanups(ctx context.Context, limit int) ([]domain.BlobCleanup, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	rows, err := s.query(ctx, `SELECT `+blobCleanupColumns+` FROM blob_cleanups ORDER BY created_at ASC, id ASC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	return collectBlobCleanups(rows)
}

func collectBlobCleanups(rows *sql.Rows) ([]domain.BlobCleanup, error) {
	defer func() { _ = rows.Close() }()
	var jobs []domain.BlobCleanup
	for rows.Next() {
		job, err := scanBlobCleanup(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (s *Store) GetBlobCleanup(ctx context.Context, id string) (domain.BlobCleanup, error) {
	job, err := scanBlobCleanup(s.queryRow(ctx, `SELECT `+blobCleanupColumns+` FROM blob_cleanups WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return job, ErrNotFound
	}
	return job, err
}

// ClaimBlobCleanup takes exclusive ownership of job until leaseUntil. Claiming
// an expired intent turns it into a pending cleanup, after which no index commit
// can consume it any more.
func (s *Store) ClaimBlobCleanup(ctx context.Context, job domain.BlobCleanup, leaseUntil time.Time) (domain.BlobCleanup, bool, error) {
	claimed, err := s.ClaimBlobCleanups(ctx, []domain.BlobCleanup{job}, leaseUntil)
	if err != nil || len(claimed) == 0 {
		return job, false, err
	}
	return claimed[0], true, nil
}

// ClaimBlobCleanups claims each of jobs in one transaction and returns those
// that nobody else changed or claimed since they were read.
func (s *Store) ClaimBlobCleanups(ctx context.Context, jobs []domain.BlobCleanup, leaseUntil time.Time) ([]domain.BlobCleanup, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	var claimed []domain.BlobCleanup
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		for _, job := range slices.SortedFunc(slices.Values(jobs), func(a, b domain.BlobCleanup) int { return strings.Compare(a.ID, b.ID) }) {
			result, err := tx.ExecContext(ctx, s.rebind(`UPDATE blob_cleanups SET status = ?, attempts = attempts + 1, revision = revision + 1, next_attempt_at = ?, updated_at = ? WHERE id = ? AND revision = ? AND status = ?`),
				domain.BlobCleanupPending, formatOptionalTime(leaseUntil), now, job.ID, job.Revision, job.Status)
			if err != nil {
				return err
			}
			changed, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if changed != 1 {
				continue
			}
			job.Status = domain.BlobCleanupPending
			job.Attempts++
			job.Revision++
			claimed = append(claimed, job)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// FinishedBlobCleanup is a claimed cleanup that ran. Deleted reports that its
// blob was removed rather than kept because something references it.
type FinishedBlobCleanup struct {
	Job     domain.BlobCleanup
	Deleted bool
}

// CompleteBlobCleanup removes a finished cleanup. When the blob was deleted its
// bytes are released from the provider usage in the same transaction, so they
// are released exactly once. A cleanup that was enqueued again meanwhile stays.
func (s *Store) CompleteBlobCleanup(ctx context.Context, job domain.BlobCleanup, deleted bool) error {
	return s.CompleteBlobCleanups(ctx, []FinishedBlobCleanup{{Job: job, Deleted: deleted}})
}

// CompleteBlobCleanups is CompleteBlobCleanup for several cleanups in one
// transaction.
func (s *Store) CompleteBlobCleanups(ctx context.Context, finished []FinishedBlobCleanup) error {
	if len(finished) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		released := map[string]int64{}
		for _, done := range slices.SortedFunc(slices.Values(finished), func(a, b FinishedBlobCleanup) int { return strings.Compare(a.Job.ID, b.Job.ID) }) {
			job := done.Job
			result, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM blob_cleanups WHERE id = ? AND revision = ?`), job.ID, job.Revision)
			if err != nil {
				return err
			}
			// Recorded in the same transaction that drops the cleanup row, so an
			// inventory import always sees one of the two. BucketMux's own blobs
			// are never imported and need no tombstone.
			if done.Deleted && !strings.HasPrefix(job.RemoteKey, generatedKeyPrefix) {
				// Local blobs of older releases lie under the logical bucket
				// rather than the recorded remote bucket, so both are covered.
				for _, bucket := range []string{job.RemoteBucket, job.Bucket} {
					if err := s.recordBlobTombstone(ctx, tx, bucket, job.RemoteKey, time.Now().UTC()); err != nil {
						return err
					}
				}
			}
			changed, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if changed == 1 && done.Deleted {
				released[job.ProviderAccountID] += job.Size
			}
		}
		// Provider rows are locked after every cleanup row, and in a fixed order.
		for _, providerID := range slices.Sorted(maps.Keys(released)) {
			size := released[providerID]
			if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET used_bytes = CASE WHEN used_bytes < ? THEN 0 ELSE used_bytes - ? END, updated_at = ? WHERE id = ?`), size, size, time.Now().UTC().Format(time.RFC3339Nano), providerID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) FailBlobCleanup(ctx context.Context, job domain.BlobCleanup, cause string, nextAttempt time.Time) error {
	_, err := s.exec(ctx, `UPDATE blob_cleanups SET last_error = ?, next_attempt_at = ?, updated_at = ? WHERE id = ? AND revision = ?`, cause, formatOptionalTime(nextAttempt), time.Now().UTC().Format(time.RFC3339Nano), job.ID, job.Revision)
	return err
}

var blobReferenceTables = []string{"objects", "object_versions", "trash_objects", "object_replicas"}

// BlobReferences returns every current object, version, trash entry and replica,
// on any provider, whose stored remote key is one of remoteKeys. The result is a
// set of candidates: the caller compares physical locations.
//
// aliasSegment widens the search to every stored key containing it. Older
// releases let providers normalise keys, so differently spelled stored keys can
// name one blob. It scans the tables and is only meant for those legacy keys.
func (s *Store) BlobReferences(ctx context.Context, remoteKeys []string, aliasSegment string) ([]domain.ObjectRecord, error) {
	if len(remoteKeys) == 0 {
		return nil, nil
	}
	condition := `remote_key IN (` + strings.TrimSuffix(strings.Repeat("?,", len(remoteKeys)), ",") + `)`
	var parts []string
	var args []any
	for _, table := range blobReferenceTables {
		clause := `SELECT bucket, key, provider_account_id, remote_bucket, remote_key, size, checksum_sha256 FROM ` + table + ` WHERE remote_key <> '' AND (` + condition
		for _, key := range remoteKeys {
			args = append(args, key)
		}
		if aliasSegment != "" {
			clause += ` OR remote_key LIKE ?`
			args = append(args, "%"+aliasSegment+"%")
		}
		parts = append(parts, clause+`)`)
	}
	rows, err := s.query(ctx, strings.Join(parts, " UNION ALL "), args...)
	if err != nil {
		return nil, fmt.Errorf("find blob references: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var references []domain.ObjectRecord
	for rows.Next() {
		var record domain.ObjectRecord
		if err := rows.Scan(&record.Bucket, &record.Key, &record.ProviderAccountID, &record.RemoteBucket, &record.RemoteKey, &record.Size, &record.ChecksumSHA256); err != nil {
			return nil, err
		}
		references = append(references, record)
	}
	return references, rows.Err()
}

func (s *Store) inTx(ctx context.Context, apply func(*sql.Tx) error) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// txExpectOne runs a conditional write inside tx and returns otherwise unless it
// changed exactly one row.
func (s *Store) txExpectOne(ctx context.Context, tx *sql.Tx, otherwise error, query string, args ...any) error {
	result, err := tx.ExecContext(ctx, s.rebind(query), args...)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return otherwise
	}
	return nil
}
