package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// ErrGenerationConflict reports that the indexed state changed after the caller
// read it, so nothing was written.
var ErrGenerationConflict = errors.New("object changed concurrently")

// ObjectChange is one atomic change of the index entries of a key. Every blob
// that loses a reference is enqueued for cleanup in the same transaction; the
// cleanup deletes it only once nothing references it any more.
type ObjectChange struct {
	Bucket, Key string

	// Current is the generation the caller read and Next replaces it. A nil
	// Current requires the key to be absent. A nil Next removes Current. When
	// both are nil the current object is left alone.
	Current *domain.ObjectRecord
	Next    *domain.ObjectRecord

	AddVersions []domain.ObjectRecord
	// RequireVersionID names a version that must still exist and still carry
	// the lock state of Next.
	RequireVersionID string
	// RemoveVersion is removed only while its lock state is the one given.
	RemoveVersion  *domain.ObjectRecord
	RefreshVersion *VersionRefresh
	AddTrash       *domain.TrashRecord
	// AddReplacedTrash keeps the "null" version a delete replaces.
	AddReplacedTrash *domain.TrashRecord
	RemoveTrash      *domain.TrashRecord
	// ReplicaTargets receive a pending replica of Next.
	ReplicaTargets []string
	// Placement, set when ReplicaTargets were decided for Next, makes the change
	// fail with ErrPlacementChanged once the bucket has another placement. The
	// bucket check reads it, so it costs no statement.
	Placement *PlacementGuard
	// IntentID is the write intent of the blob of Next. Consuming it proves
	// that no cleanup claimed the blob, so it needs no renewal before this.
	IntentID string
	// Reservation is the capacity reservation of the blob of Next. Committing
	// it with the index change counts the bytes exactly when they are indexed.
	Reservation *ReservationCommit
}

// ReservationCommit turns a capacity reservation into Bytes of provider usage.
type ReservationCommit struct {
	ID    string
	Bytes int64
}

// ErrReservationLost reports that a capacity reservation expired before the
// commit of its upload.
var ErrReservationLost = errors.New("provider capacity reservation expired before the index commit")

// ApplyObjectChange applies change in one transaction. It returns the IDs of the
// cleanups it enqueued.
func (s *Store) ApplyObjectChange(ctx context.Context, change ObjectChange) ([]string, error) {
	var cleanups []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var released []domain.ObjectRecord
		if change.IntentID != "" {
			if err := s.txExpectOne(ctx, tx, ErrBlobIntentLost, `DELETE FROM blob_cleanups WHERE id = ? AND status = ?`, change.IntentID, domain.BlobCleanupIntent); err != nil {
				return err
			}
		}
		if change.Current != nil || change.Next != nil {
			if current := change.Current; current != nil {
				// The row lock is taken first, and the attributes are read
				// before the swap, which removes them along with the object.
				if err := s.txExpectOne(ctx, tx, ErrGenerationConflict, `UPDATE objects SET replica_status = replica_status WHERE `+generationMatch, generationArgs(*current)...); err != nil {
					return err
				}
				if err := s.requireAttributeLock(ctx, tx, *current); err != nil {
					return err
				}
			}
			if err := s.swapCurrentObject(ctx, tx, change.Current, change.Next); err != nil {
				return err
			}
			if err := s.replaceDependentRows(ctx, tx, change, &released); err != nil {
				return err
			}
		}
		if change.RequireVersionID != "" {
			if change.Next == nil {
				return errors.New("a required version needs the object that restores it")
			}
			args := append([]any{change.Bucket, change.Key, change.RequireVersionID}, lockArgs(*change.Next)...)
			if err := s.txExpectOne(ctx, tx, ErrGenerationConflict, `UPDATE object_versions SET legal_hold = legal_hold WHERE bucket = ? AND key = ? AND version_id = ? AND `+lockMatch, args...); err != nil {
				return err
			}
		}
		if refresh := change.RefreshVersion; refresh != nil {
			if err := s.updateVersionAttributes(ctx, tx, refresh.Expected, refresh.Next); err != nil {
				return err
			}
		}
		for _, version := range change.AddVersions {
			if err := s.insertObjectVersion(ctx, tx, version); err != nil {
				return err
			}
		}
		if version := change.RemoveVersion; version != nil {
			if err := s.deleteLockedVersion(ctx, tx, change.Bucket, change.Key, *version); err != nil {
				return err
			}
			if change.Current == nil {
				if err := s.requireNotCurrentVersion(ctx, tx, change.Bucket, change.Key, version.VersionID); err != nil {
					return err
				}
			}
			released = append(released, *version)
		}
		for _, trash := range []*domain.TrashRecord{change.AddTrash, change.AddReplacedTrash} {
			if trash == nil {
				continue
			}
			if err := s.insertTrashObject(ctx, tx, *trash); err != nil {
				return err
			}
		}
		if trash := change.RemoveTrash; trash != nil {
			if err := s.txExpectOne(ctx, tx, ErrNotFound, `DELETE FROM trash_objects WHERE id = ?`, trash.ID); err != nil {
				return err
			}
			released = append(released, trash.Object)
		}
		if change.Next != nil || len(change.AddVersions) > 0 || change.AddTrash != nil {
			if err := s.requireBucketForChange(ctx, tx, change); err != nil {
				return err
			}
		}
		var err error
		if cleanups, err = s.releaseBlobs(ctx, tx, released); err != nil {
			return err
		}
		if change.Reservation == nil {
			return nil
		}
		// Last, so that the provider row, which every upload updates, stays
		// locked as briefly as possible.
		err = s.commitReservation(ctx, tx, change.Reservation.ID, change.Reservation.Bytes)
		if errors.Is(err, ErrNotFound) {
			return ErrReservationLost
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return cleanups, nil
}

// requireBucketForChange is requireBucket, also holding the bucket to the
// placement guard of change.
func (s *Store) requireBucketForChange(ctx context.Context, tx *sql.Tx, change ObjectChange) error {
	if change.Placement == nil {
		return s.requireBucket(ctx, tx, change.Bucket)
	}
	err := s.guardPlacement(ctx, tx, change.Bucket, *change.Placement)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrNoSuchBucket, change.Bucket)
	}
	return err
}

// requireNotCurrentVersion fails when the version is the current object, which
// a concurrent restore may have made it. It must run after the version row was
// deleted, in its own statement: a restore locks that row before it commits, so
// either the restore finds the row gone or, under READ COMMITTED, this later
// statement sees what the restore committed.
func (s *Store) requireNotCurrentVersion(ctx context.Context, tx *sql.Tx, bucket, key, versionID string) error {
	var count int
	if err := tx.QueryRowContext(ctx, s.rebind(`SELECT COUNT(*) FROM object_attributes WHERE bucket = ? AND key = ? AND version_id = ?`), bucket, key, versionID).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return ErrGenerationConflict
	}
	return nil
}

// generationMatch identifies one indexed generation at one physical location.
// Rows written by older releases have an empty generation and are told apart by
// their location and ETag.
const generationMatch = `bucket = ? AND key = ? AND generation = ? AND provider_account_id = ? AND remote_bucket = ? AND remote_key = ? AND etag = ?`

func generationArgs(object domain.ObjectRecord) []any {
	return []any{object.Bucket, object.Key, object.Generation, object.ProviderAccountID, object.RemoteBucket, object.RemoteKey, object.ETag}
}

func (s *Store) swapCurrentObject(ctx context.Context, tx *sql.Tx, current, next *domain.ObjectRecord) error {
	if next == nil {
		return s.txExpectOne(ctx, tx, ErrGenerationConflict, `DELETE FROM objects WHERE `+generationMatch, generationArgs(*current)...)
	}
	now := time.Now().UTC()
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = now
	}
	if current == nil {
		return s.txExpectOne(ctx, tx, ErrGenerationConflict, objectInsert+` ON CONFLICT(bucket, key) DO NOTHING`, objectRow(*next)...)
	}
	args := []any{next.ProviderAccountID, next.RemoteBucket, next.RemoteKey, next.Size, next.ContentType, next.ETag, next.ChecksumSHA256, next.ReplicaStatus, next.Generation, next.UpdatedAt.Format(time.RFC3339Nano), next.S3ETag, encodeStringMap(next.Headers), attributesBlob(*next)}
	return s.txExpectOne(ctx, tx, ErrGenerationConflict, `UPDATE objects SET provider_account_id = ?, remote_bucket = ?, remote_key = ?, size = ?, content_type = ?, etag = ?, checksum_sha256 = ?, replica_status = ?, generation = ?, updated_at = ?, s3_etag = ?, headers_json = ?, attributes_blob = ? WHERE `+generationMatch, append(args, generationArgs(*current)...)...)
}

// replaceDependentRows rewrites the rows that belong to the current generation:
// attributes, embeddings and replicas.
func (s *Store) replaceDependentRows(ctx context.Context, tx *sql.Tx, change ObjectChange, released *[]domain.ObjectRecord) error {
	if current := change.Current; current != nil {
		if change.Next == nil || !sameBlob(*current, *change.Next) {
			*released = append(*released, *current)
		}
		if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM object_embeddings WHERE bucket = ? AND key = ?`), change.Bucket, change.Key); err != nil {
			return fmt.Errorf("invalidate object embeddings: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM object_attributes WHERE bucket = ? AND key = ?`), change.Bucket, change.Key); err != nil {
		return err
	}
	replicas, err := s.takeReplicas(ctx, tx, replicasOfObject, change.Bucket, change.Key)
	if err != nil {
		return err
	}
	*released = append(*released, replicas...)
	next := change.Next
	if next == nil {
		return nil
	}
	if hasPersistentAttributes(*next) {
		if err := s.insertObjectAttributes(ctx, tx, *next); err != nil {
			return err
		}
	}
	for _, target := range change.ReplicaTargets {
		replica := domain.ObjectReplica{Bucket: next.Bucket, Key: next.Key, ProviderAccountID: target, Generation: next.Generation, Size: next.Size, ChecksumSHA256: next.ChecksumSHA256, Status: "pending", MaxAttempts: 5}
		query, args := replicaUpsert(replica)
		if _, err := tx.ExecContext(ctx, s.rebind(query), args...); err != nil {
			return err
		}
	}
	return nil
}

func sameBlob(a, b domain.ObjectRecord) bool {
	return a.ProviderAccountID == b.ProviderAccountID && a.RemoteBucket == b.RemoteBucket && a.RemoteKey == b.RemoteKey
}

const (
	// replicasOfObject and oneReplica are the conditions takeReplicas is given.
	replicasOfObject = `bucket = ? AND key = ?`
	oneReplica       = `bucket = ? AND key = ? AND provider_account_id = ?`

	takeReplicasSelect = `SELECT bucket, key, provider_account_id, remote_bucket, remote_key, size, checksum_sha256, status, failed_since FROM object_replicas WHERE `
	takeReplicasDelete = `DELETE FROM object_replicas WHERE `
	lockReplicaQuery   = `UPDATE object_replicas SET status = status WHERE ` + oneReplica
	updateReplicaQuery = `UPDATE object_replicas SET status = ?, error = ?, attempts = ?, max_attempts = ?, next_attempt_at = ?, failed_since = ?, updated_at = ? WHERE ` + oneReplica + ` AND generation = ? AND status <> 'succeeded'`
)

// takeReplicas deletes the matching replica rows and returns their blobs. A row
// that failed may have an alert, which ends with it: only a row that records a
// failure has an open one. Rows that never failed cost no statement.
func (s *Store) takeReplicas(ctx context.Context, tx *sql.Tx, where string, args ...any) ([]domain.ObjectRecord, error) {
	rows, err := tx.QueryContext(ctx, s.rebind(takeReplicasSelect+where), args...)
	if err != nil {
		return nil, err
	}
	var blobs []domain.ObjectRecord
	var alerts []string
	for rows.Next() {
		var record domain.ObjectRecord
		var status, failedSince string
		if err := rows.Scan(&record.Bucket, &record.Key, &record.ProviderAccountID, &record.RemoteBucket, &record.RemoteKey, &record.Size, &record.ChecksumSHA256, &status, &failedSince); err != nil {
			_ = rows.Close()
			return nil, err
		}
		blobs = append(blobs, record)
		if failedSince != "" || status == "failed" {
			alerts = append(alerts, domain.ReplicaAlertKey(record.Bucket, record.Key, record.ProviderAccountID))
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	if len(blobs) == 0 {
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx, s.rebind(takeReplicasDelete+where), args...); err != nil {
		return nil, err
	}
	slices.Sort(alerts)
	for _, alert := range alerts {
		if _, err := tx.ExecContext(ctx, s.rebind(resolveAlertQuery), resolveAlertArgs(alert)...); err != nil {
			return nil, fmt.Errorf("resolve replica alert: %w", err)
		}
	}
	return blobs, nil
}

// Relocation moves the content of the current generation to another blob.
type Relocation struct {
	From, To domain.ObjectRecord
	IntentID string
	// RepointVersions also moves the versions stored in the old blob, which is
	// only right when that blob is lost.
	RepointVersions bool
	// ReplicaTargets receive a pending replica of To unless they have a row of
	// this key already.
	ReplicaTargets []string
	// Placement is as in ObjectChange, except that a missing bucket has none.
	Placement *PlacementGuard
}

// RelocateObject repoints the index only while it still holds From. The content
// generation is unchanged, so replicas on other providers stay valid. A replica
// on the destination provider is superseded by the new primary.
//
// Moving content keeps the ETag clients know: it is the one computed from the
// row that was read, which for rows of older releases is not a stored value and
// must never become a raw provider ETag such as a delivery URL.
func (s *Store) RelocateObject(ctx context.Context, move Relocation) ([]string, error) {
	var cleanups []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, ErrBlobIntentLost, `DELETE FROM blob_cleanups WHERE id = ? AND status = ?`, move.IntentID, domain.BlobCleanupIntent); err != nil {
			return err
		}
		to := move.To
		// The destination carries the client attributes of the moved content.
		to.Headers = move.From.Headers
		args := []any{to.ProviderAccountID, to.RemoteBucket, to.RemoteKey, to.Size, to.ContentType, to.ETag, to.ChecksumSHA256, move.From.ClientETag(), encodeStringMap(to.Headers), attributesBlob(to)}
		if err := s.txExpectOne(ctx, tx, ErrGenerationConflict, `UPDATE objects SET provider_account_id = ?, remote_bucket = ?, remote_key = ?, size = ?, content_type = ?, etag = ?, checksum_sha256 = ?, s3_etag = ?, headers_json = ?, attributes_blob = ? WHERE `+generationMatch, append(args, generationArgs(move.From)...)...); err != nil {
			return err
		}
		if guard := move.Placement; guard != nil {
			err := s.guardPlacement(ctx, tx, to.Bucket, *guard)
			if errors.Is(err, ErrNotFound) && guard.Expected == nil {
				err = nil
			}
			if err != nil {
				return err
			}
		}
		released, err := s.takeReplicas(ctx, tx, oneReplica, to.Bucket, to.Key, to.ProviderAccountID)
		if err != nil {
			return err
		}
		for _, target := range move.ReplicaTargets {
			query, args := replicaInsert(domain.ObjectReplica{Bucket: to.Bucket, Key: to.Key, ProviderAccountID: target, Generation: move.From.Generation, Size: to.Size, ChecksumSHA256: to.ChecksumSHA256, Status: "pending", MaxAttempts: 5})
			if _, err := tx.ExecContext(ctx, s.rebind(query+` ON CONFLICT(bucket, key, provider_account_id) DO NOTHING`), args...); err != nil {
				return fmt.Errorf("record owed replica: %w", err)
			}
		}
		if move.RepointVersions {
			if err := s.repointVersions(ctx, tx, move.From, to); err != nil {
				return err
			}
		}
		cleanups, err = s.releaseBlobs(ctx, tx, append(released, move.From))
		return err
	})
	if err != nil {
		return nil, err
	}
	return cleanups, nil
}

// repointVersions moves the versions stored in the lost blob of from to to,
// keeping the client ETag each of them has.
func (s *Store) repointVersions(ctx context.Context, tx *sql.Tx, from, to domain.ObjectRecord) error {
	const sameVersionBlob = ` WHERE bucket = ? AND key = ? AND provider_account_id = ? AND remote_bucket = ? AND remote_key = ?`
	location := []any{from.Bucket, from.Key, from.ProviderAccountID, from.RemoteBucket, from.RemoteKey}
	rows, err := tx.QueryContext(ctx, s.rebind(objectVersionSelect+sameVersionBlob), location...)
	if err != nil {
		return err
	}
	var versions []domain.ObjectRecord
	for rows.Next() {
		version, err := scanObjectVersion(rows)
		if err != nil {
			_ = rows.Close()
			return err
		}
		versions = append(versions, version)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, version := range versions {
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE object_versions SET provider_account_id = ?, remote_bucket = ?, remote_key = ?, etag = ?, s3_etag = ?`+sameVersionBlob+` AND version_id = ?`),
			append(append([]any{to.ProviderAccountID, to.RemoteBucket, to.RemoteKey, to.ETag, version.ClientETag()}, location...), version.VersionID)...); err != nil {
			return err
		}
	}
	return nil
}

// lockGeneration takes the row lock of the current object, failing unless it
// still holds generation. Replica writes use it to serialise with index changes.
func (s *Store) lockGeneration(ctx context.Context, tx *sql.Tx, bucket, key, generation, excludedProviderID string) error {
	return s.txExpectOne(ctx, tx, ErrGenerationConflict, `UPDATE objects SET replica_status = replica_status WHERE bucket = ? AND key = ? AND generation = ? AND provider_account_id <> ?`, bucket, key, generation, excludedProviderID)
}

// CommitObjectReplica records a copy of replica.Generation, and only while that
// is still the current generation held by another provider. requireRow also
// demands that the replica was not removed while it was being copied.
func (s *Store) CommitObjectReplica(ctx context.Context, replica domain.ObjectReplica, requireRow bool, intentID string) ([]string, error) {
	var cleanups []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.txExpectOne(ctx, tx, ErrBlobIntentLost, `DELETE FROM blob_cleanups WHERE id = ? AND status = ?`, intentID, domain.BlobCleanupIntent); err != nil {
			return err
		}
		if err := s.lockGeneration(ctx, tx, replica.Bucket, replica.Key, replica.Generation, replica.ProviderAccountID); err != nil {
			return err
		}
		previous, err := s.takeReplicas(ctx, tx, oneReplica, replica.Bucket, replica.Key, replica.ProviderAccountID)
		if err != nil {
			return err
		}
		if requireRow && len(previous) == 0 {
			return ErrGenerationConflict
		}
		query, args := replicaUpsert(replica)
		if _, err := tx.ExecContext(ctx, s.rebind(query), args...); err != nil {
			return err
		}
		cleanups, err = s.releaseBlobs(ctx, tx, previous)
		return err
	})
	if err != nil {
		return nil, err
	}
	return cleanups, nil
}

// RemoveObjectReplica deletes one replica row and enqueues its blob.
func (s *Store) RemoveObjectReplica(ctx context.Context, bucket, key, providerID string) ([]string, error) {
	var cleanups []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// Writing first avoids a read-to-write transaction upgrade.
		if _, err := tx.ExecContext(ctx, s.rebind(lockReplicaQuery), bucket, key, providerID); err != nil {
			return err
		}
		removed, err := s.takeReplicas(ctx, tx, oneReplica, bucket, key, providerID)
		if err != nil {
			return err
		}
		cleanups, err = s.releaseBlobs(ctx, tx, removed)
		return err
	})
	if err != nil {
		return nil, err
	}
	return cleanups, nil
}

// releaseBlobs enqueues a cleanup for each blob that lost a reference.
func (s *Store) releaseBlobs(ctx context.Context, tx *sql.Tx, records []domain.ObjectRecord) ([]string, error) {
	// Every transaction that locks several cleanup rows takes them in ID order.
	records = slices.SortedStableFunc(slices.Values(records), func(a, b domain.ObjectRecord) int { return strings.Compare(blobCleanupID(a), blobCleanupID(b)) })
	var cleanups []string
	for _, record := range records {
		if record.RemoteKey == "" {
			continue
		}
		id := blobCleanupID(record)
		if err := s.enqueueBlobCleanup(ctx, tx, id, record); err != nil {
			return nil, err
		}
		cleanups = append(cleanups, id)
	}
	return cleanups, nil
}

// blobCleanupID deduplicates the cleanups of one blob, so that its bytes are
// released once. Keys written by older releases are distinguished by logical
// bucket, which was part of the blob path or was written once per bucket.
func blobCleanupID(record domain.ObjectRecord) string {
	logicalBucket := record.Bucket
	if strings.HasPrefix(record.RemoteKey, "bucketmux-blobs/") {
		logicalBucket = ""
	}
	digest := sha256.Sum256([]byte(strings.Join([]string{record.ProviderAccountID, record.RemoteBucket, record.RemoteKey, logicalBucket}, "\x00")))
	return "blob-" + hex.EncodeToString(digest[:16])
}

// UpdateObjectReplicaState records the outcome of a failed attempt. It never
// creates a row, touches another generation or downgrades a finished replica,
// and reports whether it applied.
func (s *Store) UpdateObjectReplicaState(ctx context.Context, replica domain.ObjectReplica) (bool, error) {
	return s.execOne(ctx, updateReplicaQuery,
		replica.Status, replica.Error, replica.Attempts, replica.MaxAttempts, formatOptionalTime(replica.NextAttemptAt), formatOptionalTime(replica.FailedSince), time.Now().UTC().Format(time.RFC3339Nano),
		replica.Bucket, replica.Key, replica.ProviderAccountID, replica.Generation)
}

// SetObjectReplicaStatus changes only the replication summary of a generation.
func (s *Store) SetObjectReplicaStatus(ctx context.Context, bucket, key, generation, status string) error {
	_, err := s.exec(ctx, `UPDATE objects SET replica_status = ? WHERE bucket = ? AND key = ? AND generation = ?`, status, bucket, key, generation)
	return err
}
