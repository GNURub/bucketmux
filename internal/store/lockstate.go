package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/gnurub/bucketmux/internal/domain"
)

// Lock state is only ever changed or destroyed by a write conditional on the
// state its author validated. The database enforces it, so it holds across
// instances.

const lockMatch = `retention_mode = ? AND retain_until = ? AND legal_hold = ?`

func lockArgs(object domain.ObjectRecord) []any {
	return []any{object.RetentionMode, formatOptionalTime(object.RetainUntil), boolToInt(object.LegalHold)}
}

// VersionRefresh rewrites the attributes of a version while its lock state is
// still that of Expected.
type VersionRefresh struct {
	Expected, Next domain.ObjectRecord
}

// requireAttributeLock fails unless the current attributes of the key carry the
// lock state of object. The caller must hold the row lock of the current object.
func (s *Store) requireAttributeLock(ctx context.Context, tx *sql.Tx, object domain.ObjectRecord) error {
	var mode, retainUntil string
	var legalHold int
	err := tx.QueryRowContext(ctx, s.rebind(`SELECT retention_mode, retain_until, legal_hold FROM object_attributes WHERE bucket = ? AND key = ?`), object.Bucket, object.Key).Scan(&mode, &retainUntil, &legalHold)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if mode != object.RetentionMode || retainUntil != formatOptionalTime(object.RetainUntil) || legalHold != boolToInt(object.LegalHold) {
		return ErrGenerationConflict
	}
	return nil
}

// versionMissReason tells a version that changed from one that is gone.
func (s *Store) versionMissReason(ctx context.Context, tx *sql.Tx, bucket, key, versionID string) error {
	var count int
	if err := tx.QueryRowContext(ctx, s.rebind(`SELECT COUNT(*) FROM object_versions WHERE bucket = ? AND key = ? AND version_id = ?`), bucket, key, versionID).Scan(&count); err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return ErrGenerationConflict
}

var errNoRowChanged = errors.New("no row changed")

func (s *Store) deleteLockedVersion(ctx context.Context, tx *sql.Tx, bucket, key string, version domain.ObjectRecord) error {
	args := append([]any{bucket, key, version.VersionID}, lockArgs(version)...)
	err := s.txExpectOne(ctx, tx, errNoRowChanged, `DELETE FROM object_versions WHERE bucket = ? AND key = ? AND version_id = ? AND `+lockMatch, args...)
	if errors.Is(err, errNoRowChanged) {
		return s.versionMissReason(ctx, tx, bucket, key, version.VersionID)
	}
	return err
}

func (s *Store) updateVersionAttributes(ctx context.Context, tx *sql.Tx, expected, next domain.ObjectRecord) error {
	metadata, err := json.Marshal(nonNilStringMap(next.Metadata))
	if err != nil {
		return err
	}
	tags, err := json.Marshal(nonNilStringMap(next.Tags))
	if err != nil {
		return err
	}
	args := append([]any{string(metadata), string(tags)}, lockArgs(next)...)
	args = append(args, next.Bucket, next.Key, next.VersionID)
	err = s.txExpectOne(ctx, tx, errNoRowChanged, `UPDATE object_versions SET metadata_json = ?, tags_json = ?, retention_mode = ?, retain_until = ?, legal_hold = ? WHERE bucket = ? AND key = ? AND version_id = ? AND `+lockMatch, append(args, lockArgs(expected)...)...)
	if errors.Is(err, errNoRowChanged) {
		return s.versionMissReason(ctx, tx, next.Bucket, next.Key, next.VersionID)
	}
	return err
}

// RewriteObjectAttributes lets rewrite change the metadata, tags and lock state
// of a version: its version row and, while it is current, the current object.
// An empty versionID names the current object, which may be unversioned. The
// version "null" names a current object without a version when there is one,
// and the stored "null" row otherwise. A row that does not apply is nil.
//
// Both rows are locked before they are read, so rewrite decides on the committed
// state of every instance and a stale writer can never release a lock. rewrite
// must not use the store. ErrGenerationConflict asks the caller to try again.
func (s *Store) RewriteObjectAttributes(ctx context.Context, bucket, key, versionID string, rewrite func(current, version *domain.ObjectRecord) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// The current row is locked first, in the order index changes use.
		result, err := tx.ExecContext(ctx, s.rebind(`UPDATE objects SET replica_status = replica_status WHERE bucket = ? AND key = ?`), bucket, key)
		if err != nil {
			return err
		}
		locked, err := result.RowsAffected()
		if err != nil {
			return err
		}
		target := versionID
		if target == "null" && locked > 0 {
			current, err := s.currentAttributes(ctx, tx, bucket, key)
			if err != nil {
				return err
			}
			if current != nil && current.VersionID == "" {
				// The row lock keeps it current until the commit.
				target, versionID = "", ""
			}
		}
		if target == "" {
			current, err := s.currentAttributes(ctx, tx, bucket, key)
			if err != nil {
				return err
			}
			if current == nil {
				return ErrNotFound
			}
			target = current.VersionID
		}
		var version *domain.ObjectRecord
		var stored domain.ObjectRecord
		if target != "" {
			if err := s.txExpectOne(ctx, tx, ErrNotFound, `UPDATE object_versions SET legal_hold = legal_hold WHERE bucket = ? AND key = ? AND version_id = ?`, bucket, key, target); err != nil {
				return err
			}
			stored, err = scanObjectVersion(tx.QueryRowContext(ctx, s.rebind(objectVersionSelect+` WHERE bucket = ? AND key = ? AND version_id = ?`), bucket, key, target))
			if err != nil {
				return err
			}
			copied := stored
			version = &copied
		}
		// Read after the version lock: waiting for it may have let a restore
		// make this version current.
		current, err := s.currentAttributes(ctx, tx, bucket, key)
		if err != nil {
			return err
		}
		if current != nil && locked == 0 {
			return ErrGenerationConflict
		}
		if current != nil && current.VersionID != target {
			current = nil
		}
		if current == nil && versionID == "" {
			return ErrGenerationConflict
		}
		if err := rewrite(current, version); err != nil {
			return err
		}
		if version != nil {
			if err := s.updateVersionAttributes(ctx, tx, stored, *version); err != nil {
				return err
			}
		}
		if current == nil {
			return nil
		}
		return s.insertObjectAttributes(ctx, tx, *current)
	})
}

// currentAttributes returns the current object of a key with its attributes, or
// nil when there is none. Only the fields an attribute rewrite needs are set.
func (s *Store) currentAttributes(ctx context.Context, tx *sql.Tx, bucket, key string) (*domain.ObjectRecord, error) {
	object := domain.ObjectRecord{Bucket: bucket, Key: key}
	var metadata, tags, retainUntil, created string
	var legalHold int
	err := tx.QueryRowContext(ctx, s.rebind(`SELECT o.created_at, COALESCE(a.metadata_json, '{}'), COALESCE(a.tags_json, '{}'), COALESCE(a.version_id, ''), COALESCE(a.retention_mode, ''), COALESCE(a.retain_until, ''), COALESCE(a.legal_hold, 0) FROM objects o LEFT JOIN object_attributes a ON a.bucket = o.bucket AND a.key = o.key WHERE o.bucket = ? AND o.key = ?`), bucket, key).Scan(&created, &metadata, &tags, &object.VersionID, &object.RetentionMode, &retainUntil, &legalHold)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(metadata), &object.Metadata)
	_ = json.Unmarshal([]byte(tags), &object.Tags)
	if object.RetainUntil, err = parseLockTime(retainUntil); err != nil {
		return nil, err
	}
	object.CreatedAt = parseOptionalTime(created)
	object.LegalHold = legalHold == 1
	return &object, nil
}
