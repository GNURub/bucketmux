package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (s *Store) PutObjectAttributes(ctx context.Context, object domain.ObjectRecord) error {
	query, args, err := objectAttributesUpsert(object)
	if err != nil {
		return err
	}
	_, err = s.exec(ctx, query, args...)
	return err
}

// PutCurrentObjectAttributes writes the attributes of the current object only
// while object.Generation is still current and the lock state is unchanged, so
// that a slow writer can neither attach version or lock state to different
// content nor release a lock. RewriteObjectAttributes changes lock state. The
// row of the current version gets the same metadata and tags in the same
// transaction, so that restoring it loses nothing.
func (s *Store) PutCurrentObjectAttributes(ctx context.Context, object domain.ObjectRecord) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// No provider has an empty ID, so only the generation is compared.
		if err := s.lockGeneration(ctx, tx, object.Bucket, object.Key, object.Generation, ""); err != nil {
			return err
		}
		if err := s.requireAttributeLock(ctx, tx, object); err != nil {
			return err
		}
		if err := s.insertObjectAttributes(ctx, tx, object); err != nil {
			return err
		}
		if object.VersionID == "" {
			return nil
		}
		metadata, err := json.Marshal(nonNilStringMap(object.Metadata))
		if err != nil {
			return err
		}
		tags, err := json.Marshal(nonNilStringMap(object.Tags))
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.rebind(`UPDATE object_versions SET metadata_json = ?, tags_json = ? WHERE bucket = ? AND key = ? AND version_id = ?`), string(metadata), string(tags), object.Bucket, object.Key, object.VersionID)
		return err
	})
}

func (s *Store) insertObjectAttributes(ctx context.Context, tx *sql.Tx, object domain.ObjectRecord) error {
	query, args, err := objectAttributesUpsert(object)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.rebind(query), args...)
	return err
}

// hasPersistentAttributes reports whether an attributes row carries state: a
// missing row already hydrates to the same empty values.
func hasPersistentAttributes(object domain.ObjectRecord) bool {
	return len(object.Metadata) > 0 || len(object.Tags) > 0 || object.VersionID != "" || object.RetentionMode != "" || !object.RetainUntil.IsZero() || object.LegalHold
}

func objectAttributesUpsert(object domain.ObjectRecord) (string, []any, error) {
	metadata, err := json.Marshal(nonNilStringMap(object.Metadata))
	if err != nil {
		return "", nil, err
	}
	tags, err := json.Marshal(nonNilStringMap(object.Tags))
	if err != nil {
		return "", nil, err
	}
	return `INSERT INTO object_attributes (bucket, key, metadata_json, tags_json, version_id, retention_mode, retain_until, legal_hold, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(bucket, key) DO UPDATE SET metadata_json=excluded.metadata_json, tags_json=excluded.tags_json, version_id=excluded.version_id, retention_mode=excluded.retention_mode, retain_until=excluded.retain_until, legal_hold=excluded.legal_hold, updated_at=excluded.updated_at`, []any{object.Bucket, object.Key, string(metadata), string(tags), object.VersionID, object.RetentionMode, formatOptionalTime(object.RetainUntil), boolToInt(object.LegalHold), time.Now().UTC().Format(time.RFC3339Nano)}, nil
}

func (s *Store) HydrateObjectAttributes(ctx context.Context, object *domain.ObjectRecord) error {
	var metadata, tags, retainUntil string
	var legalHold int
	err := s.queryRow(ctx, `SELECT metadata_json, tags_json, version_id, retention_mode, retain_until, legal_hold FROM object_attributes WHERE bucket = ? AND key = ?`, object.Bucket, object.Key).Scan(&metadata, &tags, &object.VersionID, &object.RetentionMode, &retainUntil, &legalHold)
	if errors.Is(err, sql.ErrNoRows) {
		object.Metadata = map[string]string{}
		object.Tags = map[string]string{}
		return nil
	}
	if err != nil {
		return err
	}
	_ = json.Unmarshal([]byte(metadata), &object.Metadata)
	_ = json.Unmarshal([]byte(tags), &object.Tags)
	if object.RetainUntil, err = parseLockTime(retainUntil); err != nil {
		return err
	}
	object.LegalHold = legalHold == 1
	return nil
}

func nonNilStringMap(value map[string]string) map[string]string {
	if value == nil {
		return map[string]string{}
	}
	return value
}
