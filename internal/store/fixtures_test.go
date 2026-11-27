package store

import (
	"context"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// These writes are unconditional: they skip lock checks, generation checks and
// blob cleanup. They exist only to build and reset fixtures; production code
// must use ApplyObjectChange and the other conditional writes.

// PutObject writes an index row unconditionally and releases no blob. Object
// lifecycle changes must use ApplyObjectChange.
func (s *Store) PutObject(ctx context.Context, obj domain.ObjectRecord) error {
	now := time.Now().UTC()
	if obj.CreatedAt.IsZero() {
		obj.CreatedAt = now
	}
	obj.UpdatedAt = now
	_, err := s.exec(ctx, objectInsert+`
ON CONFLICT(bucket, key) DO UPDATE SET
  provider_account_id=excluded.provider_account_id,
  remote_bucket=excluded.remote_bucket,
  remote_key=excluded.remote_key,
  size=excluded.size,
  content_type=excluded.content_type,
  etag=excluded.etag,
  checksum_sha256=excluded.checksum_sha256,
  replica_status=excluded.replica_status,
  generation=excluded.generation,
  updated_at=excluded.updated_at,
  s3_etag=excluded.s3_etag,
  headers_json=excluded.headers_json,
  attributes_blob=excluded.attributes_blob`, objectRow(obj)...)
	return err
}

// DeleteObject removes the current index entry of a key together with its
// attributes, so a later object cannot inherit its version or lock state.
func (s *Store) DeleteObject(ctx context.Context, bucket, key string) error {
	if _, err := s.exec(ctx, `DELETE FROM objects WHERE bucket = ? AND key = ?`, bucket, key); err != nil {
		return err
	}
	_, err := s.exec(ctx, `DELETE FROM object_attributes WHERE bucket = ? AND key = ?`, bucket, key)
	return err
}

func (s *Store) UpsertObjectReplica(ctx context.Context, replica domain.ObjectReplica) error {
	query, args := replicaUpsert(replica)
	_, err := s.exec(ctx, query, args...)
	return err
}

func (s *Store) AddProviderUsage(ctx context.Context, providerID string, delta int64) error {
	_, err := s.exec(ctx, `UPDATE provider_accounts SET used_bytes = CASE WHEN used_bytes + ? < 0 THEN 0 ELSE used_bytes + ? END, updated_at = ? WHERE id = ?`, delta, delta, time.Now().UTC().Format(time.RFC3339Nano), providerID)
	return err
}

func (s *Store) PutObjectVersion(ctx context.Context, object domain.ObjectRecord) error {
	query, args := objectVersionInsert(object)
	_, err := s.exec(ctx, query, args...)
	return err
}

func (s *Store) PutTrashObject(ctx context.Context, trash domain.TrashRecord) error {
	query, args := trashObjectInsert(trash)
	_, err := s.exec(ctx, query, args...)
	return err
}

func (s *Store) PutObjectAttributes(ctx context.Context, object domain.ObjectRecord) error {
	query, args, err := objectAttributesUpsert(object)
	if err != nil {
		return err
	}
	_, err = s.exec(ctx, query, args...)
	return err
}
