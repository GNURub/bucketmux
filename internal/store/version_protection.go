package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (s *Store) PutObjectVersion(ctx context.Context, object domain.ObjectRecord) error {
	query, args := objectVersionInsert(object)
	_, err := s.exec(ctx, query, args...)
	return err
}

func (s *Store) insertObjectVersion(ctx context.Context, tx *sql.Tx, object domain.ObjectRecord) error {
	query, args := objectVersionInsert(object)
	_, err := tx.ExecContext(ctx, s.rebind(query), args...)
	return err
}

func objectVersionInsert(object domain.ObjectRecord) (string, []any) {
	metadata, _ := json.Marshal(nonNilStringMap(object.Metadata))
	tags, _ := json.Marshal(nonNilStringMap(object.Tags))
	created := object.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}
	return `INSERT INTO object_versions (version_id, bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, metadata_json, tags_json, retention_mode, retain_until, legal_hold, is_delete_marker, created_at, s3_etag, headers_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(bucket, key, version_id) DO NOTHING`, []any{object.VersionID, object.Bucket, object.Key, object.ProviderAccountID, object.RemoteBucket, object.RemoteKey, object.Size, object.ContentType, object.ETag, object.ChecksumSHA256, string(metadata), string(tags), object.RetentionMode, formatOptionalTime(object.RetainUntil), boolToInt(object.LegalHold), boolToInt(object.IsDeleteMarker), created.UTC().Format(time.RFC3339Nano), object.S3ETag, encodeStringMap(object.Headers)}
}

func (s *Store) GetObjectVersion(ctx context.Context, bucket, key, versionID string) (domain.ObjectRecord, error) {
	object, err := scanObjectVersion(s.queryRow(ctx, objectVersionSelect+` WHERE bucket = ? AND key = ? AND version_id = ?`, bucket, key, versionID))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ObjectRecord{}, ErrNotFound
	}
	return object, err
}

func (s *Store) ListObjectVersions(ctx context.Context, bucket, prefix string, limit int) ([]domain.ObjectRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	rows, err := s.query(ctx, objectVersionSelect+` WHERE bucket = ? AND substr(key, 1, length(?)) = ? ORDER BY key ASC, created_at DESC LIMIT ?`, bucket, prefix, prefix, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var versions []domain.ObjectRecord
	for rows.Next() {
		object, err := scanObjectVersion(rows)
		if err != nil {
			return nil, err
		}
		versions = append(versions, object)
	}
	return versions, rows.Err()
}

func (s *Store) DeleteObjectVersion(ctx context.Context, bucket, key, versionID string) error {
	_, err := s.exec(ctx, `DELETE FROM object_versions WHERE bucket = ? AND key = ? AND version_id = ?`, bucket, key, versionID)
	return err
}

const objectVersionSelect = `SELECT bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, metadata_json, tags_json, version_id, retention_mode, retain_until, legal_hold, is_delete_marker, created_at, s3_etag, headers_json FROM object_versions`

func scanObjectVersion(row scanner) (domain.ObjectRecord, error) {
	var object domain.ObjectRecord
	var metadata, tags, retainUntil, created, headers string
	var legalHold, deleteMarker int
	err := row.Scan(&object.Bucket, &object.Key, &object.ProviderAccountID, &object.RemoteBucket, &object.RemoteKey, &object.Size, &object.ContentType, &object.ETag, &object.ChecksumSHA256, &metadata, &tags, &object.VersionID, &object.RetentionMode, &retainUntil, &legalHold, &deleteMarker, &created, &object.S3ETag, &headers)
	if err != nil {
		return object, err
	}
	_ = json.Unmarshal([]byte(metadata), &object.Metadata)
	_ = json.Unmarshal([]byte(tags), &object.Tags)
	object.Headers = decodeStringMap(headers)
	if object.RetainUntil, err = parseLockTime(retainUntil); err != nil {
		return object, err
	}
	object.LegalHold = legalHold == 1
	object.IsDeleteMarker = deleteMarker == 1
	object.CreatedAt = parseOptionalTime(created)
	object.UpdatedAt = object.CreatedAt
	object.ReplicaStatus = "none"
	return object, nil
}

func (s *Store) PutTrashObject(ctx context.Context, trash domain.TrashRecord) error {
	query, args := trashObjectInsert(trash)
	_, err := s.exec(ctx, query, args...)
	return err
}

func (s *Store) insertTrashObject(ctx context.Context, tx *sql.Tx, trash domain.TrashRecord) error {
	query, args := trashObjectInsert(trash)
	_, err := tx.ExecContext(ctx, s.rebind(query), args...)
	return err
}

func trashObjectInsert(trash domain.TrashRecord) (string, []any) {
	metadata, _ := json.Marshal(nonNilStringMap(trash.Object.Metadata))
	tags, _ := json.Marshal(nonNilStringMap(trash.Object.Tags))
	return `INSERT INTO trash_objects (id, bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, metadata_json, tags_json, deleted_at, purge_after, s3_etag, headers_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, []any{trash.ID, trash.Object.Bucket, trash.Object.Key, trash.Object.ProviderAccountID, trash.Object.RemoteBucket, trash.Object.RemoteKey, trash.Object.Size, trash.Object.ContentType, trash.Object.ETag, trash.Object.ChecksumSHA256, string(metadata), string(tags), trash.DeletedAt.UTC().Format(time.RFC3339Nano), trash.PurgeAfter.UTC().Format(time.RFC3339Nano), trash.Object.S3ETag, encodeStringMap(trash.Object.Headers)}
}

func (s *Store) GetTrashObject(ctx context.Context, id string) (domain.TrashRecord, error) {
	trash, err := scanTrashObject(s.queryRow(ctx, trashObjectSelect+` WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.TrashRecord{}, ErrNotFound
	}
	return trash, err
}

func (s *Store) ListTrashObjects(ctx context.Context, limit int) ([]domain.TrashRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.query(ctx, trashObjectSelect+` ORDER BY deleted_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var result []domain.TrashRecord
	for rows.Next() {
		trash, err := scanTrashObject(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, trash)
	}
	return result, rows.Err()
}

// ListTrashObjectsDue returns the entries due at now that sort after the last
// entry of the previous page; a zero after starts at the beginning.
func (s *Store) ListTrashObjectsDue(ctx context.Context, now time.Time, after domain.TrashRecord, limit int) ([]domain.TrashRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	cursor := formatOptionalTime(after.PurgeAfter)
	return s.listTrash(ctx, ` WHERE purge_after <= ? AND (purge_after > ? OR (purge_after = ? AND id > ?)) ORDER BY purge_after ASC, id ASC LIMIT ?`, now.UTC().Format(time.RFC3339Nano), cursor, cursor, after.ID, limit)
}

// ListTrashObjectsForLifecycle pages like ListTrashObjectsDue, by deletion date.
func (s *Store) ListTrashObjectsForLifecycle(ctx context.Context, bucket, prefix string, deletedBefore time.Time, after domain.TrashRecord, limit int) ([]domain.TrashRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	cursor := formatOptionalTime(after.DeletedAt)
	return s.listTrash(ctx, ` WHERE bucket = ? AND substr(key, 1, length(?)) = ? AND deleted_at <= ? AND (deleted_at > ? OR (deleted_at = ? AND id > ?)) ORDER BY deleted_at ASC, id ASC LIMIT ?`, bucket, prefix, prefix, deletedBefore.UTC().Format(time.RFC3339Nano), cursor, cursor, after.ID, limit)
}

func (s *Store) listTrash(ctx context.Context, clause string, args ...any) ([]domain.TrashRecord, error) {
	rows, err := s.query(ctx, trashObjectSelect+clause, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var result []domain.TrashRecord
	for rows.Next() {
		trash, err := scanTrashObject(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, trash)
	}
	return result, rows.Err()
}

func (s *Store) DeleteTrashObject(ctx context.Context, id string) error {
	_, err := s.exec(ctx, `DELETE FROM trash_objects WHERE id = ?`, id)
	return err
}

const trashObjectSelect = `SELECT id, bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, metadata_json, tags_json, deleted_at, purge_after, s3_etag, headers_json FROM trash_objects`

func scanTrashObject(row scanner) (domain.TrashRecord, error) {
	var trash domain.TrashRecord
	var metadata, tags, deleted, purge, headers string
	err := row.Scan(&trash.ID, &trash.Object.Bucket, &trash.Object.Key, &trash.Object.ProviderAccountID, &trash.Object.RemoteBucket, &trash.Object.RemoteKey, &trash.Object.Size, &trash.Object.ContentType, &trash.Object.ETag, &trash.Object.ChecksumSHA256, &metadata, &tags, &deleted, &purge, &trash.Object.S3ETag, &headers)
	if err != nil {
		return trash, err
	}
	_ = json.Unmarshal([]byte(metadata), &trash.Object.Metadata)
	_ = json.Unmarshal([]byte(tags), &trash.Object.Tags)
	trash.Object.Headers = decodeStringMap(headers)
	trash.DeletedAt = parseOptionalTime(deleted)
	trash.PurgeAfter = parseOptionalTime(purge)
	trash.Object.CreatedAt = trash.DeletedAt
	trash.Object.UpdatedAt = trash.DeletedAt
	trash.Object.ReplicaStatus = "none"
	return trash, nil
}
