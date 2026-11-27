package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// CreateBucket inserts a bucket only when its name is free. It reports false,
// leaving the stored settings untouched, when the bucket already exists.
func (s *Store) CreateBucket(ctx context.Context, b domain.Bucket) (bool, error) {
	args, err := bucketRow(b)
	if err != nil {
		return false, err
	}
	return s.execOne(ctx, bucketInsert+` ON CONFLICT(name) DO NOTHING`, args...)
}

// UpdateBucket changes the settings of an existing bucket and never creates one.
// It reports false when the bucket is gone, or when the change would disable an
// object lock that was enabled meanwhile.
func (s *Store) UpdateBucket(ctx context.Context, b domain.Bucket) (bool, error) {
	args, err := bucketRow(b)
	if err != nil {
		return false, err
	}
	// bucketRow orders the columns of bucketInsert: the name, the settings,
	// created_at and updated_at.
	settings := append(append([]any{}, args[1:10]...), args[11], b.Name, boolToInt(b.ObjectLockEnabled))
	return s.execOne(ctx, `UPDATE buckets SET replication_enabled = ?, replication_provider_ids_json = ?, versioning_enabled = ?, trash_enabled = ?, trash_retention_days = ?, object_lock_enabled = ?, default_retention_mode = ?, default_retention_days = ?, lifecycle_rules_json = ?, updated_at = ? WHERE name = ? AND (object_lock_enabled = 0 OR CAST(? AS INTEGER) = 1)`, settings...)
}

const bucketInsert = `
INSERT INTO buckets (name, replication_enabled, replication_provider_ids_json, versioning_enabled, trash_enabled, trash_retention_days, object_lock_enabled, default_retention_mode, default_retention_days, lifecycle_rules_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

func bucketRow(b domain.Bucket) ([]any, error) {
	now := time.Now().UTC()
	if b.CreatedAt.IsZero() {
		b.CreatedAt = now
	}
	replicationProviderIDs, err := json.Marshal(b.ReplicationProviderIDs)
	if err != nil {
		return nil, fmt.Errorf("encode bucket replication providers: %w", err)
	}
	lifecycleRules, err := json.Marshal(b.LifecycleRules)
	if err != nil {
		return nil, fmt.Errorf("encode bucket lifecycle rules: %w", err)
	}
	if b.TrashRetentionDays <= 0 {
		b.TrashRetentionDays = 30
	}
	return []any{b.Name, boolToInt(b.ReplicationEnabled), string(replicationProviderIDs), boolToInt(b.VersioningEnabled), boolToInt(b.TrashEnabled), b.TrashRetentionDays, boolToInt(b.ObjectLockEnabled), b.DefaultRetentionMode, b.DefaultRetentionDays, string(lifecycleRules), b.CreatedAt.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano)}, nil
}

// execOne runs a conditional write and reports whether it changed exactly one
// row.
func (s *Store) execOne(ctx context.Context, query string, args ...any) (bool, error) {
	result, err := s.exec(ctx, query, args...)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return changed == 1, nil
}

// parseLockTime parses a stored retention deadline. Unlike other optional
// timestamps, an unreadable value is an error: treating it as unset would
// silently unlock the object.
func parseLockTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("stored retain-until date is unreadable: %w", err)
	}
	return parsed, nil
}
