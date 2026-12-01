package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	return s.writeBucketPlacement(ctx, b.Name, b.Placement, bucketInsert+` ON CONFLICT(name) DO NOTHING`, args...)
}

// UpdateBucket changes the settings of an existing bucket and never creates one.
// It reports false when the bucket is gone, when the change would disable an
// object lock that was enabled meanwhile, or, for settings that carry an update
// time, when the row changed since then.
func (s *Store) UpdateBucket(ctx context.Context, b domain.Bucket) (bool, error) {
	args, err := bucketRow(b)
	if err != nil {
		return false, err
	}
	// bucketRow orders the columns of bucketInsert: the name, the settings,
	// created_at and updated_at.
	settings := append(append([]any{}, args[1:11]...), args[12], b.Name, boolToInt(b.ObjectLockEnabled))
	query := `UPDATE buckets SET replication_enabled = ?, replication_provider_ids_json = ?, versioning_enabled = ?, trash_enabled = ?, trash_retention_days = ?, object_lock_enabled = ?, default_retention_mode = ?, default_retention_days = ?, lifecycle_rules_json = ?, placement_json = ?, updated_at = ? WHERE name = ? AND (object_lock_enabled = 0 OR CAST(? AS INTEGER) = 1)`
	if !b.UpdatedAt.IsZero() {
		query += ` AND updated_at = ?`
		settings = append(settings, b.UpdatedAt.UTC().Format(time.RFC3339Nano))
	}
	return s.writeBucketPlacement(ctx, b.Name, b.Placement, query, settings...)
}

// SameBucketSettings reports whether writing a and b would store the same
// settings. The creation and update times are not settings. Empty and missing
// lists are the same.
func SameBucketSettings(a, b domain.Bucket) (bool, error) {
	columns := func(b domain.Bucket) ([]any, error) {
		if len(b.ReplicationProviderIDs) == 0 {
			b.ReplicationProviderIDs = nil
		}
		if len(b.LifecycleRules) == 0 {
			b.LifecycleRules = nil
		}
		row, err := bucketRow(b)
		if err != nil {
			return nil, err
		}
		// created_at and updated_at come last.
		return row[:len(row)-2], nil
	}
	first, err := columns(a)
	if err != nil {
		return false, err
	}
	second, err := columns(b)
	if err != nil {
		return false, err
	}
	return slices.Equal(first, second), nil
}

// BucketLifecycleRules returns the lifecycle rules of a bucket and their stored
// form, which UpdateBucketLifecycleRules compares.
func (s *Store) BucketLifecycleRules(ctx context.Context, name string) ([]domain.LifecycleRule, string, error) {
	var stored string
	err := s.queryRow(ctx, `SELECT lifecycle_rules_json FROM buckets WHERE name = ?`, name).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	var rules []domain.LifecycleRule
	if stored != "" {
		if err := json.Unmarshal([]byte(stored), &rules); err != nil {
			return nil, "", fmt.Errorf("decode bucket lifecycle rules: %w", err)
		}
	}
	return rules, stored, nil
}

// UpdateBucketLifecycleRules writes only the lifecycle rules of a bucket, and
// only while their stored form is still previous. It reports whether it did.
func (s *Store) UpdateBucketLifecycleRules(ctx context.Context, name string, rules []domain.LifecycleRule, previous string) (bool, error) {
	encoded, err := json.Marshal(rules)
	if err != nil {
		return false, fmt.Errorf("encode bucket lifecycle rules: %w", err)
	}
	return s.execOne(ctx, `UPDATE buckets SET lifecycle_rules_json = ?, updated_at = ? WHERE name = ? AND lifecycle_rules_json = ?`, string(encoded), time.Now().UTC().Format(time.RFC3339Nano), name, previous)
}

const bucketInsert = `
INSERT INTO buckets (name, replication_enabled, replication_provider_ids_json, versioning_enabled, trash_enabled, trash_retention_days, object_lock_enabled, default_retention_mode, default_retention_days, lifecycle_rules_json, placement_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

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
		b.TrashRetentionDays = domain.DefaultTrashRetentionDays
	}
	placement, err := encodePlacement(b.Placement)
	if err != nil {
		return nil, err
	}
	return []any{b.Name, boolToInt(b.ReplicationEnabled), string(replicationProviderIDs), boolToInt(b.VersioningEnabled), boolToInt(b.TrashEnabled), b.TrashRetentionDays, boolToInt(b.ObjectLockEnabled), b.DefaultRetentionMode, b.DefaultRetentionDays, string(lifecycleRules), placement, b.CreatedAt.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano)}, nil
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

// ErrBucketChanged reports a write that was decided on bucket settings which
// changed since they were read.
var ErrBucketChanged = errors.New("bucket settings changed since they were read")
