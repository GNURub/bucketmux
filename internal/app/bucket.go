package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// ErrInvalidBucketState reports a bucket configuration, or an operation on one,
// that would break object lock guarantees.
var ErrInvalidBucketState = errors.New("invalid bucket state")

// ErrNoSuchBucket reports a read of a bucket that does not exist.
var ErrNoSuchBucket = errors.New("bucket does not exist")

// SaveBucket persists bucket settings requested through any management API.
// Object lock requires versioning and, once enabled, cannot be disabled.
func (s *Service) SaveBucket(ctx context.Context, bucket domain.Bucket) error {
	if err := domain.ValidateDefaultRetention(bucket.DefaultRetentionMode, bucket.DefaultRetentionDays); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBucketState, err)
	}
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	if bucket.ObjectLockEnabled && !bucket.VersioningEnabled {
		return fmt.Errorf("%w: object lock requires versioning to be enabled", ErrInvalidBucketState)
	}
	existing, err := s.Store.GetBucket(ctx, bucket.Name)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if existing.ObjectLockEnabled && !bucket.ObjectLockEnabled {
		return fmt.Errorf("%w: object lock cannot be disabled once enabled", ErrInvalidBucketState)
	}
	return s.Store.UpsertBucket(ctx, bucket)
}

// requireConsistentLockState refuses destructive operations on buckets that
// older releases persisted with object lock but without versioning.
func requireConsistentLockState(bucket domain.Bucket) error {
	if bucket.ObjectLockEnabled && !bucket.VersioningEnabled {
		return fmt.Errorf("%w: bucket %q has object lock without versioning; enable versioning before overwriting or deleting objects", ErrInvalidBucketState, bucket.Name)
	}
	return nil
}

// DeleteBucket removes an empty bucket. The database enforces emptiness against
// writers of every instance. A bucket declared in the configuration file is
// created again, empty, when the service restarts.
func (s *Service) DeleteBucket(ctx context.Context, name string) error {
	return s.Store.DeleteBucket(ctx, name)
}
