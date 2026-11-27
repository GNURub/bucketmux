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
//
// Settings that carry a creation time were read from the store, so saving them
// only updates: a bucket deleted meanwhile is never recreated. Others create the
// bucket when it does not exist.
func (s *Service) SaveBucket(ctx context.Context, bucket domain.Bucket) error {
	if err := validateBucket(bucket); err != nil {
		return err
	}
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	for attempt := 1; ; attempt++ {
		existing, err := s.Store.GetBucket(ctx, bucket.Name)
		missing := errors.Is(err, store.ErrNotFound)
		if err != nil && !missing {
			return err
		}
		if missing && !bucket.CreatedAt.IsZero() {
			return fmt.Errorf("%w: %s", store.ErrNoSuchBucket, bucket.Name)
		}
		if existing.ObjectLockEnabled && !bucket.ObjectLockEnabled {
			return fmt.Errorf("%w: object lock cannot be disabled once enabled", ErrInvalidBucketState)
		}
		write := s.Store.UpdateBucket
		if missing {
			write = s.Store.CreateBucket
		}
		// Another instance may create, delete or lock the bucket in between.
		if written, err := write(ctx, bucket); err != nil || written {
			return err
		}
		if attempt >= maxCommitAttempts {
			return fmt.Errorf("%w: bucket %q kept changing", ErrInvalidBucketState, bucket.Name)
		}
	}
}

// CreateBucket creates a bucket only when its name is free and reports whether
// it did.
func (s *Service) CreateBucket(ctx context.Context, bucket domain.Bucket) (bool, error) {
	if err := validateBucket(bucket); err != nil {
		return false, err
	}
	return s.Store.CreateBucket(ctx, bucket)
}

func validateBucket(bucket domain.Bucket) error {
	if bucket.Name == "" {
		return fmt.Errorf("%w: a bucket needs a name", ErrInvalidBucketState)
	}
	if err := domain.ValidateDefaultRetention(bucket.DefaultRetentionMode, bucket.DefaultRetentionDays); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBucketState, err)
	}
	if bucket.ObjectLockEnabled && !bucket.VersioningEnabled {
		return fmt.Errorf("%w: object lock requires versioning to be enabled", ErrInvalidBucketState)
	}
	return nil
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
