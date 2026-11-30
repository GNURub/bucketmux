package app

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
// Settings that carry a creation or update time were read from the store, so
// saving them only updates: a bucket deleted meanwhile is never recreated.
// Others create the bucket when it does not exist. With an update time, the save
// also fails with store.ErrBucketChanged when the bucket changed since then.
//
// A nil placement keeps the stored one; SetBucketPlacement removes it. See
// domain.ResolvePlacement for how the replication targets follow it.
func (s *Service) SaveBucket(ctx context.Context, bucket domain.Bucket) error {
	_, err := s.SaveAndResolveBucket(ctx, bucket)
	return err
}

// SaveAndResolveBucket is SaveBucket returning the settings as they were saved,
// with the times of bucket.
func (s *Service) SaveAndResolveBucket(ctx context.Context, bucket domain.Bucket) (domain.Bucket, error) {
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	return s.saveBucketLocked(ctx, bucket)
}

// ModifyBucket applies a change to the current settings of an existing bucket. A
// concurrent change, also from another instance, makes it apply again on top of
// it instead of reverting it.
func (s *Service) ModifyBucket(ctx context.Context, name string, apply func(*domain.Bucket)) error {
	for attempt := 1; ; attempt++ {
		bucket, err := s.Store.GetBucket(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("%w: %s", store.ErrNoSuchBucket, name)
		}
		if err != nil {
			return err
		}
		apply(&bucket)
		if err := s.SaveBucket(ctx, bucket); !errors.Is(err, store.ErrBucketChanged) || attempt >= maxCommitAttempts {
			return err
		}
	}
}

// SetBucketLifecycleRules replaces the lifecycle rules of an existing bucket and
// writes nothing else. No rules removes them all.
func (s *Service) SetBucketLifecycleRules(ctx context.Context, name string, rules []domain.LifecycleRule) (domain.Bucket, error) {
	return s.writeLifecycleRules(ctx, name, nil, rules)
}

// ReplaceBucketLifecycleRules is SetBucketLifecycleRules for a caller that
// derived rules from expected: it fails with store.ErrBucketChanged when the
// bucket no longer has those.
func (s *Service) ReplaceBucketLifecycleRules(ctx context.Context, name string, expected, rules []domain.LifecycleRule) (domain.Bucket, error) {
	return s.writeLifecycleRules(ctx, name, &expected, rules)
}

func (s *Service) writeLifecycleRules(ctx context.Context, name string, expected *[]domain.LifecycleRule, rules []domain.LifecycleRule) (domain.Bucket, error) {
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	for attempt := 1; ; attempt++ {
		current, stored, err := s.Store.BucketLifecycleRules(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return domain.Bucket{}, fmt.Errorf("%w: %s", ErrNoSuchBucket, name)
		}
		if err != nil {
			return domain.Bucket{}, err
		}
		if expected != nil && !slices.Equal(current, *expected) {
			return domain.Bucket{}, fmt.Errorf("%w: lifecycle rules of %q", store.ErrBucketChanged, name)
		}
		if err := validateLifecycleRules(rules, current); err != nil {
			return domain.Bucket{}, err
		}
		written, err := s.Store.UpdateBucketLifecycleRules(ctx, name, rules, stored)
		if err != nil {
			return domain.Bucket{}, err
		}
		if written {
			return s.Store.GetBucket(ctx, name)
		}
		if attempt >= maxCommitAttempts {
			return domain.Bucket{}, fmt.Errorf("%w: lifecycle rules of %q", store.ErrBucketChanged, name)
		}
	}
}

// validateLifecycleRules applies the shared rules of domain to rules about to
// replace stored.
func validateLifecycleRules(rules, stored []domain.LifecycleRule) error {
	if err := domain.ValidateLifecycleRules(rules, stored); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBucketState, err)
	}
	return nil
}

// validatePeriods bounds the periods that are turned into a time.Duration. A
// longer one overflows it, and an expiry cutoff would then lie in the future.
func validatePeriods(bucket domain.Bucket) error {
	periods := []int{bucket.TrashRetentionDays}
	for _, rule := range bucket.LifecycleRules {
		periods = append(periods, rule.ExpireAfterDays, rule.PurgeTrashAfterDays)
	}
	if slices.Max(periods) > domain.MaxRetentionDays {
		return fmt.Errorf("%w: trash retention and lifecycle periods may be at most %d days", ErrInvalidBucketState, domain.MaxRetentionDays)
	}
	return nil
}

// saveBucketLocked is SaveAndResolveBucket for callers that hold bucketMu.
func (s *Service) saveBucketLocked(ctx context.Context, bucket domain.Bucket) (domain.Bucket, error) {
	var none domain.Bucket
	if err := validateBucket(bucket); err != nil {
		return none, err
	}
	for attempt := 1; ; attempt++ {
		existing, err := s.Store.GetBucket(ctx, bucket.Name)
		missing := errors.Is(err, store.ErrNotFound)
		if err != nil && !missing {
			return none, err
		}
		// Only a record without timestamps may create a bucket; a read one must not resurrect it.
		wasRead := !bucket.CreatedAt.IsZero() || !bucket.UpdatedAt.IsZero()
		if missing && wasRead {
			return none, fmt.Errorf("%w: %s", store.ErrNoSuchBucket, bucket.Name)
		}
		if !bucket.UpdatedAt.IsZero() && !bucket.UpdatedAt.Equal(existing.UpdatedAt) {
			return none, fmt.Errorf("%w: %s", store.ErrBucketChanged, bucket.Name)
		}
		if err := validateLifecycleRules(bucket.LifecycleRules, existing.LifecycleRules); err != nil {
			return none, err
		}
		if existing.ObjectLockEnabled && !bucket.ObjectLockEnabled {
			return none, fmt.Errorf("%w: object lock cannot be disabled once enabled", ErrInvalidBucketState)
		}
		resolved, err := s.resolveBucketPlacement(ctx, existing, bucket)
		if err != nil {
			return none, err
		}
		if resolved.ReplicationProviderIDs == nil {
			resolved.ReplicationProviderIDs = []string{}
		}
		if s.onBucketRead != nil {
			s.onBucketRead()
		}
		write, record := s.Store.UpdateBucket, resolved
		if missing {
			write = s.Store.CreateBucket
		} else {
			// The placement and targets were resolved against existing, so the
			// update only applies to it.
			record.UpdatedAt = existing.UpdatedAt
		}
		// Another instance may create, delete, lock or change the bucket in
		// between.
		written, err := write(ctx, record)
		if err != nil {
			return none, err
		}
		if written {
			return resolved, nil
		}
		if attempt >= maxCommitAttempts {
			return none, fmt.Errorf("%w: bucket %q kept changing", ErrInvalidBucketState, bucket.Name)
		}
	}
}

// CreateBucket creates a bucket only when its name is free and reports whether
// it did.
func (s *Service) CreateBucket(ctx context.Context, bucket domain.Bucket) (bool, error) {
	if err := validateBucket(bucket); err != nil {
		return false, err
	}
	if err := validateLifecycleRules(bucket.LifecycleRules, nil); err != nil {
		return false, err
	}
	bucket, err := s.resolveBucketPlacement(ctx, domain.Bucket{}, bucket)
	if err != nil {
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
	return validatePeriods(bucket)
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
