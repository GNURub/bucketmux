package app

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// ErrInvalidNotification reports a bucket notification configuration that cannot
// be applied.
var ErrInvalidNotification = errors.New("invalid bucket notification")

// CheckNotificationTarget verifies the identifier and destination hook of one
// notification.
func (s *Service) CheckNotificationTarget(ctx context.Context, id, hookID string) error {
	if id == "" {
		return fmt.Errorf("%w: notification Id is required", ErrInvalidNotification)
	}
	if _, err := s.Store.GetHook(ctx, hookID); errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%w: hook %q does not exist", ErrInvalidNotification, hookID)
	} else if err != nil {
		return err
	}
	return nil
}

// BucketNotifications returns the notifications of an existing bucket.
func (s *Service) BucketNotifications(ctx context.Context, bucket string) ([]domain.BucketNotification, error) {
	if err := s.requireExistingBucket(ctx, bucket); err != nil {
		return nil, err
	}
	return s.Store.ListBucketNotifications(ctx, bucket)
}

// SetBucketNotifications replaces the notifications of an existing bucket. None
// removes them all.
func (s *Service) SetBucketNotifications(ctx context.Context, bucket string, notifications []domain.BucketNotification) error {
	if err := s.requireExistingBucket(ctx, bucket); err != nil {
		return err
	}
	var accepted []domain.BucketNotification
	for _, notification := range notifications {
		if err := s.CheckNotificationTarget(ctx, notification.ID, notification.HookID); err != nil {
			return err
		}
		if notification.Event != domain.HookEventObjectCreated && notification.Event != domain.HookEventObjectDeleted {
			return fmt.Errorf("%w: unsupported event %q", ErrInvalidNotification, notification.Event)
		}
		notification.Bucket = bucket
		// Two S3 event names may map to one event of the same notification.
		if slices.Contains(accepted, notification) {
			continue
		}
		if slices.ContainsFunc(accepted, func(other domain.BucketNotification) bool {
			return other.ID == notification.ID && other.Event == notification.Event
		}) {
			return fmt.Errorf("%w: notification %q is declared twice with different settings", ErrInvalidNotification, notification.ID)
		}
		accepted = append(accepted, notification)
	}
	return s.Store.ReplaceBucketNotifications(ctx, bucket, accepted)
}

func (s *Service) requireExistingBucket(ctx context.Context, name string) error {
	_, err := s.Store.GetBucket(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrNoSuchBucket, name)
	}
	return err
}
