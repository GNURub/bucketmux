package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// nullVersionID is what S3 calls the version of an object that was written
// without versioning.
const nullVersionID = "null"

// currentIsNullVersion reports whether versionID is "null" and names the current
// object: one written without a version. It is the newest "null" version, so it
// wins over a "null" row that older releases may have left behind.
func (s *Service) currentIsNullVersion(ctx context.Context, bucket, key, versionID string) (bool, error) {
	if versionID != nullVersionID {
		return false, nil
	}
	object := domain.ObjectRecord{Bucket: bucket, Key: key}
	if _, err := s.Store.GetObject(ctx, bucket, key); errors.Is(err, store.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &object); err != nil {
		return false, err
	}
	return object.VersionID == "", nil
}

// replacedNullVersion returns the stored "null" version that a write or delete
// without versioning replaces, as it does in a suspended S3 bucket, or nil when
// there is none. A protected version refuses the change.
func (s *Service) replacedNullVersion(ctx context.Context, bucket domain.Bucket, key string, options DeleteObjectOptions) (*domain.ObjectRecord, error) {
	if bucket.VersioningEnabled {
		return nil, nil
	}
	stored, err := s.Store.GetObjectVersion(ctx, bucket.Name, key, nullVersionID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load null version: %w", err)
	}
	if err := validateObjectDeletion(stored, options); err != nil {
		return nil, err
	}
	return &stored, nil
}

// deleteNullVersion deletes a current object by its version "null". With
// versioning that is a permanent delete, which leaves no delete marker and makes
// the newest remaining version current. Without it, this is an ordinary delete,
// so that the trash keeps protecting the object.
func (s *Service) deleteNullVersion(ctx context.Context, bucket domain.Bucket, key string, options DeleteObjectOptions) (DeleteObjectResult, error) {
	options.VersionID, options.Permanent, options.onlyUnversioned = "", bucket.VersioningEnabled, true
	_, err := s.deleteCurrentObject(ctx, bucket, key, options)
	if errors.Is(err, ErrExpectationFailed) {
		// A newer version replaced it: there is no null version left.
		return DeleteObjectResult{VersionID: nullVersionID}, nil
	}
	if err != nil {
		return DeleteObjectResult{}, err
	}
	if bucket.VersioningEnabled {
		if err := s.restoreLatestObjectVersion(ctx, bucket, key); err != nil {
			return DeleteObjectResult{VersionID: nullVersionID, Removed: true}, err
		}
	}
	return DeleteObjectResult{VersionID: nullVersionID}, nil
}
