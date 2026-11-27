package app

import (
	"context"
	"errors"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// nullVersionID is what S3 calls the version of an object that was written
// without versioning.
const nullVersionID = "null"

// currentIsNullVersion reports whether versionID is "null" and names the current
// object: one written without a version, which has no version row.
func (s *Service) currentIsNullVersion(ctx context.Context, bucket, key, versionID string) (bool, error) {
	if versionID != nullVersionID {
		return false, nil
	}
	if _, err := s.Store.GetObjectVersion(ctx, bucket, key, versionID); !errors.Is(err, store.ErrNotFound) {
		return false, err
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
			return DeleteObjectResult{}, err
		}
	}
	return DeleteObjectResult{VersionID: nullVersionID}, nil
}
