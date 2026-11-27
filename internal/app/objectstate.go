package app

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

const (
	retentionGovernance = "GOVERNANCE"
	retentionCompliance = "COMPLIANCE"
)

var (
	// ErrPreconditionFailed reports an unmet write condition.
	ErrPreconditionFailed = errors.New("at least one precondition did not hold")
	// ErrInvalidObjectLockRequest reports unusable object lock settings.
	ErrInvalidObjectLockRequest = errors.New("invalid object lock request")
)

func validRetentionMode(mode string) bool {
	return mode == retentionGovernance || mode == retentionCompliance
}

func checkWriteCondition(condition domain.WriteCondition, current domain.ObjectRecord, exists bool) error {
	if condition.IfAbsent && exists {
		return ErrPreconditionFailed
	}
	if condition.IfMatch == "" {
		return nil
	}
	if !exists {
		return fmt.Errorf("If-Match requires an existing object: %w", store.ErrNotFound)
	}
	if strings.Trim(condition.IfMatch, `"`) != strings.Trim(current.ClientETag(), `"`) {
		return ErrPreconditionFailed
	}
	return nil
}

// maxCommitAttempts bounds the retries of a change that lost a race.
const maxCommitAttempts = 8

func newGeneration() string { return randomIdentifier("g-", 16) }

// preserveAsVersion returns the current object under the version id it must be
// kept as, whether that version row still has to be inserted, and the change an
// existing row needs. Objects written without versioning become the "null"
// version, unless another blob already holds that id. Nothing is written: the
// caller commits the result together with the index change.
func (s *Service) preserveAsVersion(ctx context.Context, object domain.ObjectRecord) (domain.ObjectRecord, bool, *store.VersionRefresh, error) {
	if object.VersionID == "" {
		object.VersionID = "null"
		stored, err := s.Store.GetObjectVersion(ctx, object.Bucket, object.Key, object.VersionID)
		switch {
		case err == nil:
			if sameBlobAs(stored, object) {
				// The row exists; refresh it so that no newer lock is lost,
				// without dropping one that only the row carries.
				next := object
				next.LegalHold = object.LegalHold || stored.LegalHold
				if stored.RetainUntil.After(object.RetainUntil) {
					next.RetentionMode, next.RetainUntil = stored.RetentionMode, stored.RetainUntil
				}
				return object, false, &store.VersionRefresh{Expected: stored, Next: next}, nil
			}
			object.VersionID = randomIdentifier("v-", 12)
		case !errors.Is(err, store.ErrNotFound):
			return object, false, nil, err
		}
	}
	// An overwrite keeps the creation time of the row, so a preserved version is
	// dated by when its content was written. Rows with retention keep theirs: a
	// deadline before the creation time marks corruption.
	if object.VersionID == "null" && object.RetentionMode == "" && !object.UpdatedAt.IsZero() {
		object.CreatedAt = object.UpdatedAt
	}
	return object, true, nil, nil
}

func sameBlobAs(a, b domain.ObjectRecord) bool {
	return a.ProviderAccountID == b.ProviderAccountID && a.RemoteBucket == b.RemoteBucket && a.RemoteKey == b.RemoteKey
}
