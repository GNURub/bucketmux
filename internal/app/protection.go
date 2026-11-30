package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

var ErrObjectLocked = errors.New("object is protected by retention or legal hold")

// ErrExpectationFailed reports that the object is no longer the one a
// conditional delete was decided on, so nothing was deleted.
var ErrExpectationFailed = errors.New("object changed since the delete was decided")

type DeleteObjectOptions struct {
	VersionID        string
	BypassGovernance bool
	Permanent        bool
	// Expected limits a delete of the current object to this content.
	// ModifiedBefore also requires it not to have been written after that time.
	// Background expiry uses both so that it never deletes a newer write.
	Expected       *domain.ObjectRecord
	ModifiedBefore time.Time
	// onlyUnversioned limits a delete of the current object to one without a
	// version, which is what the version "null" names.
	onlyUnversioned bool
}

type DeleteObjectResult struct {
	VersionID    string
	DeleteMarker bool
	// Removed reports, together with an error, that a version was already
	// removed for good when the operation failed.
	Removed bool
}

func (s *Service) GetProtectedObject(ctx context.Context, bucket, key, versionID string) (domain.ObjectRecord, error) {
	unversioned, err := s.currentIsNullVersion(ctx, bucket, key, versionID)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if versionID != "" && !unversioned {
		return s.Store.GetObjectVersion(ctx, bucket, key, versionID)
	}
	object, err := s.Store.GetObject(ctx, bucket, key)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &object); err != nil {
		return domain.ObjectRecord{}, err
	}
	return object, nil
}

// SetObjectRetention changes the retention of an object version. Active
// COMPLIANCE retention can only be extended. Active GOVERNANCE retention can be
// shortened only with bypassGovernance.
func (s *Service) SetObjectRetention(ctx context.Context, bucket, key, versionID, mode string, retainUntil time.Time, bypassGovernance bool) error {
	if !validRetentionMode(mode) {
		return fmt.Errorf("%w: retention mode must be GOVERNANCE or COMPLIANCE", ErrInvalidObjectLockRequest)
	}
	if !retainUntil.After(time.Now().UTC()) {
		return fmt.Errorf("%w: retain-until date must be in the future", ErrInvalidObjectLockRequest)
	}
	if !domain.StorableRetainUntil(retainUntil) {
		return fmt.Errorf("%w: retain-until date is out of range", ErrInvalidObjectLockRequest)
	}
	return s.updateObjectProtection(ctx, bucket, key, versionID, func(object *domain.ObjectRecord) error {
		if object.RetainUntil.After(time.Now().UTC()) {
			// S3 dates carry second precision.
			shortens := retainUntil.Before(object.RetainUntil.Truncate(time.Second))
			if object.RetentionMode == retentionCompliance && (mode != retentionCompliance || shortens) {
				return ErrObjectLocked
			}
			if shortens && !bypassGovernance {
				return ErrObjectLocked
			}
		}
		object.RetentionMode = mode
		object.RetainUntil = retainUntil
		return nil
	})
}

// SetObjectLegalHold places or releases the legal hold of an object version.
func (s *Service) SetObjectLegalHold(ctx context.Context, bucket, key, versionID string, held bool) error {
	return s.updateObjectProtection(ctx, bucket, key, versionID, func(object *domain.ObjectRecord) error {
		object.LegalHold = held
		return nil
	})
}

func (s *Service) updateObjectProtection(ctx context.Context, bucketName, key, versionID string, apply func(*domain.ObjectRecord) error) error {
	unlock, err := s.keyLocks.lock(ctx, bucketName, key)
	if err != nil {
		return err
	}
	defer unlock()
	bucket, err := s.Store.GetBucket(ctx, bucketName)
	if err != nil {
		return err
	}
	if !bucket.ObjectLockEnabled {
		return fmt.Errorf("%w: object lock is not enabled for bucket", ErrInvalidObjectLockRequest)
	}
	return s.rewriteObjectAttributes(ctx, bucketName, key, versionID, apply)
}

// rewriteObjectAttributes applies a change to the attributes of a version and,
// when it is the current one, of the current object. Each row keeps its own
// metadata and tags. Both get the same lock state, which apply derives from the
// strongest one they carry, so a row that differs is never weakened by the other.
func (s *Service) rewriteObjectAttributes(ctx context.Context, bucket, key, versionID string, apply func(*domain.ObjectRecord) error) error {
	for attempt := 1; ; attempt++ {
		err := s.Store.RewriteObjectAttributes(ctx, bucket, key, versionID, func(current, version *domain.ObjectRecord) error {
			rows := make([]*domain.ObjectRecord, 0, 2)
			for _, row := range []*domain.ObjectRecord{current, version} {
				if row != nil {
					rows = append(rows, row)
				}
			}
			unifyLockState(rows, time.Now().UTC())
			for _, row := range rows {
				if err := apply(row); err != nil {
					return err
				}
			}
			return nil
		})
		if !errors.Is(err, store.ErrGenerationConflict) || attempt >= maxCommitAttempts {
			return err
		}
	}
}

// unifyLockState gives every row the strongest lock state among them.
func unifyLockState(rows []*domain.ObjectRecord, now time.Time) {
	// An active retention outranks a corrupt one, which fails closed and so
	// outranks an expired one.
	rank := func(row domain.ObjectRecord) int {
		switch {
		case row.RetentionMode == "" && row.RetainUntil.IsZero():
			return 0
		case row.RetainUntil.After(now):
			return 3
		case corruptRetention(row):
			return 2
		default:
			return 1
		}
	}
	var strongest domain.ObjectRecord
	held, compliance := false, false
	for _, row := range rows {
		held = held || row.LegalHold
		compliance = compliance || row.RetentionMode == retentionCompliance && row.RetainUntil.After(now)
		if order := cmp.Compare(rank(*row), rank(strongest)); order > 0 || order == 0 && row.RetainUntil.After(strongest.RetainUntil) {
			strongest = *row
		}
	}
	if compliance {
		// COMPLIANCE on either row applies until the latest active deadline.
		strongest.RetentionMode = retentionCompliance
	}
	for _, row := range rows {
		row.LegalHold, row.RetentionMode, row.RetainUntil = held, strongest.RetentionMode, strongest.RetainUntil
	}
}

// UpdateObjectTags replaces the tags of an object version within the limits of
// the S3 tagging API. An empty set removes them.
func (s *Service) UpdateObjectTags(ctx context.Context, bucket, key, versionID string, tags map[string]string) error {
	if err := ValidateObjectTags(tags); err != nil {
		return err
	}
	unlock, err := s.keyLocks.lock(ctx, bucket, key)
	if err != nil {
		return err
	}
	defer unlock()
	return s.rewriteObjectAttributes(ctx, bucket, key, versionID, func(object *domain.ObjectRecord) error {
		object.Tags = tags
		return nil
	})
}

func (s *Service) DeleteObjectWithOptions(ctx context.Context, bucketName, key string, options DeleteObjectOptions) (DeleteObjectResult, error) {
	unlock, err := s.keyLocks.lock(ctx, bucketName, key)
	if err != nil {
		return DeleteObjectResult{}, err
	}
	defer unlock()
	bucket, err := s.Store.GetBucket(ctx, bucketName)
	if errors.Is(err, store.ErrNotFound) {
		// A missing bucket must stay distinct from a missing key, which S3
		// clients delete successfully.
		return DeleteObjectResult{}, fmt.Errorf("%w: %s: %w", ErrNoSuchBucket, bucketName, err)
	}
	if err != nil {
		return DeleteObjectResult{}, err
	}
	if err := requireConsistentLockState(bucket); err != nil {
		return DeleteObjectResult{}, err
	}
	remove := s.deleteCurrentObject
	if options.VersionID != "" {
		remove = s.deleteObjectVersion
		unversioned, err := s.currentIsNullVersion(ctx, bucketName, key, options.VersionID)
		if err != nil {
			return DeleteObjectResult{}, err
		}
		if unversioned {
			remove = s.deleteNullVersion
		}
	}
	for attempt := 1; ; attempt++ {
		result, err := remove(ctx, bucket, key, options)
		if !errors.Is(err, store.ErrGenerationConflict) || attempt >= maxCommitAttempts {
			return result, err
		}
	}
}

func (s *Service) deleteCurrentObject(ctx context.Context, bucket domain.Bucket, key string, options DeleteObjectOptions) (DeleteObjectResult, error) {
	object, _, err := s.Store.GetObjectWithProvider(ctx, bucket.Name, key)
	if errors.Is(err, store.ErrNotFound) {
		// The join also finds nothing when the provider account is gone. Only a
		// truly absent key may be reported as such.
		if _, lookupErr := s.Store.GetObject(ctx, bucket.Name, key); !errors.Is(lookupErr, store.ErrNotFound) {
			return DeleteObjectResult{}, errors.Join(errors.New("the provider of the object is unavailable"), lookupErr)
		}
		if options.Expected == nil && !options.onlyUnversioned {
			return s.deleteHiddenNullVersion(ctx, bucket, key, options, err)
		}
	}
	if err != nil {
		return DeleteObjectResult{}, err
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &object); err != nil {
		return DeleteObjectResult{}, fmt.Errorf("load object lock state: %w", err)
	}
	// The commit is conditional on the generation read here, so these checks
	// still hold when it applies.
	if options.onlyUnversioned && object.VersionID != "" {
		return DeleteObjectResult{}, ErrExpectationFailed
	}
	if expected := options.Expected; expected != nil && (object.Generation != expected.Generation || object.ETag != expected.ETag || !sameBlobAs(object, *expected)) {
		return DeleteObjectResult{}, ErrExpectationFailed
	}
	if !options.ModifiedBefore.IsZero() && object.UpdatedAt.After(options.ModifiedBefore) {
		return DeleteObjectResult{}, ErrExpectationFailed
	}
	if err := validateObjectDeletion(object, options); err != nil {
		return DeleteObjectResult{}, err
	}
	current := object
	change := store.ObjectChange{Bucket: bucket.Name, Key: key, Current: &current}
	var result DeleteObjectResult
	// A delete that names "null" removes only what that name serves.
	if !options.onlyUnversioned {
		if change.RemoveVersion, err = s.replacedNullVersion(ctx, bucket, key, options); err != nil {
			return DeleteObjectResult{}, err
		}
	}
	switch {
	case bucket.VersioningEnabled && !options.Permanent:
		preserved, add, refresh, err := s.preserveAsVersion(ctx, object)
		if err != nil {
			return DeleteObjectResult{}, err
		}
		object, change.RefreshVersion = preserved, refresh
		if add {
			change.AddVersions = append(change.AddVersions, preserved)
		}
		result = DeleteObjectResult{VersionID: randomIdentifier("v-", 12), DeleteMarker: true}
		change.AddVersions = append(change.AddVersions, domain.ObjectRecord{Bucket: bucket.Name, Key: key, VersionID: result.VersionID, IsDeleteMarker: true, CreatedAt: time.Now().UTC()})
	case bucket.TrashEnabled && !options.Permanent:
		now := time.Now().UTC()
		change.AddTrash = newTrashRecord(bucket, object, now)
		if replaced := change.RemoveVersion; replaced != nil && !sameBlobAs(*replaced, object) {
			change.AddReplacedTrash = newTrashRecord(bucket, *replaced, now)
		}
	}
	if err := s.applyObjectChange(ctx, change); err != nil {
		return DeleteObjectResult{}, err
	}
	s.dispatchObjectHook(ctx, domain.HookEventObjectDeleted, object)
	return result, nil
}

func newTrashRecord(bucket domain.Bucket, object domain.ObjectRecord, now time.Time) *domain.TrashRecord {
	return &domain.TrashRecord{ID: randomIdentifier("trash-", 10), Object: object, DeletedAt: now, PurgeAfter: now.Add(time.Duration(bucket.TrashRetentionDays) * 24 * time.Hour)}
}

// deleteHiddenNullVersion handles a delete without versioning of a key that has
// no current object: it still replaces a stored "null" version. notFound is
// returned when there is none.
func (s *Service) deleteHiddenNullVersion(ctx context.Context, bucket domain.Bucket, key string, options DeleteObjectOptions, notFound error) (DeleteObjectResult, error) {
	replaced, err := s.replacedNullVersion(ctx, bucket, key, options)
	if err != nil {
		return DeleteObjectResult{}, err
	}
	if replaced == nil {
		return DeleteObjectResult{}, notFound
	}
	change := store.ObjectChange{Bucket: bucket.Name, Key: key, RemoveVersion: replaced}
	if bucket.TrashEnabled && !options.Permanent {
		change.AddTrash = newTrashRecord(bucket, *replaced, time.Now().UTC())
	}
	if err := s.applyObjectChange(ctx, change); err != nil {
		return DeleteObjectResult{}, err
	}
	s.dispatchObjectHook(ctx, domain.HookEventObjectDeleted, *replaced)
	return DeleteObjectResult{}, nil
}

func validateObjectDeletion(object domain.ObjectRecord, options DeleteObjectOptions) error {
	if object.LegalHold || corruptRetention(object) {
		return ErrObjectLocked
	}
	if object.RetainUntil.After(time.Now().UTC()) && (object.RetentionMode == "COMPLIANCE" || !options.BypassGovernance) {
		return ErrObjectLocked
	}
	return nil
}

// corruptRetention reports a deadline that precedes the object it protects.
// Releases that computed it with overflowing arithmetic could store one, so it
// stays locked until a new retention is set.
func corruptRetention(object domain.ObjectRecord) bool {
	return object.RetentionMode != "" && !object.RetainUntil.IsZero() && object.RetainUntil.Before(object.CreatedAt)
}

func (s *Service) deleteObjectVersion(ctx context.Context, bucket domain.Bucket, key string, options DeleteObjectOptions) (DeleteObjectResult, error) {
	object, err := s.Store.GetObjectVersion(ctx, bucket.Name, key, options.VersionID)
	if err != nil {
		return DeleteObjectResult{}, err
	}
	if object.IsDeleteMarker {
		if err := s.Store.DeleteObjectVersion(ctx, bucket.Name, key, object.VersionID); err != nil {
			return DeleteObjectResult{}, err
		}
		if err := s.restoreLatestObjectVersion(ctx, bucket, key); err != nil {
			return DeleteObjectResult{VersionID: object.VersionID, DeleteMarker: true, Removed: true}, err
		}
		return DeleteObjectResult{VersionID: object.VersionID, DeleteMarker: true}, nil
	}
	if err := validateObjectDeletion(object, options); err != nil {
		return DeleteObjectResult{}, err
	}
	current, currentErr := s.Store.GetObject(ctx, bucket.Name, key)
	if currentErr != nil && !errors.Is(currentErr, store.ErrNotFound) {
		return DeleteObjectResult{}, currentErr
	}
	isCurrent := false
	if currentErr == nil {
		if err := s.Store.HydrateObjectAttributes(ctx, &current); err != nil {
			return DeleteObjectResult{}, fmt.Errorf("load object lock state: %w", err)
		}
		if isCurrent = current.VersionID == object.VersionID; isCurrent {
			if err := validateObjectDeletion(current, options); err != nil {
				return DeleteObjectResult{}, err
			}
		}
	}
	change := store.ObjectChange{Bucket: bucket.Name, Key: key, RemoveVersion: &object}
	if isCurrent {
		change.Current = &current
	}
	if err := s.applyObjectChange(ctx, change); err != nil {
		return DeleteObjectResult{}, err
	}
	if isCurrent {
		if err := s.restoreLatestObjectVersion(ctx, bucket, key); err != nil {
			return DeleteObjectResult{VersionID: object.VersionID, Removed: true}, err
		}
	}
	return DeleteObjectResult{VersionID: object.VersionID}, nil
}

// restoreLatestObjectVersion makes the newest version current again. It never
// replaces an existing current object, which may not be listed as a version.
func (s *Service) restoreLatestObjectVersion(ctx context.Context, bucket domain.Bucket, key string) error {
	for attempt := 1; ; attempt++ {
		err := s.tryRestoreLatestObjectVersion(ctx, bucket, key)
		if !errors.Is(err, store.ErrGenerationConflict) {
			return err
		}
		// Another writer made the key current, or removed or locked the
		// version, so the choice is made again from the new state.
		if attempt >= maxCommitAttempts {
			return nil
		}
	}
}

func (s *Service) tryRestoreLatestObjectVersion(ctx context.Context, bucket domain.Bucket, key string) error {
	if _, err := s.Store.GetObject(ctx, bucket.Name, key); !errors.Is(err, store.ErrNotFound) {
		return err
	}
	versions, err := s.Store.ListObjectVersions(ctx, bucket.Name, key, 1000)
	if err != nil {
		return err
	}
	for _, previous := range versions {
		if previous.Key != key {
			continue
		}
		if previous.IsDeleteMarker {
			return nil
		}
		return s.restoreVersionAsCurrent(ctx, bucket, previous)
	}
	return nil
}

func (s *Service) restoreVersionAsCurrent(ctx context.Context, bucket domain.Bucket, object domain.ObjectRecord) error {
	object.Generation = newGeneration()
	object.UpdatedAt = time.Now().UTC()
	return s.applyRestore(ctx, bucket, &object, store.ObjectChange{Bucket: object.Bucket, Key: object.Key, RequireVersionID: object.VersionID})
}

// applyRestore commits change, which makes object current again, with the copies
// the bucket asks of its primary when it commits.
func (s *Service) applyRestore(ctx context.Context, bucket domain.Bucket, object *domain.ObjectRecord, change store.ObjectChange) error {
	replaced := false
	for attempt := 1; ; attempt++ {
		targets, err := s.readCopyTargets(ctx, bucket, object.ProviderAccountID)
		if err != nil {
			return err
		}
		object.ReplicaStatus = "none"
		if len(targets) > 0 {
			object.ReplicaStatus = "pending"
		}
		change.Next, change.ReplicaTargets = object, targets
		change.Placement = &store.PlacementGuard{Expected: bucket.Placement}
		err = s.applyObjectChange(ctx, change)
		if errors.Is(err, store.ErrPlacementChanged) && attempt < maxCommitAttempts {
			if bucket, err = s.latestReplication(ctx, bucket); err != nil {
				return err
			}
			replaced = true
			continue
		}
		if err != nil {
			return err
		}
		if len(targets) > 0 {
			signalWorker(s.replicationWake)
		}
		if replaced {
			s.alertOffShardCommit(ctx, bucket, object.Key, object.ProviderAccountID)
		}
		return nil
	}
}

func (s *Service) GetObjectVersion(ctx context.Context, bucket, key, versionID string) (io.ReadCloser, domain.ObjectRecord, error) {
	content, err := s.OpenObject(ctx, bucket, key, versionID, nil)
	return content.Body, content.Object, err
}

// OpenObject reads the current object, or the version named by a non-empty
// versionID, asking providers that can for the selected range only.
func (s *Service) OpenObject(ctx context.Context, bucket, key, versionID string, selected RangeSelector) (ObjectContent, error) {
	if versionID == "" {
		return s.openCurrentObject(ctx, bucket, key, selected)
	}
	if unversioned, err := s.currentIsNullVersion(ctx, bucket, key, versionID); err != nil {
		return ObjectContent{}, err
	} else if unversioned {
		return s.openCurrentObject(ctx, bucket, key, selected)
	}
	object, err := s.Store.GetObjectVersion(ctx, bucket, key, versionID)
	if err != nil {
		return ObjectContent{}, err
	}
	if object.IsDeleteMarker {
		return ObjectContent{Object: object}, store.ErrNotFound
	}
	account, adapter, err := s.providerForObject(ctx, object)
	var content ObjectContent
	if err == nil {
		content, err = readBlob(ctx, adapter, account, object, object, selected)
	}
	if err != nil {
		source, current := s.currentContentOfVersion(ctx, object)
		if !current {
			return ObjectContent{Object: object}, err
		}
		primaryErr := err
		content, err = readWithFailover(false, func() (ObjectContent, error) { return ObjectContent{}, primaryErr }, s.replicaCopies(ctx, source, sameContentReplica), s.readCopy(ctx, source, selected))
		if err != nil {
			return ObjectContent{Object: object}, fmt.Errorf("read version and replicas: %w", err)
		}
	}
	content.Object = asIndexed(content.Object, object)
	return content, nil
}

// currentContentOfVersion reports whether the current object holds exactly the
// content of version, and then returns version with the current generation, which
// is what its replicas are copies of. Replicas of any other version are gone.
func (s *Service) currentContentOfVersion(ctx context.Context, version domain.ObjectRecord) (domain.ObjectRecord, bool) {
	if version.VersionID == "" || version.ChecksumSHA256 == "" {
		return version, false
	}
	current, err := s.Store.GetObject(ctx, version.Bucket, version.Key)
	if err != nil {
		return version, false
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &current); err != nil {
		return version, false
	}
	if current.VersionID != version.VersionID || current.Size != version.Size || !strings.EqualFold(current.ChecksumSHA256, version.ChecksumSHA256) {
		return version, false
	}
	version.Generation = current.Generation
	return version, true
}

// sameContentReplica is usableReplica for a version, which also demands that the
// replica records the very checksum of that version.
func sameContentReplica(source domain.ObjectRecord, replica domain.ObjectReplica) bool {
	return usableReplica(source, replica) && strings.EqualFold(replica.ChecksumSHA256, source.ChecksumSHA256)
}

func (s *Service) HeadObjectVersion(ctx context.Context, bucket, key, versionID string) (domain.ObjectRecord, error) {
	if unversioned, err := s.currentIsNullVersion(ctx, bucket, key, versionID); err != nil {
		return domain.ObjectRecord{}, err
	} else if unversioned {
		return s.HeadObject(ctx, bucket, key)
	}
	object, err := s.Store.GetObjectVersion(ctx, bucket, key, versionID)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if object.IsDeleteMarker {
		return object, store.ErrNotFound
	}
	account, adapter, err := s.providerForObject(ctx, object)
	var head domain.ObjectRecord
	if err == nil {
		head, err = adapter.Head(ctx, account, object)
	}
	if err != nil {
		source, current := s.currentContentOfVersion(ctx, object)
		if !current {
			return object, err
		}
		primaryErr := err
		head, err = readWithFailover(false, func() (domain.ObjectRecord, error) { return object, primaryErr }, s.replicaCopies(ctx, source, sameContentReplica), s.headCopy(ctx, source))
		if err != nil {
			return object, fmt.Errorf("head version and replicas: %w", err)
		}
	}
	return asIndexed(head, object), nil
}

func (s *Service) RestoreTrashObject(ctx context.Context, id string) (domain.ObjectRecord, error) {
	trash, err := s.Store.GetTrashObject(ctx, id)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	unlock, err := s.keyLocks.lock(ctx, trash.Object.Bucket, trash.Object.Key)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	defer unlock()
	if _, err := s.Store.GetObject(ctx, trash.Object.Bucket, trash.Object.Key); err == nil {
		return domain.ObjectRecord{}, fmt.Errorf("object already exists")
	} else if !errors.Is(err, store.ErrNotFound) {
		return domain.ObjectRecord{}, err
	}
	// A missing bucket has no targets; the change below refuses it.
	bucket, err := s.Store.GetBucket(ctx, trash.Object.Bucket)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return domain.ObjectRecord{}, err
	}
	restored := trash.Object
	restored.Generation = newGeneration()
	restored.UpdatedAt = time.Now().UTC()
	err = s.applyRestore(ctx, bucket, &restored, store.ObjectChange{Bucket: restored.Bucket, Key: restored.Key, RemoveTrash: &trash})
	if errors.Is(err, store.ErrGenerationConflict) {
		return domain.ObjectRecord{}, fmt.Errorf("object already exists")
	}
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	return restored, nil
}

// PurgeTrashObject removes a trash entry and reclaims its blob when nothing
// else references it. A failed physical delete is retried in the background.
func (s *Service) PurgeTrashObject(ctx context.Context, id string) error {
	trash, err := s.Store.GetTrashObject(ctx, id)
	if err != nil {
		return err
	}
	unlock, err := s.keyLocks.lock(ctx, trash.Object.Bucket, trash.Object.Key)
	if err != nil {
		return err
	}
	defer unlock()
	return s.applyObjectChange(ctx, store.ObjectChange{Bucket: trash.Object.Bucket, Key: trash.Object.Key, RemoveTrash: &trash})
}
