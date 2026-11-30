package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

const MigrationMoveConfirmationPhrase = "Migrate permanently"

const migrationWorkerInterval = 2 * time.Second
const migrationHeartbeatInterval = 30 * time.Second
const migrationWorkStaleAfter = 15 * time.Minute

type CreateMigrationJobInput struct {
	Bucket           string
	Prefix           string
	SourceProviderID string
	TargetProviderID string
	Mode             string
	Confirm          string
}

func (s *Service) CreateMigrationJob(ctx context.Context, input CreateMigrationJobInput) (domain.MigrationJob, error) {
	job := domain.MigrationJob{
		ID:               newMigrationID(),
		Bucket:           strings.TrimSpace(input.Bucket),
		Prefix:           strings.Trim(strings.TrimSpace(input.Prefix), "/"),
		SourceProviderID: strings.TrimSpace(input.SourceProviderID),
		TargetProviderID: strings.TrimSpace(input.TargetProviderID),
		Mode:             strings.TrimSpace(input.Mode),
		Status:           domain.MigrationStatusPending,
	}
	if job.Mode == "" {
		job.Mode = domain.MigrationModeCopy
	}
	if job.Bucket == "" || job.SourceProviderID == "" || job.TargetProviderID == "" {
		return domain.MigrationJob{}, fmt.Errorf("bucket, source_provider_id and target_provider_id are required")
	}
	if job.SourceProviderID == job.TargetProviderID {
		return domain.MigrationJob{}, fmt.Errorf("source and target providers must be different")
	}
	if job.Mode != domain.MigrationModeCopy && job.Mode != domain.MigrationModeMove {
		return domain.MigrationJob{}, fmt.Errorf("mode must be copy or move")
	}
	if job.Mode == domain.MigrationModeMove && input.Confirm != MigrationMoveConfirmationPhrase {
		return domain.MigrationJob{}, fmt.Errorf("confirmation must exactly match %q", MigrationMoveConfirmationPhrase)
	}
	bucket, err := s.Store.GetBucket(ctx, job.Bucket)
	if err != nil {
		return domain.MigrationJob{}, fmt.Errorf("bucket not found: %w", err)
	}
	if source, err := s.Store.GetProvider(ctx, job.SourceProviderID); err != nil {
		return domain.MigrationJob{}, fmt.Errorf("source provider not found: %w", err)
	} else if !source.Enabled {
		return domain.MigrationJob{}, fmt.Errorf("source provider is disabled")
	}
	if target, err := s.Store.GetProvider(ctx, job.TargetProviderID); err != nil {
		return domain.MigrationJob{}, fmt.Errorf("target provider not found: %w", err)
	} else if !target.Enabled {
		return domain.MigrationJob{}, fmt.Errorf("target provider is disabled")
	} else if job.Mode == domain.MigrationModeMove {
		// A move writes primaries; a copy adds a replica anywhere.
		if err := refusePrimary(bucket, target); err != nil {
			return domain.MigrationJob{}, err
		}
	}
	if err := s.Store.CreateMigrationJob(ctx, job); err != nil {
		return domain.MigrationJob{}, err
	}
	signalWorker(s.migrationWake)
	return s.Store.GetMigrationJob(ctx, job.ID)
}

func (s *Service) StartMigrationWorker(ctx context.Context) {
	s.runDurableWorker(ctx, durableWorker{
		name:              "migration",
		interval:          migrationWorkerInterval,
		heartbeatInterval: migrationHeartbeatInterval,
		staleAfter:        migrationWorkStaleAfter,
		wake:              s.migrationWake,
		recover: func(ctx context.Context, cutoff time.Time) error {
			_, err := s.Store.RecoverStaleMigrationJobs(ctx, cutoff)
			return err
		},
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			job, claimed, err := s.Store.ClaimNextMigrationJob(ctx)
			if err != nil || !claimed {
				return durableWorkItem{}, claimed, err
			}
			return durableWorkItem{
				run: func(ctx context.Context) error {
					return s.RunMigrationJob(ctx, job.ID)
				},
				heartbeat: func(ctx context.Context) error {
					return s.Store.TouchMigrationJob(ctx, job.ID)
				},
			}, true, nil
		},
	})
}

func (s *Service) RunMigrationJob(ctx context.Context, id string) error {
	job, err := s.Store.GetMigrationJob(ctx, id)
	if err != nil {
		return err
	}
	if job.Status == domain.MigrationStatusCompleted || job.Status == domain.MigrationStatusFailed {
		return nil
	}
	job.Status = domain.MigrationStatusRunning
	if job.StartedAt.IsZero() {
		job.StartedAt = time.Now().UTC()
	}
	if err := s.Store.UpdateMigrationJob(ctx, job); err != nil {
		return err
	}
	objects, err := s.migrationObjects(ctx, job)
	if err != nil {
		job.Status = domain.MigrationStatusFailed
		job.LastError = err.Error()
		job.FinishedAt = time.Now().UTC()
		_ = s.Store.UpdateMigrationJob(ctx, job)
		return err
	}
	job.TotalObjects = len(objects)
	if err := s.Store.UpdateMigrationJob(ctx, job); err != nil {
		return err
	}
	for _, obj := range objects {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		job.CurrentKey = obj.Key
		if err := s.Store.UpdateMigrationJob(ctx, job); err != nil {
			return err
		}
		err := s.migrateObjectToProvider(ctx, obj, job.TargetProviderID, job.Mode)
		job.ProcessedObjects++
		if err != nil {
			job.FailedObjects++
			job.LastError = fmt.Sprintf("%s: %v", obj.Key, err)
		} else {
			job.SucceededObjects++
		}
		if err := s.Store.UpdateMigrationJob(ctx, job); err != nil {
			return err
		}
	}
	job.CurrentKey = ""
	job.FinishedAt = time.Now().UTC()
	if job.FailedObjects > 0 {
		job.Status = domain.MigrationStatusFailed
	} else {
		job.Status = domain.MigrationStatusCompleted
	}
	return s.Store.UpdateMigrationJob(ctx, job)
}

func (s *Service) migrationObjects(ctx context.Context, job domain.MigrationJob) ([]domain.ObjectRecord, error) {
	var out []domain.ObjectRecord
	startAfter := ""
	for {
		objects, err := s.Store.ListObjectsAfter(ctx, job.Bucket, job.Prefix, startAfter, 1000)
		if err != nil {
			return nil, err
		}
		if len(objects) == 0 {
			break
		}
		for _, obj := range objects {
			if obj.ProviderAccountID == job.SourceProviderID {
				out = append(out, obj)
			}
		}
		if len(objects) < 1000 {
			break
		}
		startAfter = objects[len(objects)-1].Key
	}
	return out, nil
}

func (s *Service) migrateObjectToProvider(ctx context.Context, obj domain.ObjectRecord, targetProviderID, mode string) error {
	sourceAccount, sourceAdapter, err := s.providerForObject(ctx, obj)
	if err != nil {
		return err
	}
	targetAccount, err := s.Store.GetProvider(ctx, targetProviderID)
	if err != nil {
		return err
	}
	if !targetAccount.Enabled {
		return fmt.Errorf("target provider is disabled")
	}
	if mode == domain.MigrationModeMove {
		// The placement may have changed since the job was created.
		if _, _, err := s.movedCopyTargets(ctx, obj.Bucket, targetAccount); err != nil {
			return err
		}
	} else if refusal, err := s.placedCopyRefusal(ctx, obj, targetAccount); err != nil || refusal != nil {
		return errors.Join(refusal, err)
	}
	reservation := domain.ProviderReservation{ID: randomIdentifier("migration-res-", 10), ProviderAccountID: targetProviderID, Bytes: obj.Size, ExpiresAt: time.Now().UTC().Add(time.Hour)}
	margin := intSetting(targetAccount.Settings, "quota_margin_bytes")
	if minFree := intSetting(targetAccount.Settings, "min_free_bytes"); minFree > margin {
		margin = minFree
	}
	reserved, err := s.reserveCapacity(ctx, &reclaimBudget{}, nil, reservation, margin, intSetting(targetAccount.Settings, "monthly_upload_quota_bytes"), nil)
	if err != nil {
		return err
	}
	if !reserved {
		return fmt.Errorf("target provider has insufficient quota")
	}
	body, _, err := sourceAdapter.Get(ctx, sourceAccount, obj)
	if err != nil {
		s.releaseReservation(ctx, reservation.ID)
		return err
	}
	defer func() { _ = body.Close() }()
	input := domain.PutObjectInput{Bucket: obj.Bucket, Key: obj.Key, Size: obj.Size, ContentType: obj.ContentType, ChecksumSHA256: obj.ChecksumSHA256}
	sourceHash := sha256.New()
	source := io.TeeReader(body, sourceHash)
	stored, intent, err := s.writeBlob(ctx, targetAccount, input, func(attempt domain.PutObjectInput) (domain.StoredObject, error) {
		return s.putOnProvider(ctx, targetAccount, attempt, source)
	})
	if err != nil {
		s.releaseReservation(ctx, reservation.ID)
		s.recordProviderWriteFailure(ctx, targetAccount, err)
		return err
	}
	// Reclaims the copy unless the index ends up referencing it.
	committed := false
	defer func() {
		if !committed {
			s.discardBlob(ctx, intent)
		}
	}()
	if err := s.Store.CommitProviderReservationForBlob(ctx, reservation.ID, stored.Size, intent.ID); err != nil {
		s.releaseReservation(ctx, reservation.ID)
		return err
	}
	// The source stream must have been complete, and the target must return
	// exactly those bytes, before the copy can stand in for the source.
	checksum := hex.EncodeToString(sourceHash.Sum(nil))
	if obj.ChecksumSHA256 != "" && !strings.EqualFold(obj.ChecksumSHA256, checksum) {
		return fmt.Errorf("source object %s/%s does not match its recorded checksum", obj.Bucket, obj.Key)
	}
	decryptedTarget, targetAdapter, err := s.providerForReplica(ctx, targetAccount)
	if err != nil {
		return err
	}
	migrated := obj
	migrated.ProviderAccountID = targetProviderID
	migrated.RemoteBucket = stored.RemoteBucket
	migrated.RemoteKey = stored.RemoteKey
	migrated.Size = stored.Size
	migrated.ContentType = stored.ContentType
	migrated.ETag = stored.ETag
	migrated.ChecksumSHA256 = checksum
	if err := verifyBlobContent(ctx, targetAdapter, decryptedTarget, migrated, obj.Size, checksum); err != nil {
		return fmt.Errorf("verify migrated copy: %w", err)
	}
	var cleanups, owed []string
	if mode == domain.MigrationModeCopy {
		cleanups, err = s.Store.CommitObjectReplica(ctx, domain.ObjectReplica{Bucket: obj.Bucket, Key: obj.Key, ProviderAccountID: targetProviderID, Generation: obj.Generation, RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Size: stored.Size, ETag: stored.ETag, ChecksumSHA256: checksum, Status: replicaStatusSucceeded}, false, intent.ID)
	} else {
		// Repoint the index only if it still holds the generation that was
		// copied; otherwise the copy is stale and the source must be left alone.
		// Read again: the copy may have taken long. A placement that changes
		// before the commit is read once more, and may refuse the move.
		for attempt := 1; ; attempt++ {
			var guard store.PlacementGuard
			if owed, guard, err = s.movedCopyTargets(ctx, obj.Bucket, targetAccount); err != nil {
				return err
			}
			if s.beforeContentCommit != nil {
				s.beforeContentCommit()
			}
			cleanups, err = s.Store.RelocateObject(ctx, store.Relocation{From: obj, To: migrated, IntentID: intent.ID, ReplicaTargets: owed, Placement: &guard})
			if !errors.Is(err, store.ErrPlacementChanged) || attempt >= maxCommitAttempts {
				break
			}
		}
	}
	if errors.Is(err, store.ErrGenerationConflict) {
		return fmt.Errorf("object %s/%s changed during migration: %w", obj.Bucket, obj.Key, err)
	}
	if err != nil {
		return err
	}
	committed = true
	if len(owed) > 0 {
		signalWorker(s.replicationWake)
	}
	s.runBlobCleanups(ctx, cleanups)
	return s.refreshObjectReplicaStatus(ctx, obj.Bucket, obj.Key)
}

// movedCopyTargets refuses a move that would leave the shards of the bucket and
// returns the copies its new primary owes, with the guard of the placement that
// decided them. A move without a placement owes none, as before.
func (s *Service) movedCopyTargets(ctx context.Context, bucketName string, target domain.ProviderAccount) ([]string, store.PlacementGuard, error) {
	var guard store.PlacementGuard
	bucket, err := s.Store.GetBucket(ctx, bucketName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, guard, nil
	}
	if err != nil || bucket.Placement == nil {
		return nil, guard, err
	}
	guard.Expected = bucket.Placement
	if err := refusePrimary(bucket, target); err != nil {
		return nil, guard, err
	}
	targets, err := s.readCopyTargets(ctx, bucket, target.ID)
	return targets, guard, err
}

func newMigrationID() string {
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return fmt.Sprintf("mig-%d", time.Now().UnixNano())
	}
	return "mig-" + hex.EncodeToString(bytes[:])
}
