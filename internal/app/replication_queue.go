package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

const (
	replicaStatusPending   = "pending"
	replicaStatusRunning   = "running"
	replicaStatusSucceeded = "succeeded"
	replicaStatusFailed    = "failed"
)

const replicationWorkerInterval = 2 * time.Second
const replicationHeartbeatInterval = 30 * time.Second
const replicationWorkStaleAfter = 15 * time.Minute

func (s *Service) StartReplicationWorker(ctx context.Context) {
	s.runDurableWorker(ctx, durableWorker{
		name:              "replication",
		interval:          replicationWorkerInterval,
		heartbeatInterval: replicationHeartbeatInterval,
		staleAfter:        replicationWorkStaleAfter,
		wake:              s.replicationWake,
		recover: func(ctx context.Context, cutoff time.Time) error {
			_, err := s.Store.RecoverStaleObjectReplicas(ctx, cutoff)
			return err
		},
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			replica, claimed, err := s.Store.ClaimNextObjectReplica(ctx)
			if err != nil || !claimed {
				return durableWorkItem{}, claimed, err
			}
			return durableWorkItem{
				run: func(ctx context.Context) error {
					return s.RunObjectReplication(ctx, replica.Bucket, replica.Key, replica.ProviderAccountID)
				},
				heartbeat: func(ctx context.Context) error {
					return s.Store.TouchObjectReplica(ctx, replica.Bucket, replica.Key, replica.ProviderAccountID)
				},
			}, true, nil
		},
	})
}

// RunObjectReplication copies the current generation to providerID. Work for a
// generation that is replaced or deleted meanwhile is discarded.
func (s *Service) RunObjectReplication(ctx context.Context, bucket, key, providerID string) error {
	obj, err := s.Store.GetObject(ctx, bucket, key)
	if errors.Is(err, store.ErrNotFound) {
		return s.removeObjectReplica(ctx, bucket, key, providerID)
	}
	if err != nil {
		return err
	}
	row, found, err := s.objectReplica(ctx, obj, providerID)
	if err != nil || !found {
		return err
	}
	if providerID == obj.ProviderAccountID {
		// The primary already is on this provider.
		if err := s.removeObjectReplica(ctx, bucket, key, providerID); err != nil {
			return err
		}
		return s.refreshObjectReplicaStatus(ctx, bucket, key)
	}
	account, err := s.Store.GetProvider(ctx, providerID)
	if err != nil {
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	if !account.Enabled {
		return s.failObjectReplicaPermanently(ctx, obj, providerID, fmt.Errorf("provider is disabled"))
	}
	reservation := domain.ProviderReservation{ID: randomIdentifier("replica-res-", 10), ProviderAccountID: providerID, Bytes: obj.Size, ExpiresAt: time.Now().UTC().Add(time.Hour)}
	margin := intSetting(account.Settings, "quota_margin_bytes")
	if minFree := intSetting(account.Settings, "min_free_bytes"); minFree > margin {
		margin = minFree
	}
	reserved, err := s.reserveCapacity(ctx, &reclaimBudget{}, nil, reservation, margin, intSetting(account.Settings, "monthly_upload_quota_bytes"), nil)
	if err != nil {
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	if !reserved {
		return s.failObjectReplica(ctx, obj, providerID, &provider.Error{Op: "reserve replica capacity", Kind: provider.FailureQuota, Err: fmt.Errorf("provider has insufficient quota")})
	}
	// The source is exactly this generation: a later one must not be copied
	// under its name.
	primary, err := s.Store.GetProvider(ctx, obj.ProviderAccountID)
	var body io.ReadCloser
	if err == nil {
		var source ObjectContent
		source, err = s.readCurrentObject(ctx, obj, primary, nil)
		body = source.Body
	}
	if err != nil {
		s.releaseReservation(ctx, reservation.ID)
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	defer func() { _ = body.Close() }()
	input := domain.PutObjectInput{Bucket: obj.Bucket, Key: obj.Key, Size: obj.Size, ContentType: obj.ContentType, ChecksumSHA256: obj.ChecksumSHA256}
	stored, intent, err := s.writeBlob(ctx, account, input, func(attempt domain.PutObjectInput) (domain.StoredObject, error) {
		return s.putOnProvider(ctx, account, attempt, body)
	})
	if err != nil {
		s.releaseReservation(ctx, reservation.ID)
		s.recordProviderWriteFailure(ctx, account, err)
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	// Reclaims the copy unless it ends up recorded as a replica.
	committed := false
	defer func() {
		if !committed {
			s.discardBlob(ctx, intent)
		}
	}()
	if stored.ChecksumSHA256 == "" {
		stored.ChecksumSHA256 = obj.ChecksumSHA256
	}
	decrypted, adapter, err := s.providerForReplica(ctx, account)
	if err != nil {
		s.releaseReservation(ctx, reservation.ID)
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	replicaRecord := domain.ObjectRecord{Bucket: obj.Bucket, Key: obj.Key, ProviderAccountID: providerID, RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Size: stored.Size, ETag: stored.ETag, ChecksumSHA256: stored.ChecksumSHA256}
	if verifyErr := verifyReplica(ctx, adapter, decrypted, replicaRecord, obj.Size, obj.ChecksumSHA256); verifyErr != nil {
		s.releaseReservation(ctx, reservation.ID)
		return s.failObjectReplica(ctx, obj, providerID, verifyErr)
	}
	if err := s.Store.CommitProviderReservationForBlob(ctx, reservation.ID, stored.Size, intent.ID); err != nil {
		s.releaseReservation(ctx, reservation.ID)
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	cleanups, err := s.Store.CommitObjectReplica(ctx, domain.ObjectReplica{Bucket: obj.Bucket, Key: obj.Key, ProviderAccountID: providerID, Generation: obj.Generation, RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Size: stored.Size, ETag: stored.ETag, ChecksumSHA256: stored.ChecksumSHA256, Status: replicaStatusSucceeded, Attempts: max(row.Attempts, 1), MaxAttempts: max(row.MaxAttempts, 1)}, true, intent.ID)
	if errors.Is(err, store.ErrGenerationConflict) {
		// Superseded: the new state has its own replica rows.
		return s.refreshObjectReplicaStatus(ctx, obj.Bucket, obj.Key)
	}
	if err != nil {
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	committed = true
	s.runBlobCleanups(ctx, cleanups)
	return s.refreshObjectReplicaStatus(ctx, obj.Bucket, obj.Key)
}

// objectReplica returns the replica row of the current generation of obj.
func (s *Service) objectReplica(ctx context.Context, obj domain.ObjectRecord, providerID string) (domain.ObjectReplica, bool, error) {
	replicas, err := s.Store.ListObjectReplicas(ctx, obj.Bucket, obj.Key)
	if err != nil {
		return domain.ObjectReplica{}, false, err
	}
	for _, replica := range replicas {
		if replica.ProviderAccountID == providerID && replica.Generation == obj.Generation {
			return replica, true, nil
		}
	}
	return domain.ObjectReplica{}, false, nil
}

func (s *Service) removeObjectReplica(ctx context.Context, bucket, key, providerID string) error {
	cleanups, err := s.Store.RemoveObjectReplica(ctx, bucket, key, providerID)
	if err != nil {
		return err
	}
	s.runBlobCleanups(ctx, cleanups)
	return nil
}

func verifyReplica(ctx context.Context, adapter provider.Adapter, account domain.ProviderAccount, replica domain.ObjectRecord, expectedSize int64, expectedChecksum string) error {
	head, err := adapter.Head(ctx, account, replica)
	if err != nil {
		return fmt.Errorf("head replica for verification: %w", err)
	}
	if head.Size != expectedSize {
		return fmt.Errorf("replica verification mismatch: size=%d want=%d", head.Size, expectedSize)
	}
	if expectedChecksum == "" {
		return nil
	}
	checksum := head.ChecksumSHA256
	if checksum == "" {
		body, _, err := adapter.Get(ctx, account, replica)
		if err != nil {
			return fmt.Errorf("read replica for checksum verification: %w", err)
		}
		hash := sha256.New()
		_, copyErr := io.Copy(hash, body)
		closeErr := body.Close()
		if copyErr != nil {
			return fmt.Errorf("hash replica for verification: %w", copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close replica after verification: %w", closeErr)
		}
		checksum = hex.EncodeToString(hash.Sum(nil))
	}
	if !strings.EqualFold(checksum, expectedChecksum) {
		return fmt.Errorf("replica checksum mismatch: checksum=%q want=%q", checksum, expectedChecksum)
	}
	return nil
}

func (s *Service) failObjectReplica(ctx context.Context, obj domain.ObjectRecord, providerID string, cause error) error {
	replica, found, err := s.objectReplica(ctx, obj, providerID)
	if err != nil || !found {
		return cause
	}
	if replica.Attempts == 0 {
		replica.Attempts = 1
	}
	if replica.MaxAttempts <= 0 {
		replica.MaxAttempts = 5
	}
	replica.Error = cause.Error()
	if replica.Attempts < replica.MaxAttempts {
		replica.Status = replicaStatusPending
		delay := time.Duration(1<<min(replica.Attempts, 8)) * time.Second
		replica.NextAttemptAt = time.Now().UTC().Add(delay)
	} else {
		replica.Status = replicaStatusFailed
	}
	s.recordReplicaFailure(ctx, replica, cause)
	return cause
}

func (s *Service) failObjectReplicaPermanently(ctx context.Context, obj domain.ObjectRecord, providerID string, cause error) error {
	s.recordReplicaFailure(ctx, domain.ObjectReplica{Bucket: obj.Bucket, Key: obj.Key, ProviderAccountID: providerID, Generation: obj.Generation, Status: replicaStatusFailed, Error: cause.Error(), Attempts: 1, MaxAttempts: 1, NextAttemptAt: time.Now().UTC()}, cause)
	return cause
}

// recordReplicaFailure updates an existing replica of the same generation only,
// so a late failure can never bring back a removed row.
func (s *Service) recordReplicaFailure(ctx context.Context, replica domain.ObjectReplica, cause error) {
	applied, err := s.Store.UpdateObjectReplicaState(ctx, replica)
	if err != nil || !applied {
		return
	}
	if replica.Status == replicaStatusFailed {
		s.raiseAlert(ctx, domain.Alert{DedupeKey: "replica:" + replica.Bucket + ":" + replica.Key + ":" + replica.ProviderAccountID, Type: domain.AlertTypeReplicaFailed, Severity: domain.AlertSeverityCritical, ProviderAccountID: replica.ProviderAccountID, Bucket: replica.Bucket, Key: replica.Key, Message: cause.Error()})
	}
	_ = s.refreshObjectReplicaStatus(ctx, replica.Bucket, replica.Key)
}

// refreshObjectReplicaStatus recomputes the replication summary of the current
// generation. It changes no other column, so it cannot revert a newer write.
func (s *Service) refreshObjectReplicaStatus(ctx context.Context, bucket, key string) error {
	obj, err := s.Store.GetObject(ctx, bucket, key)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	replicas, err := s.Store.ListObjectReplicas(ctx, bucket, key)
	if err != nil {
		return err
	}
	total, succeeded, failed := 0, 0, 0
	for _, replica := range replicas {
		if replica.Generation != obj.Generation {
			continue
		}
		total++
		switch replica.Status {
		case replicaStatusSucceeded:
			succeeded++
		case replicaStatusFailed:
			failed++
		}
	}
	var status string
	switch {
	case total == 0:
		status = "none"
	case succeeded == total:
		status = "completed"
	case succeeded > 0:
		status = "partial"
	case failed == total:
		status = "failed"
	default:
		status = "pending"
	}
	return s.Store.SetObjectReplicaStatus(ctx, bucket, key, obj.Generation, status)
}
