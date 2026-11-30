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

const (
	replicaMaxRetryDelay = time.Hour
	// A replica that keeps failing raises a warning after this many attempts and
	// turns critical after failing for this long.
	replicaWarningAttempts = 5
	replicaCriticalAfter   = 24 * time.Hour
	// From then on it is retried less often: each attempt costs a read of the
	// source and an upload.
	replicaStaleRetryDelay = 6 * time.Hour
)

// How long the copies of a target that takes no writes wait before they are
// looked at again. Saving or passing a health test wakes them earlier.
const (
	replicaDisabledDeferral = 6 * time.Hour
	// replicaPausedDeferral also bounds how late a pause that ended early, or
	// that has no deadline, is noticed.
	replicaPausedDeferral = 15 * time.Minute
)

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
	if errors.Is(err, store.ErrNotFound) {
		return s.failObjectReplicaPermanently(ctx, obj, providerID, fmt.Errorf("replica target provider %q no longer exists", providerID))
	}
	if err != nil {
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	refusal, err := s.placedCopyRefusal(ctx, obj, account)
	if err != nil {
		return s.failObjectReplica(ctx, obj, providerID, err)
	}
	if refusal != nil {
		return s.refuseObjectReplica(ctx, obj, providerID, refusal)
	}
	if !takesWrites(account, time.Now()) {
		return s.deferReplicas(ctx, row, account)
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
		// It may have been disabled or paused since it was read.
		if latest, err := s.Store.GetProvider(ctx, providerID); err == nil && !takesWrites(latest, time.Now()) {
			return s.deferReplicas(ctx, row, latest)
		}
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
		s.recordReplicaWriteFailure(ctx, account, row.Attempts, err)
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

// deferReplicas postpones the due copies of a target that takes no writes. A
// copy that was not attempted has not failed.
func (s *Service) deferReplicas(ctx context.Context, row domain.ObjectReplica, account domain.ProviderAccount) error {
	now := time.Now().UTC()
	reason, until := "waiting: the target provider is disabled", now.Add(replicaDisabledDeferral)
	if account.Enabled {
		reason, until = "waiting: the target provider is paused ("+account.AvailabilityStatus+")", now.Add(replicaPausedDeferral)
		if account.UnavailableUntil.After(now) && account.UnavailableUntil.Before(until) {
			until = account.UnavailableUntil
		}
	}
	if err := s.Store.DeferObjectReplicas(ctx, row, until, reason); err != nil {
		return err
	}
	// The target may have recovered meanwhile. A recovery after this read finds
	// the copies deferred and wakes them itself.
	latest, err := s.Store.GetProvider(ctx, account.ID)
	if err != nil {
		return err
	}
	if takesWrites(latest, time.Now()) {
		s.wakeReplicas(ctx, latest.ID)
	} else if !latest.Enabled {
		s.alertDisabledTarget(ctx, latest.ID)
	}
	return nil
}

// wakeReplicas retries the waiting copies of a target now. It is best effort:
// they come due by themselves.
func (s *Service) wakeReplicas(ctx context.Context, providerID string) {
	woken, err := s.Store.WakeObjectReplicas(ctx, providerID)
	if err != nil {
		s.recordWorkerFailure("replication", err)
		return
	}
	if woken > 0 {
		signalWorker(s.replicationWake)
	}
}

// recordReplicaWriteFailure pauses a target only when the failure speaks for the
// whole provider. Retries have no limit, so an object it always rejects, or many
// of them, as under a denied prefix, must not keep it from taking other writes.
func (s *Service) recordReplicaWriteFailure(ctx context.Context, account domain.ProviderAccount, attempts int, cause error) {
	kind, _, ok := provider.Failure(cause)
	if !ok {
		return
	}
	switch kind {
	case provider.FailureThrottled, provider.FailureQuota:
		// A health test cannot see these, so only young copies are believed.
		if attempts >= replicaWarningAttempts {
			return
		}
	case provider.FailureCredentials, provider.FailureUnavailable:
		// These may concern one object. A real outage fails the health test too.
		if s.CheckProviderHealth(ctx, account).Status == domain.ProviderHealthHealthy || ctx.Err() != nil {
			return
		}
	default:
		return
	}
	s.recordProviderWriteFailure(ctx, account, cause)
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

// failObjectReplica schedules another attempt. Retries have no limit: an outage
// or a disabled target ends sooner or later, and the copy is still owed.
func (s *Service) failObjectReplica(ctx context.Context, obj domain.ObjectRecord, providerID string, cause error) error {
	replica, found, err := s.objectReplica(ctx, obj, providerID)
	if err != nil || !found {
		return cause
	}
	now := time.Now().UTC()
	replica.Attempts = max(replica.Attempts, 1)
	replica.Status = replicaStatusPending
	replica.NextAttemptAt = now.Add(replicaRetryDelay(replica.Attempts))
	var severity string
	if replica.FailedSince.IsZero() {
		replica.FailedSince = now
	}
	switch {
	case now.Sub(replica.FailedSince) >= replicaCriticalAfter:
		severity = domain.AlertSeverityCritical
		replica.NextAttemptAt = now.Add(replicaStaleRetryDelay)
	case replica.Attempts >= replicaWarningAttempts:
		severity = domain.AlertSeverityWarning
	}
	s.recordReplicaFailure(ctx, replica, severity, cause)
	return cause
}

// refuseObjectReplica keeps a copy that must not be made as long as the accounts
// stay as they are. It is retried like a failure, which reads and writes nothing,
// and raises its alert at once.
func (s *Service) refuseObjectReplica(ctx context.Context, obj domain.ObjectRecord, providerID string, cause error) error {
	replica, found, err := s.objectReplica(ctx, obj, providerID)
	if err != nil || !found {
		return cause
	}
	now := time.Now().UTC()
	replica.Attempts = max(replica.Attempts, 1)
	replica.Status = replicaStatusPending
	replica.NextAttemptAt = now.Add(max(replicaRetryDelay(replica.Attempts), replicaPausedDeferral))
	if replica.FailedSince.IsZero() {
		replica.FailedSince = now
	}
	s.recordReplicaFailure(ctx, replica, domain.AlertSeverityWarning, cause)
	return cause
}

// replicaRetryDelay doubles from two seconds up to replicaMaxRetryDelay.
func replicaRetryDelay(attempts int) time.Duration {
	// 2^12 seconds already exceed the cap, and a larger shift could overflow.
	return min(time.Second<<min(max(attempts, 1), 12), replicaMaxRetryDelay)
}

// failObjectReplicaPermanently gives up on a copy that can never succeed.
func (s *Service) failObjectReplicaPermanently(ctx context.Context, obj domain.ObjectRecord, providerID string, cause error) error {
	replica, found, err := s.objectReplica(ctx, obj, providerID)
	if err != nil || !found {
		return cause
	}
	replica.Status, replica.NextAttemptAt = replicaStatusFailed, time.Time{}
	if replica.FailedSince.IsZero() {
		replica.FailedSince = time.Now().UTC()
	}
	s.recordReplicaFailure(ctx, replica, domain.AlertSeverityCritical, cause)
	return cause
}

// recordReplicaFailure updates an existing replica of the same generation only,
// so a late failure can never bring back a removed row. A non-empty severity
// raises or updates the one alert of the replica.
func (s *Service) recordReplicaFailure(ctx context.Context, replica domain.ObjectReplica, severity string, cause error) {
	replica.Error = cause.Error()
	applied, err := s.Store.UpdateObjectReplicaState(ctx, replica)
	if err != nil || !applied {
		return
	}
	if severity != "" {
		alertKey := domain.ReplicaAlertKey(replica.Bucket, replica.Key, replica.ProviderAccountID)
		s.raiseAlert(ctx, domain.Alert{DedupeKey: alertKey, Type: domain.AlertTypeReplicaFailed, Severity: severity, ProviderAccountID: replica.ProviderAccountID, Bucket: replica.Bucket, Key: replica.Key, Message: cause.Error()})
		// Removing the row resolves an alert only once there is one, and the row
		// may have been removed before it was raised.
		if _, found, err := s.objectReplica(ctx, domain.ObjectRecord{Bucket: replica.Bucket, Key: replica.Key, Generation: replica.Generation}, replica.ProviderAccountID); err == nil && !found {
			_ = s.Store.ResolveAlert(ctx, alertKey)
		}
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
