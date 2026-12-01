package app

// Where the copies of an object go. Without a placement, to the replication
// targets of the bucket; with one, to the copy targets of the actual primary.
// Accounts can be edited after a placement was validated, so they are checked
// again when a copy is recorded and when it is made. A copy that would protect
// nothing is still recorded: its row shows what is missing until it can be made.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// sharedStorageAlertInterval bounds how often the writes of this process repeat
// the alert of one target, which costs a write transaction.
const sharedStorageAlertInterval = time.Hour

func sharedStorageAlertKey(providerID string) string {
	return "placement-same-storage:" + providerID
}

func disabledTargetAlertKey(providerID string) string {
	return "placement-target-disabled:" + providerID
}

// sharedTarget is a copy target that adds no copy: twin, the primary or another
// target, keeps its objects in the same place.
type sharedTarget struct{ id, twin string }

// copyTargets returns the providers owed a copy of content with this primary.
// accounts is every provider as read for this change; only a placement needs it.
// It also returns the targets that now share storage, which the replication
// worker refuses (placedCopyRefusal). Targets that are disabled, staging or
// deleted are owed too: the worker waits for them or reports them.
func (s *Service) copyTargets(bucket domain.Bucket, primaryID string, accounts []domain.ProviderAccount) (targets []string, shared []sharedTarget) {
	if bucket.Placement == nil {
		return replicaTargets(bucket, primaryID), nil
	}
	targets = bucket.Placement.CopyTargets(primaryID)
	return targets, s.sharedTargets(targets, primaryID, s.accountsByID(accounts))
}

// accountsByID indexes accounts, with the secret of those whose storage is named
// by it.
func (s *Service) accountsByID(accounts []domain.ProviderAccount) map[string]domain.ProviderAccount {
	byID := make(map[string]domain.ProviderAccount, len(accounts))
	for _, account := range accounts {
		byID[account.ID] = s.revealStorage(account)
	}
	return byID
}

// sharedTargets reports the targets that share storage with the primary, or with
// another target that sorts before them and may hold the copy instead.
func (s *Service) sharedTargets(targets []string, primaryID string, byID map[string]domain.ProviderAccount) []sharedTarget {
	same := func(a, b string) bool {
		first, knownA := byID[a]
		second, knownB := byID[b]
		return knownA && knownB && domain.SameStorage(first, second, s.Config.Server.DataDir)
	}
	var shared []sharedTarget
	ordered := slices.Sorted(slices.Values(targets))
	for i, id := range ordered {
		if same(id, primaryID) {
			shared = append(shared, sharedTarget{id: id, twin: primaryID})
			continue
		}
		if domain.IsStagingProvider(byID[id]) {
			continue
		}
		if j := slices.IndexFunc(ordered[:i], func(other string) bool {
			return same(id, other) && !same(other, primaryID) && !domain.IsStagingProvider(byID[other])
		}); j >= 0 {
			shared = append(shared, sharedTarget{id: id, twin: ordered[j]})
		}
	}
	return shared
}

// readCopyTargets is copyTargets for changes that have not listed the providers.
// It reads them only for a bucket with a placement.
func (s *Service) readCopyTargets(ctx context.Context, bucket domain.Bucket, primaryID string) ([]string, error) {
	var accounts []domain.ProviderAccount
	if bucket.Placement != nil {
		var err error
		if accounts, err = s.Store.ListProviders(ctx, false); err != nil {
			return nil, err
		}
	}
	targets, shared := s.copyTargets(bucket, primaryID, accounts)
	s.alertSharedStorage(ctx, bucket.Name, primaryID, shared)
	return targets, nil
}

// latestReplication returns bucket with the placement and replication targets
// stored now, for a commit that lost them to a concurrent change.
func (s *Service) latestReplication(ctx context.Context, bucket domain.Bucket) (domain.Bucket, error) {
	latest, err := s.Store.GetBucket(ctx, bucket.Name)
	if err != nil {
		return bucket, fmt.Errorf("read the changed placement: %w", err)
	}
	bucket.Placement, bucket.ReplicationEnabled, bucket.ReplicationProviderIDs = latest.Placement, latest.ReplicationEnabled, latest.ReplicationProviderIDs
	return bucket, nil
}

// alertOffShardCommit reports content that was committed on a provider that
// stopped being a shard while it was being written. It stays there, with the
// copies of a primary outside the shards.
func (s *Service) alertOffShardCommit(ctx context.Context, bucket domain.Bucket, key, primaryID string) {
	if bucket.Placement == nil || slices.Contains(bucket.Placement.ShardIDs(), primaryID) {
		return
	}
	message := fmt.Sprintf("object %q of bucket %q was committed on provider %q, which stopped being a shard of its placement meanwhile: it stays there, copied to every replica target, until it is moved to a shard or rewritten", key, bucket.Name, primaryID)
	log.Printf("placement: %s", message)
	s.raiseAlert(context.WithoutCancel(ctx), domain.Alert{DedupeKey: offShardAlertKey(bucket.Name, primaryID), Type: domain.AlertTypePlacementOffShard, Severity: domain.AlertSeverityWarning, ProviderAccountID: primaryID, Bucket: bucket.Name, Key: key, Message: message})
}

func offShardAlertKey(bucket, providerID string) string {
	return "placement-off-shard:" + bucket + ":" + providerID
}

// revealStorage decrypts the secret of an account whose storage is named by it.
// An unreadable secret only leaves that storage unknown.
func (s *Service) revealStorage(account domain.ProviderAccount) domain.ProviderAccount {
	if account.Kind != domain.ProviderKindVercelBlob {
		return account
	}
	if decrypted, err := s.decryptAccount(account); err == nil {
		return decrypted
	}
	return account
}

func (s *Service) alertSharedStorage(ctx context.Context, bucket, primaryID string, shared []sharedTarget) {
	for _, target := range shared {
		now := time.Now()
		if last, ok := s.sharedStorageAlerted.Load(target.id); ok && now.Sub(last.(time.Time)) < sharedStorageAlertInterval {
			continue
		}
		s.sharedStorageAlerted.Store(target.id, now)
		message := fmt.Sprintf("replica target %q of bucket %q is now the same storage as the primary %q: the copies it is owed are not made; fix the provider accounts or the placement", target.id, bucket, primaryID)
		if target.twin != primaryID {
			message = fmt.Sprintf("replica targets %q and %q of bucket %q are now the same storage: only one of them can hold a copy of an object, so it has fewer copies than the placement asks for; fix the provider accounts or the placement", target.id, target.twin, bucket)
		}
		log.Printf("placement: %s", message)
		s.raiseAlert(context.WithoutCancel(ctx), domain.Alert{DedupeKey: sharedStorageAlertKey(target.id), Type: domain.AlertTypePlacementTarget, Severity: domain.AlertSeverityCritical, ProviderAccountID: target.id, Bucket: bucket, Message: message})
	}
}

// resolvePlacementTargetAlerts closes the alerts that the recovery of a provider
// ended: its own disabled alert, and the shared storage alerts of the targets in
// its placements whose condition is gone. A health test says nothing about
// shared storage, so that is checked again.
func (s *Service) resolvePlacementTargetAlerts(ctx context.Context, providerID string) {
	_ = s.Store.ResolveAlert(ctx, disabledTargetAlertKey(providerID))
	buckets, err := s.Store.ListBuckets(ctx)
	if err != nil {
		s.recordWorkerFailure("replication", err)
		return
	}
	accounts, err := s.Store.ListProviders(ctx, false)
	if err != nil {
		s.recordWorkerFailure("replication", err)
		return
	}
	candidates := []string{providerID}
	for _, bucket := range buckets {
		targets := bucket.Placement.ReplicaProviders()
		if slices.Contains(targets, providerID) || slices.Contains(bucket.Placement.ShardIDs(), providerID) {
			candidates = append(candidates, targets...)
		}
	}
	slices.Sort(candidates)
	check := sharedStorageCheck{buckets: buckets, byID: s.accountsByID(accounts)}
	for _, id := range slices.Compact(candidates) {
		shared, err := s.stillShared(ctx, &check, id)
		if err != nil {
			s.recordWorkerFailure("replication", err)
			continue
		}
		if !shared {
			s.sharedStorageAlerted.Delete(id)
			_ = s.Store.ResolveAlert(ctx, sharedStorageAlertKey(id))
		}
	}
}

// sharedStorageCheck is the state one re-evaluation of alerts reads.
type sharedStorageCheck struct {
	buckets []domain.Bucket
	byID    map[string]domain.ProviderAccount
	// usage is read only when a primary outside the shards could matter.
	usage       []domain.ProviderBucketUsage
	usageLoaded bool
}

// stillShared reports whether some primary of a placed bucket would still find
// the target sharing storage: a shard, or a provider outside the shards that
// holds objects of the bucket.
func (s *Service) stillShared(ctx context.Context, check *sharedStorageCheck, targetID string) (bool, error) {
	isTarget := func(shared sharedTarget) bool { return shared.id == targetID }
	for _, bucket := range check.buckets {
		placement := bucket.Placement
		if !slices.Contains(placement.ReplicaProviders(), targetID) {
			continue
		}
		affected := func(primaryID string) bool {
			return slices.ContainsFunc(s.sharedTargets(placement.CopyTargets(primaryID), primaryID, check.byID), isTarget)
		}
		if slices.ContainsFunc(placement.ShardIDs(), affected) {
			return true, nil
		}
		for primaryID := range check.byID {
			if slices.Contains(placement.ShardIDs(), primaryID) || !affected(primaryID) {
				continue
			}
			if !check.usageLoaded {
				usage, err := s.Store.ListProviderBucketUsage(ctx)
				if err != nil {
					return false, err
				}
				check.usage, check.usageLoaded = usage, true
			}
			if slices.ContainsFunc(check.usage, func(u domain.ProviderBucketUsage) bool {
				return u.Bucket == bucket.Name && u.ProviderAccountID == primaryID
			}) {
				return true, nil
			}
		}
	}
	return false, nil
}

// alertDisabledTarget says that a placement misses copies because one of its
// targets is disabled. The disabled targets of other buckets raise no alert.
func (s *Service) alertDisabledTarget(ctx context.Context, providerID string) {
	buckets, err := s.Store.ListBuckets(ctx)
	if err != nil {
		s.recordWorkerFailure("replication", err)
		return
	}
	var names []string
	for _, bucket := range buckets {
		if bucket.Placement != nil && slices.Contains(bucket.Placement.ReplicaProviders(), providerID) {
			names = append(names, bucket.Name)
		}
	}
	if len(names) > 0 {
		s.raiseAlert(ctx, domain.Alert{DedupeKey: disabledTargetAlertKey(providerID), Type: domain.AlertTypePlacementTarget, Severity: domain.AlertSeverityWarning, ProviderAccountID: providerID, Message: fmt.Sprintf("replica target %q of the placement of %s is disabled: its copies are missing until it is enabled", providerID, strings.Join(names, ", "))})
	}
}

// placedCopyRefusal says why a recorded copy of an object of a bucket with a
// placement must not be made now.
func (s *Service) placedCopyRefusal(ctx context.Context, obj domain.ObjectRecord, target domain.ProviderAccount) (error, error) {
	bucket, err := s.Store.GetBucket(ctx, obj.Bucket)
	// Without a bucket row there is no placement.
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil || bucket.Placement == nil {
		return nil, err
	}
	if domain.IsStagingProvider(target) {
		return fmt.Errorf("replica target %q has the staging role and gets no copies", target.ID), nil
	}
	primary, err := s.Store.GetProvider(ctx, obj.ProviderAccountID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	primary, target = s.revealStorage(primary), s.revealStorage(target)
	if domain.SameStorage(primary, target, s.Config.Server.DataDir) {
		return fmt.Errorf("replica target %q is the same storage as the primary %q, so a copy there would protect nothing", target.ID, primary.ID), nil
	}
	return s.duplicateCopyRefusal(ctx, obj, primary, target)
}

// duplicateCopyRefusal keeps two targets that share storage from both counting
// a copy. The one that already holds it keeps it. Until then it is made by the
// first, in the order of their IDs, that takes writes, so that instances working
// on both at once agree.
func (s *Service) duplicateCopyRefusal(ctx context.Context, obj domain.ObjectRecord, primary, target domain.ProviderAccount) (error, error) {
	dataDir := s.Config.Server.DataDir
	// An account that does not say where it stores shares nothing.
	if !domain.SameStorage(target, target, dataDir) {
		return nil, nil
	}
	replicas, err := s.Store.ListObjectReplicas(ctx, obj.Bucket, obj.Key)
	if err != nil {
		return nil, err
	}
	for _, replica := range replicas {
		id := replica.ProviderAccountID
		held := replica.Status == replicaStatusSucceeded
		if replica.Generation != obj.Generation || id == target.ID || id == primary.ID || !held && (id > target.ID || replica.Status == replicaStatusFailed) {
			continue
		}
		other, err := s.Store.GetProvider(ctx, id)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		other = s.revealStorage(other)
		if !domain.SameStorage(target, other, dataDir) {
			continue
		}
		if held {
			return fmt.Errorf("replica target %q is the same storage as %q, which holds a copy already, so a second one there would protect nothing", target.ID, id), nil
		}
		if takesWrites(other, time.Now()) && !domain.IsStagingProvider(other) && !domain.SameStorage(primary, other, dataDir) {
			return fmt.Errorf("replica target %q is the same storage as %q, which gets the copy, so a second one there would protect nothing", target.ID, id), nil
		}
	}
	return nil, nil
}

// refusePrimary reports why a bucket with a placement may not get a primary on
// the account.
func refusePrimary(bucket domain.Bucket, account domain.ProviderAccount) error {
	switch {
	case bucket.Placement == nil:
		return nil
	case !slices.Contains(bucket.Placement.ShardIDs(), account.ID):
		return fmt.Errorf("provider %q is not a shard of the placement of bucket %q (shards: %s): add it to the placement first", account.ID, bucket.Name, strings.Join(bucket.Placement.ShardIDs(), ", "))
	case domain.IsStagingProvider(account):
		return fmt.Errorf("provider %q has the staging role and takes no primaries of bucket %q", account.ID, bucket.Name)
	}
	return nil
}
