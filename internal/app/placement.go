package app

// Bucket placement: validating, storing and reporting it. Writes follow it
// through Router.For and copyTargets (placement_targets.go).

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// PlacementExpectation is what a caller read before deciding on a placement. The
// change fails with store.ErrBucketChanged when that is no longer stored.
type PlacementExpectation struct {
	// CheckPlacement compares Placement, nil for none, with the stored one.
	CheckPlacement bool
	Placement      *domain.BucketPlacement
	// ReplicationProviderIDs, unless nil, must be the stored targets.
	ReplicationProviderIDs *[]string
}

func (e *PlacementExpectation) holds(stored store.StoredPlacement) bool {
	if e == nil {
		return true
	}
	if e.CheckPlacement && !e.Placement.Equal(stored.Placement) {
		return false
	}
	return e.ReplicationProviderIDs == nil || slices.Equal(*e.ReplicationProviderIDs, stored.ReplicationProviderIDs)
}

// SetBucketPlacement replaces the placement of an existing bucket and writes
// nothing else but the replication targets it determines. A nil placement
// removes it, and the targets stay as legacy ones, so that no replication stops.
func (s *Service) SetBucketPlacement(ctx context.Context, name string, placement *domain.BucketPlacement, expected *PlacementExpectation) (domain.Bucket, error) {
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	placement = placement.Normalized()
	for attempt := 1; ; attempt++ {
		stored, err := s.Store.BucketPlacement(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return domain.Bucket{}, fmt.Errorf("%w: %s", ErrNoSuchBucket, name)
		}
		if err != nil {
			return domain.Bucket{}, err
		}
		if !expected.holds(stored) {
			return domain.Bucket{}, fmt.Errorf("%w: placement or replication targets of %q", store.ErrBucketChanged, name)
		}
		targets := stored.ReplicationProviderIDs
		if placement != nil {
			if err := s.validatePlacement(ctx, placement); err != nil {
				return domain.Bucket{}, err
			}
			targets = placement.ReplicaProviders()
		} else if stored.Placement == nil {
			return s.Store.GetBucket(ctx, name)
		}
		written, err := s.Store.UpdateBucketPlacement(ctx, name, placement, targets, stored)
		if err != nil {
			return domain.Bucket{}, err
		}
		if written {
			return s.Store.GetBucket(ctx, name)
		}
		if attempt >= maxCommitAttempts {
			return domain.Bucket{}, fmt.Errorf("%w: placement of %q", store.ErrBucketChanged, name)
		}
	}
}

// BucketPlacementReport describes the placement of a bucket and what is wrong or
// risky about it now: providers may have changed since it was saved.
func (s *Service) BucketPlacementReport(ctx context.Context, name string) (domain.PlacementReport, error) {
	bucket, err := s.Store.GetBucket(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return domain.PlacementReport{}, fmt.Errorf("%w: %s", ErrNoSuchBucket, name)
	}
	if err != nil {
		return domain.PlacementReport{}, err
	}
	report := domain.PlacementReport{Bucket: bucket.Name, Placement: bucket.Placement, ReplicationProviderIDs: append([]string{}, bucket.ReplicationProviderIDs...), Copies: []domain.PlacementShardCopies{}, Warnings: []string{}}
	placement := bucket.Placement
	if placement == nil {
		return report, nil
	}
	for _, shard := range placement.Shards {
		replicas := append([]string{}, placement.ReplicaTargets(shard.Provider)...)
		report.Copies = append(report.Copies, domain.PlacementShardCopies{Shard: shard.Provider, Weight: shard.Weight, Replicas: replicas, Copies: 1 + len(replicas)})
	}
	accounts, err := s.placementAccounts(ctx)
	if err != nil {
		return domain.PlacementReport{}, err
	}
	report.RoutingEnforced = true
	if err := placement.Validate(); err != nil {
		report.Warnings = append(report.Warnings, "the stored placement is invalid: "+err.Error())
	}
	for _, problem := range domain.CheckPlacementProviders(placement, accounts, s.Config.Server.DataDir, true) {
		report.Warnings = append(report.Warnings, "the placement is no longer valid: "+problem)
	}
	for _, account := range accounts {
		if !account.Enabled && (slices.Contains(placement.ShardIDs(), account.ID) || slices.Contains(placement.ReplicaProviders(), account.ID)) {
			report.Warnings = append(report.Warnings, fmt.Sprintf("provider %q is disabled", account.ID))
		}
	}
	if mirror := placement.ReplicaProviders(); !sameElements(mirror, bucket.ReplicationProviderIDs) {
		report.Warnings = append(report.Warnings, fmt.Sprintf("the replication targets (%s) differ from those of the placement (%s), as after an edit by an older release; writes of this release follow the placement; save it again to restore the targets", strings.Join(bucket.ReplicationProviderIDs, ", "), strings.Join(mirror, ", ")))
	}
	report.Warnings = append(report.Warnings, domain.PlacementWarnings(placement, accounts, s.Config.Server.DataDir)...)
	return report, nil
}

func sameElements(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// placementAccounts returns every provider, with the secret of those whose
// storage is named by it.
func (s *Service) placementAccounts(ctx context.Context) ([]domain.ProviderAccount, error) {
	accounts, err := s.Store.ListProviders(ctx, false)
	if err != nil {
		return nil, err
	}
	for i, account := range accounts {
		if account.Kind != domain.ProviderKindVercelBlob {
			continue
		}
		// An unreadable secret only leaves the storage of the account unknown.
		if decrypted, err := s.decryptAccount(account); err == nil {
			accounts[i] = decrypted
		}
	}
	return accounts, nil
}

// validatePlacement checks a normalized placement against the stored providers.
// Only a placement that is being changed is checked: a provider removed later
// must not block unrelated bucket settings.
func (s *Service) validatePlacement(ctx context.Context, placement *domain.BucketPlacement) error {
	if err := placement.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBucketState, err)
	}
	accounts, err := s.placementAccounts(ctx)
	if err != nil {
		return err
	}
	if problems := domain.CheckPlacementProviders(placement, accounts, s.Config.Server.DataDir, true); len(problems) > 0 {
		return fmt.Errorf("%w: %s", ErrInvalidBucketState, strings.Join(problems, "; "))
	}
	return nil
}

// resolveBucketPlacement returns next as saving it over current stores it,
// having validated a placement that it changes.
func (s *Service) resolveBucketPlacement(ctx context.Context, current, next domain.Bucket) (domain.Bucket, error) {
	resolved, err := domain.ResolvePlacement(current, next)
	if err != nil {
		return domain.Bucket{}, fmt.Errorf("%w: %v", ErrInvalidBucketState, err)
	}
	if resolved.Placement == nil || resolved.Placement.Equal(current.Placement) {
		return resolved, nil
	}
	return resolved, s.validatePlacement(ctx, resolved.Placement)
}
