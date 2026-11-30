package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	placement "github.com/gnurub/bucketmux/internal/router"
	"github.com/gnurub/bucketmux/internal/store"
)

const bytesPerGiB = 1024 * 1024 * 1024

type ProviderPlacementPlan struct {
	ProviderAccountID    string  `json:"provider_account_id"`
	ProviderName         string  `json:"provider_name"`
	Eligible             bool    `json:"eligible"`
	Reason               string  `json:"reason,omitempty"`
	Priority             int     `json:"priority"`
	UsedBytes            int64   `json:"used_bytes"`
	ReservedBytes        int64   `json:"reserved_bytes"`
	CapacityBytes        int64   `json:"capacity_bytes"`
	RemainingBytes       int64   `json:"remaining_bytes"`
	CostPerGiBMonth      float64 `json:"cost_per_gib_month"`
	CurrentMonthlyCost   float64 `json:"current_monthly_cost"`
	ProjectedMonthlyCost float64 `json:"projected_monthly_cost"`
	Recommended          bool    `json:"recommended"`
}

type PlacementPlan struct {
	Bucket     string                  `json:"bucket"`
	ObjectSize int64                   `json:"object_size"`
	Providers  []ProviderPlacementPlan `json:"providers"`
	// Note explains how the placement of the bucket limits the plan.
	Note string `json:"note,omitempty"`
}

type CostOptimization struct {
	SourceProviderID       string  `json:"source_provider_id"`
	TargetProviderID       string  `json:"target_provider_id"`
	Bytes                  int64   `json:"bytes"`
	EstimatedMonthlySaving float64 `json:"estimated_monthly_saving"`
	// Note warns that the target is no shard of the placement of a bucket that
	// has data on the source.
	Note string `json:"note,omitempty"`
}

func (s *Service) PlanPlacement(ctx context.Context, bucket string, size int64) (PlacementPlan, error) {
	providers, err := s.Store.ListProviders(ctx, false)
	if err != nil {
		return PlacementPlan{}, err
	}
	plan := PlacementPlan{Bucket: bucket, ObjectSize: size}
	placed, err := s.bucketPlacement(ctx, bucket)
	if err != nil {
		return PlacementPlan{}, err
	}
	for _, provider := range providers {
		cost := floatSetting(provider.Settings, "cost_per_gb_month")
		remaining := int64(^uint64(0) >> 1)
		if provider.CapacityBytes > 0 {
			remaining = provider.CapacityBytes - provider.UsedBytes - provider.ReservedBytes
		}
		if provider.RemoteCapacityBytes > 0 {
			remoteRemaining := provider.RemoteCapacityBytes - provider.RemoteUsedBytes - provider.ReservedBytes
			if remoteRemaining < remaining {
				remaining = remoteRemaining
			}
		}
		candidate := ProviderPlacementPlan{ProviderAccountID: provider.ID, ProviderName: provider.Name, Eligible: true, Priority: provider.Priority, UsedBytes: provider.UsedBytes, ReservedBytes: provider.ReservedBytes, CapacityBytes: provider.CapacityBytes, RemainingBytes: remaining, CostPerGiBMonth: cost, CurrentMonthlyCost: float64(provider.UsedBytes) / bytesPerGiB * cost, ProjectedMonthlyCost: float64(provider.UsedBytes+size) / bytesPerGiB * cost}
		switch {
		case placed != nil && !slices.Contains(placed.ShardIDs(), provider.ID):
			candidate.Eligible, candidate.Reason = false, "not a shard of the bucket placement"
		case placed != nil && domain.IsStagingProvider(provider):
			candidate.Eligible, candidate.Reason = false, "provider has the staging role"
		case !provider.Enabled:
			candidate.Eligible, candidate.Reason = false, "provider is disabled"
		case provider.AvailabilityStatus != "" && (provider.UnavailableUntil.IsZero() || provider.UnavailableUntil.After(time.Now().UTC())):
			candidate.Eligible, candidate.Reason = false, "provider is temporarily unavailable: "+provider.AvailabilityStatus
		case remaining < size:
			candidate.Eligible, candidate.Reason = false, "insufficient capacity"
		case placement.MaxObjectSize(provider) > 0 && size > placement.MaxObjectSize(provider):
			candidate.Eligible, candidate.Reason = false, "object exceeds provider size policy"
		case intSetting(provider.Settings, "min_free_bytes") > 0 && remaining-size < intSetting(provider.Settings, "min_free_bytes"):
			candidate.Eligible, candidate.Reason = false, "minimum free capacity policy would be violated"
		}
		plan.Providers = append(plan.Providers, candidate)
	}
	sort.SliceStable(plan.Providers, func(i, j int) bool {
		left, right := plan.Providers[i], plan.Providers[j]
		if left.Eligible != right.Eligible {
			return left.Eligible
		}
		if left.Priority != right.Priority {
			return left.Priority < right.Priority
		}
		if left.CostPerGiBMonth != right.CostPerGiBMonth {
			return left.CostPerGiBMonth < right.CostPerGiBMonth
		}
		return left.RemainingBytes > right.RemainingBytes
	})
	if placed != nil {
		plan.Note = "only the shards of the bucket placement take writes; the priority strategy picks them in this order"
		if placed.Strategy != domain.PlacementStrategyPriority {
			// Recommending one would send every key there.
			plan.Note = "only the shards of the bucket placement take writes; rendezvous picks one per object key, by weight, among the eligible ones, so no single provider is recommended"
			return plan, nil
		}
	}
	for index := range plan.Providers {
		if plan.Providers[index].Eligible {
			plan.Providers[index].Recommended = true
			break
		}
	}
	return plan, nil
}

// bucketPlacement is the placement of a bucket, nil for none or for a bucket
// that does not exist.
func (s *Service) bucketPlacement(ctx context.Context, name string) (*domain.BucketPlacement, error) {
	if name == "" {
		return nil, nil
	}
	bucket, err := s.Store.GetBucket(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	return bucket.Placement, err
}

// noteOffShardTargets says which advice a placement does not allow: a bucket
// with data on the source takes no primary on a target that is no shard of it.
func (s *Service) noteOffShardTargets(ctx context.Context, advice []CostOptimization) error {
	if len(advice) == 0 {
		return nil
	}
	buckets, err := s.Store.ListBuckets(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(buckets, func(b domain.Bucket) bool { return b.Placement != nil }) {
		return nil
	}
	usage, err := s.Store.ListProviderBucketUsage(ctx)
	if err != nil {
		return err
	}
	for i := range advice {
		var names []string
		for _, bucket := range buckets {
			hasData := slices.ContainsFunc(usage, func(u domain.ProviderBucketUsage) bool {
				return u.Bucket == bucket.Name && u.ProviderAccountID == advice[i].SourceProviderID
			})
			if hasData && bucket.Placement != nil && !slices.Contains(bucket.Placement.ShardIDs(), advice[i].TargetProviderID) {
				names = append(names, bucket.Name)
			}
		}
		if len(names) > 0 {
			advice[i].Note = fmt.Sprintf("the target is not a shard of the placement of %s: moving their objects there is refused unless the placement is changed", strings.Join(names, ", "))
		}
	}
	return nil
}

func (s *Service) CostOptimizations(ctx context.Context) ([]CostOptimization, error) {
	providers, err := s.Store.ListProviders(ctx, true)
	if err != nil {
		return nil, err
	}
	var result []CostOptimization
	for _, source := range providers {
		sourceCost := floatSetting(source.Settings, "cost_per_gb_month")
		if source.UsedBytes <= 0 || sourceCost <= 0 {
			continue
		}
		var best *domain.ProviderAccount
		for index := range providers {
			target := &providers[index]
			targetCost := floatSetting(target.Settings, "cost_per_gb_month")
			if target.ID == source.ID || targetCost >= sourceCost || (target.CapacityBytes > 0 && target.CapacityBytes-target.UsedBytes < source.UsedBytes) {
				continue
			}
			if best == nil || targetCost < floatSetting(best.Settings, "cost_per_gb_month") {
				best = target
			}
		}
		if best != nil {
			saving := float64(source.UsedBytes) / bytesPerGiB * (sourceCost - floatSetting(best.Settings, "cost_per_gb_month"))
			result = append(result, CostOptimization{SourceProviderID: source.ID, TargetProviderID: best.ID, Bytes: source.UsedBytes, EstimatedMonthlySaving: saving})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].EstimatedMonthlySaving > result[j].EstimatedMonthlySaving })
	return result, s.noteOffShardTargets(ctx, result)
}

func floatSetting(settings map[string]string, key string) float64 {
	parsed, _ := strconv.ParseFloat(strings.TrimSpace(settings[key]), 64)
	if parsed < 0 {
		return 0
	}
	return parsed
}

func intSetting(settings map[string]string, key string) int64 {
	parsed, _ := strconv.ParseInt(strings.TrimSpace(settings[key]), 10, 64)
	if parsed < 0 {
		return 0
	}
	return parsed
}
