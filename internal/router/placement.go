package router

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

type ProviderLister interface {
	ListProviders(ctx context.Context, enabledOnly bool) ([]domain.ProviderAccount, error)
}

type PlacementRouter struct {
	store ProviderLister
}

func NewPlacementRouter(store ProviderLister) *PlacementRouter {
	return &PlacementRouter{store: store}
}

func (r *PlacementRouter) Choose(ctx context.Context, input domain.PutObjectInput, exclude map[string]bool) (domain.ProviderAccount, error) {
	chosen, _, err := r.ChooseWithShortfall(ctx, input, exclude)
	return chosen, err
}

// ChooseWithShortfall also returns the providers that were passed over only for
// lack of free capacity and that releasing bytes on may make preferable: those
// of a higher priority than the choice, or all of them when there is none. A
// provider of the same priority as the choice is as good, so it is not listed.
func (r *PlacementRouter) ChooseWithShortfall(ctx context.Context, input domain.PutObjectInput, exclude map[string]bool) (domain.ProviderAccount, []string, error) {
	providers, err := r.store.ListProviders(ctx, true)
	if err != nil {
		return domain.ProviderAccount{}, nil, err
	}
	var candidates, short []domain.ProviderAccount
	for _, p := range providers {
		if exclude != nil && exclude[p.ID] {
			continue
		}
		if providerUnavailable(p, time.Now().UTC()) {
			continue
		}
		// A provider that policy rules out stays so however much it releases.
		if violatesProviderPolicy(p, input) {
			continue
		}
		if lacksCapacity(p, input) {
			short = append(short, p)
			continue
		}
		candidates = append(candidates, p)
	}
	if len(candidates) == 0 {
		return domain.ProviderAccount{}, shortfall(short, nil), ErrNoProviderAvailable
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		leftFree := remaining(candidates[i])
		rightFree := remaining(candidates[j])
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority < candidates[j].Priority
		}
		leftCost := providerCost(candidates[i])
		rightCost := providerCost(candidates[j])
		if leftCost != rightCost {
			return leftCost < rightCost
		}
		if leftFree != rightFree {
			return leftFree > rightFree
		}
		return candidates[i].ID < candidates[j].ID
	})
	return candidates[0], shortfall(short, &candidates[0]), nil
}

func lacksCapacity(p domain.ProviderAccount, input domain.PutObjectInput) bool {
	if input.Size > remaining(p) {
		return true
	}
	minFree := int64Setting(p, "min_free_bytes")
	return minFree > 0 && remaining(p)-input.Size < minFree
}

func shortfall(short []domain.ProviderAccount, chosen *domain.ProviderAccount) []string {
	var ids []string
	for _, p := range short {
		if chosen == nil || p.Priority < chosen.Priority {
			ids = append(ids, p.ID)
		}
	}
	return ids
}

func violatesProviderPolicy(p domain.ProviderAccount, input domain.PutObjectInput) bool {
	if maxObjectSize := MaxObjectSize(p); maxObjectSize > 0 && input.Size > maxObjectSize {
		return true
	}
	if monthlyLimit := int64Setting(p, "monthly_upload_quota_bytes"); monthlyLimit > 0 {
		monthlyUsed := p.MonthlyUploadedBytes
		if p.MonthlyPeriod != time.Now().UTC().Format("2006-01") {
			monthlyUsed = 0
		}
		if monthlyUsed+p.ReservedBytes+input.Size > monthlyLimit {
			return true
		}
	}
	return false
}

// cloudinaryMaxObjectSize is the largest upload Cloudinary accepts in one
// request, which is the only way its adapter uploads.
const cloudinaryMaxObjectSize = 100_000_000

// MaxObjectSize is the largest object that may be placed on a provider, or zero
// when there is no limit.
func MaxObjectSize(p domain.ProviderAccount) int64 {
	if configured := int64Setting(p, "max_object_size_bytes"); configured > 0 {
		return configured
	}
	if p.Kind == domain.ProviderKindCloudinary {
		return cloudinaryMaxObjectSize
	}
	return 0
}

func providerCost(p domain.ProviderAccount) float64 {
	value := strings.TrimSpace(p.Settings["cost_per_gb_month"])
	if value == "" {
		return 0
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed < 0 {
		return 0
	}
	return parsed
}

func int64Setting(p domain.ProviderAccount, key string) int64 {
	value := strings.TrimSpace(p.Settings[key])
	if value == "" {
		return 0
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 0 {
		return 0
	}
	return parsed
}

func remaining(p domain.ProviderAccount) int64 {
	available := int64(1<<62 - 1)
	if p.CapacityBytes > 0 {
		available = p.CapacityBytes - p.UsedBytes - p.ReservedBytes
	}
	if p.RemoteCapacityBytes > 0 {
		remoteAvailable := p.RemoteCapacityBytes - p.RemoteUsedBytes - p.ReservedBytes
		if remoteAvailable < available {
			available = remoteAvailable
		}
	}
	return available
}

func providerUnavailable(p domain.ProviderAccount, now time.Time) bool {
	if p.AvailabilityStatus == "" {
		return false
	}
	if (p.AvailabilityStatus == "throttled" || p.AvailabilityStatus == "unavailable" || p.AvailabilityStatus == "credentials") && !p.UnavailableUntil.IsZero() && !p.UnavailableUntil.After(now) {
		return false
	}
	return true
}

var ErrNoProviderAvailable = errors.New("no provider available")
