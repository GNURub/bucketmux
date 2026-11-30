package router

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func shards(entries ...any) []domain.PlacementShard {
	var out []domain.PlacementShard
	for i := 0; i < len(entries); i += 2 {
		out = append(out, domain.PlacementShard{Provider: entries[i].(string), Weight: entries[i+1].(int)})
	}
	return out
}

// These vectors come from an independent implementation of
// weight / -ln(u), u = (first 52 bits of SHA-256(shard \x00 bucket \x00 key) + 0.5) / 2^52.
// The algorithm is FROZEN: changing it moves the shard of existing keys, so that
// instances of two releases disagree and overwrites change shards. Never update
// these expectations to make a change pass.
func TestRankShardsGoldenVectors(t *testing.T) {
	two := shards("r2-a", 1, "s3-a", 1)
	weighted := shards("r2-a", 3, "s3-a", 1, "gcs-a", 2, "b2-a", 1)
	for _, tt := range []struct {
		bucket, key   string
		two, weighted []string
	}{
		{"images", "a", []string{"s3-a", "r2-a"}, []string{"b2-a", "s3-a", "r2-a", "gcs-a"}},
		{"images", "b", []string{"r2-a", "s3-a"}, []string{"gcs-a", "r2-a", "s3-a", "b2-a"}},
		{"images", "photos/2026/cat.jpg", []string{"r2-a", "s3-a"}, []string{"gcs-a", "b2-a", "r2-a", "s3-a"}},
		{"videos", "photos/2026/cat.jpg", []string{"s3-a", "r2-a"}, []string{"r2-a", "s3-a", "gcs-a", "b2-a"}},
		{"images", "", []string{"s3-a", "r2-a"}, []string{"r2-a", "b2-a", "s3-a", "gcs-a"}},
		{"images", "ünïcode/ключ", []string{"s3-a", "r2-a"}, []string{"gcs-a", "s3-a", "r2-a", "b2-a"}},
		{"images", "k\x00nul", []string{"r2-a", "s3-a"}, []string{"r2-a", "s3-a", "gcs-a", "b2-a"}},
		{"images", "../x//y ", []string{"s3-a", "r2-a"}, []string{"r2-a", "gcs-a", "s3-a", "b2-a"}},
	} {
		if got := RankShards(two, tt.bucket, tt.key); !slices.Equal(got, tt.two) {
			t.Errorf("RankShards(two, %q, %q) = %v, want %v", tt.bucket, tt.key, got, tt.two)
		}
		if got := RankShards(weighted, tt.bucket, tt.key); !slices.Equal(got, tt.weighted) {
			t.Errorf("RankShards(weighted, %q, %q) = %v, want %v", tt.bucket, tt.key, got, tt.weighted)
		}
		reversed := slices.Clone(weighted)
		slices.Reverse(reversed)
		if got := RankShards(reversed, tt.bucket, tt.key); !slices.Equal(got, tt.weighted) {
			t.Errorf("the order of the shards changed the ranking of %q: %v", tt.key, got)
		}
	}
}

func TestHashUnitStaysStrictlyInsideTheUnitInterval(t *testing.T) {
	for _, hash := range []uint64{0, 1, 1<<12 - 1, 1 << 12, math.MaxUint64 - 1, math.MaxUint64} {
		if u := hashUnit(hash); !(u > 0 && u < 1) {
			t.Errorf("hashUnit(%#x) = %v, want inside (0,1)", hash, u)
		}
	}
}

// The keys are fixed, so the counts are exact: they equal those of the
// independent implementation.
func TestRendezvousDistributionFollowsTheWeights(t *testing.T) {
	weighted := shards("r2-a", 3, "s3-a", 1, "gcs-a", 2, "b2-a", 1)
	counts := map[string]int{}
	const keys = 100000
	for i := range keys {
		counts[RankShards(weighted, "images", fmt.Sprintf("object-%d", i))[0]]++
	}
	for _, shard := range weighted {
		want := float64(keys) * float64(shard.Weight) / 7
		if math.Abs(float64(counts[shard.Provider])-want) > want*0.02 {
			t.Errorf("%s got %d keys, want about %.0f", shard.Provider, counts[shard.Provider], want)
		}
	}
	want := map[string]int{"r2-a": 42810, "gcs-a": 28642, "s3-a": 14333, "b2-a": 14215}
	for id, count := range want {
		if counts[id] != count {
			t.Errorf("%s got %d keys, want exactly %d", id, counts[id], count)
		}
	}
}

func TestAddingAShardOnlyMovesKeysToTheNewShard(t *testing.T) {
	before := shards("r2-a", 1, "s3-a", 2)
	after := append(slices.Clone(before), domain.PlacementShard{Provider: "new", Weight: 1})
	moved := 0
	const keys = 20000
	for i := range keys {
		key := fmt.Sprintf("object-%d", i)
		old, next := RankShards(before, "images", key)[0], RankShards(after, "images", key)[0]
		if old == next {
			continue
		}
		if next != "new" {
			t.Fatalf("%s moved from %s to %s", key, old, next)
		}
		moved++
	}
	if moved < keys/5 || moved > keys*3/10 {
		t.Fatalf("%d of %d keys moved, want about a quarter", moved, keys)
	}
}

func account(id string, priority int, change ...func(*domain.ProviderAccount)) domain.ProviderAccount {
	out := domain.ProviderAccount{ID: id, Kind: domain.ProviderKindLocal, Priority: priority, Enabled: true, Settings: map[string]string{}}
	for _, apply := range change {
		apply(&out)
	}
	return out
}

func placementOf(strategy string, shardList []domain.PlacementShard) *domain.BucketPlacement {
	return &domain.BucketPlacement{Strategy: strategy, Shards: shardList}
}

// Capacity 0 means uncapped. Without a placement the router sends everything to
// the lowest ID; with rendezvous the keys must spread.
func TestRendezvousShardsUncappedProviders(t *testing.T) {
	store := fakeProviderStore{providers: []domain.ProviderAccount{account("aaa-outsider", 0), account("r2-a", 1), account("s3-a", 1)}}
	placed := NewPlacementRouter(store).For(placementOf(domain.PlacementStrategyRendezvous, shards("r2-a", 1, "s3-a", 1)))
	counts := map[string]int{}
	for i := range 400 {
		key := fmt.Sprintf("object-%d", i)
		chosen, err := placed.Choose(t.Context(), domain.PutObjectInput{Bucket: "images", Key: key, Size: 10}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if want := RankShards(shards("r2-a", 1, "s3-a", 1), "images", key)[0]; chosen.ID != want {
			t.Fatalf("%s placed on %s, want %s", key, chosen.ID, want)
		}
		counts[chosen.ID]++
	}
	if counts["r2-a"] < 150 || counts["s3-a"] < 150 || len(counts) != 2 {
		t.Fatalf("counts = %v", counts)
	}
}

// For key "b" the ranking of two equal shards is r2-a, then s3-a.
func TestRendezvousSkipsShardsThatCannotTakeTheWrite(t *testing.T) {
	later := func(status string) func(*domain.ProviderAccount) {
		return func(p *domain.ProviderAccount) { p.AvailabilityStatus = status }
	}
	setting := func(key, value string) func(*domain.ProviderAccount) {
		return func(p *domain.ProviderAccount) { p.Settings = map[string]string{key: value} }
	}
	for _, tt := range []struct {
		name    string
		change  func(*domain.ProviderAccount)
		exclude map[string]bool
	}{
		{name: "disabled", change: func(p *domain.ProviderAccount) { p.Enabled = false }},
		{name: "paused", change: later("unavailable")},
		{name: "full", change: func(p *domain.ProviderAccount) { p.CapacityBytes, p.UsedBytes = 100, 95 }},
		{name: "object too large", change: setting("max_object_size_bytes", "5")},
		{name: "min free", change: func(p *domain.ProviderAccount) {
			p.CapacityBytes, p.Settings = 100, map[string]string{"min_free_bytes": "95"}
		}},
		{name: "monthly quota", change: setting("monthly_upload_quota_bytes", "5")},
		{name: "staging role", change: setting(domain.ProviderSettingRole, " Staging ")},
		{name: "excluded", change: func(*domain.ProviderAccount) {}, exclude: map[string]bool{"r2-a": true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := fakeProviderStore{providers: []domain.ProviderAccount{account("outsider", 0), account("r2-a", 1, tt.change), account("s3-a", 9)}}
			placed := NewPlacementRouter(store).For(placementOf(domain.PlacementStrategyRendezvous, shards("r2-a", 1, "s3-a", 1)))
			input := domain.PutObjectInput{Bucket: "images", Key: "b", Size: 10}
			chosen, err := placed.Choose(t.Context(), input, tt.exclude)
			if err != nil || chosen.ID != "s3-a" {
				t.Fatalf("Choose() = %s, %v, want s3-a", chosen.ID, err)
			}
			// With the other shard out too, no outsider takes the write.
			exclude := map[string]bool{"s3-a": true}
			for id := range tt.exclude {
				exclude[id] = true
			}
			if chosen, err := placed.Choose(t.Context(), input, exclude); !errors.Is(err, ErrNoProviderAvailable) {
				t.Fatalf("Choose() = %s, %v, want ErrNoProviderAvailable", chosen.ID, err)
			}
		})
	}
}

func TestPriorityStrategyIsTheUsualOrderWithinTheShards(t *testing.T) {
	cost := func(value string) func(*domain.ProviderAccount) {
		return func(p *domain.ProviderAccount) { p.Settings = map[string]string{"cost_per_gb_month": value} }
	}
	store := fakeProviderStore{providers: []domain.ProviderAccount{account("outsider", 0), account("slow", 20), account("pricey", 10, cost("9")), account("cheap", 10, cost("1"))}}
	placed := NewPlacementRouter(store).For(placementOf(domain.PlacementStrategyPriority, shards("slow", 1000, "pricey", 1, "cheap", 1)))
	input := domain.PutObjectInput{Bucket: "images", Key: "b", Size: 10}
	exclude := map[string]bool{}
	for _, want := range []string{"cheap", "pricey", "slow"} {
		chosen, err := placed.Choose(t.Context(), input, exclude)
		if err != nil || chosen.ID != want {
			t.Fatalf("Choose() = %s, %v, want %s", chosen.ID, err, want)
		}
		exclude[want] = true
	}
	if _, err := placed.Choose(t.Context(), input, exclude); !errors.Is(err, ErrNoProviderAvailable) {
		t.Fatalf("error = %v", err)
	}
}

// Rendezvous shards are equally preferred: a full one is only worth waiting for
// when no other shard can take the write.
func TestPlacedShortfallAndPreference(t *testing.T) {
	full := func(p *domain.ProviderAccount) { p.CapacityBytes, p.UsedBytes = 100, 100 }
	input := domain.PutObjectInput{Bucket: "images", Key: "b", Size: 10}
	for _, tt := range []struct {
		name, strategy string
		providers      []domain.ProviderAccount
		chosen         string
		short          []string
	}{
		{name: "rendezvous with a choice", strategy: domain.PlacementStrategyRendezvous, providers: []domain.ProviderAccount{account("r2-a", 1, full), account("s3-a", 9)}, chosen: "s3-a"},
		{name: "rendezvous without a choice", strategy: domain.PlacementStrategyRendezvous, providers: []domain.ProviderAccount{account("outsider", 0, full), account("r2-a", 1, full), account("s3-a", 9, full)}, short: []string{"r2-a", "s3-a"}},
		{name: "priority with a choice", strategy: domain.PlacementStrategyPriority, providers: []domain.ProviderAccount{account("outsider", 0, full), account("r2-a", 1, full), account("s3-a", 9)}, chosen: "s3-a", short: []string{"r2-a"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			placed := NewPlacementRouter(fakeProviderStore{providers: tt.providers}).For(placementOf(tt.strategy, shards("r2-a", 1, "s3-a", 1)))
			chosen, short, err := placed.ChooseWithShortfall(t.Context(), input, nil)
			slices.Sort(short)
			if chosen.ID != tt.chosen || !slices.Equal(short, tt.short) || (err != nil) != (tt.chosen == "") {
				t.Fatalf("= %q, short %v, %v; want %q, short %v", chosen.ID, short, err, tt.chosen, tt.short)
			}
		})
	}
	high, low := account("high", 1), account("low", 2)
	plain := NewPlacementRouter(fakeProviderStore{})
	rendezvous := plain.For(placementOf(domain.PlacementStrategyRendezvous, shards("high", 1, "low", 1)))
	byPriority := plain.For(placementOf(domain.PlacementStrategyPriority, shards("high", 1, "low", 1)))
	if !rendezvous.AsPreferred(low, high) || byPriority.AsPreferred(low, high) || !byPriority.AsPreferred(high, low) || plain.AsPreferred(low, high) || !plain.AsPreferred(high, high) {
		t.Fatal("unexpected preference")
	}
}

type countingStore struct {
	fakeProviderStore
	enabledOnly []bool
}

func (c *countingStore) ListProviders(ctx context.Context, enabledOnly bool) ([]domain.ProviderAccount, error) {
	c.enabledOnly = append(c.enabledOnly, enabledOnly)
	return c.fakeProviderStore.ListProviders(ctx, enabledOnly)
}

// A placed router lists every account once per choice, and hands that snapshot
// to the caller, which decides the replica targets without another query.
func TestPlacedRouterReportsTheAccountsItChoseFrom(t *testing.T) {
	disabled := account("r2-b", 1, func(p *domain.ProviderAccount) { p.Enabled = false })
	store := &countingStore{fakeProviderStore: fakeProviderStore{providers: []domain.ProviderAccount{account("r2-a", 1), disabled}}}
	plain := NewPlacementRouter(store)
	if plain.For(nil) != plain {
		t.Fatal("a bucket without placement must use the router itself")
	}
	placed := plain.For(placementOf(domain.PlacementStrategyRendezvous, shards("r2-a", 1)))
	if _, err := placed.Choose(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "b"}, nil); err != nil {
		t.Fatal(err)
	}
	if got := placed.Accounts(); len(got) != 2 || !slices.Equal(store.enabledOnly, []bool{false}) {
		t.Fatalf("accounts = %+v, queries = %v", got, store.enabledOnly)
	}
	if _, err := plain.Choose(t.Context(), domain.PutObjectInput{}, nil); err != nil || plain.Accounts() != nil || !slices.Equal(store.enabledOnly, []bool{false, true}) {
		t.Fatalf("plain router: accounts = %+v, queries = %v, err = %v", plain.Accounts(), store.enabledOnly, err)
	}
}
