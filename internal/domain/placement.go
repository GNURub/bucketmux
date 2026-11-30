package domain

// A placement decides where the writes of a bucket go: primaries among its
// shards, and a copy of the current version of each object on the targets of its
// primary. Noncurrent versions and trash entries keep only their primary.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	PlacementStrategyRendezvous = "rendezvous"
	PlacementStrategyPriority   = "priority"
	// MaxShardWeight bounds the weight of a shard; an omitted weight is 1.
	MaxShardWeight = 1000
	// ProviderSettingRole set to ProviderRoleStaging keeps a provider out of
	// placements.
	ProviderSettingRole = "role"
	ProviderRoleStaging = "staging"
	// ProviderSettingFailureDomain names what a provider fails together with.
	ProviderSettingFailureDomain = "failure_domain"
)

// BucketPlacement says which providers hold the primary copies of a bucket and
// where their replicas go.
type BucketPlacement struct {
	Strategy string                 `json:"strategy" yaml:"strategy"`
	Shards   []PlacementShard       `json:"shards" yaml:"shards"`
	Replicas []PlacementReplicaRule `json:"replicas,omitempty" yaml:"replicas,omitempty"`
}

// PlacementShard is a provider that takes primary copies.
type PlacementShard struct {
	Provider string `json:"provider" yaml:"provider"`
	Weight   int    `json:"weight" yaml:"weight"`
}

// PlacementReplicaRule copies the objects of the From shards, or of all shards
// when From is omitted, to the To providers. Rules are never chained.
type PlacementReplicaRule struct {
	From []string `json:"from,omitempty" yaml:"from,omitempty"`
	To   []string `json:"to" yaml:"to"`
}

// PlacementReport is the placement of a bucket as the admin API shows it.
type PlacementReport struct {
	Bucket                 string           `json:"bucket"`
	Placement              *BucketPlacement `json:"placement"`
	ReplicationProviderIDs []string         `json:"replication_provider_ids"`
	// RoutingEnforced reports whether writes choose primaries among the shards,
	// which is so for every bucket with a placement.
	RoutingEnforced bool `json:"routing_enforced"`
	// Copies is where the placement puts the objects of each shard.
	Copies   []PlacementShardCopies `json:"copies"`
	Warnings []string               `json:"warnings"`
}

// PlacementShardCopies is the copy set of the objects of one shard.
type PlacementShardCopies struct {
	Shard    string   `json:"shard"`
	Weight   int      `json:"weight"`
	Replicas []string `json:"replicas"`
	// Copies counts the primary and its replicas.
	Copies int `json:"copies"`
}

// UnmarshalJSON refuses unknown fields, at any depth and from any API, because
// a mistyped one would silently place fewer copies. An omitted weight becomes 1;
// an explicit one is kept, so that 0 is refused instead of meaning 1.
func (p *BucketPlacement) UnmarshalJSON(data []byte) error {
	var wire struct {
		Strategy string `json:"strategy"`
		Shards   []struct {
			Provider string `json:"provider"`
			Weight   *int   `json:"weight"`
		} `json:"shards"`
		Replicas []PlacementReplicaRule `json:"replicas"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return fmt.Errorf("decode placement: %w", err)
	}
	*p = BucketPlacement{Strategy: wire.Strategy, Replicas: wire.Replicas}
	for _, shard := range wire.Shards {
		weight := 1
		if shard.Weight != nil {
			weight = *shard.Weight
		}
		p.Shards = append(p.Shards, PlacementShard{Provider: shard.Provider, Weight: weight})
	}
	return nil
}

// Normalized returns a trimmed copy with the default strategy. It is nil for a
// nil placement.
func (p *BucketPlacement) Normalized() *BucketPlacement {
	if p == nil {
		return nil
	}
	trim := func(ids []string) []string {
		var out []string
		for _, id := range ids {
			out = append(out, strings.TrimSpace(id))
		}
		return out
	}
	out := &BucketPlacement{Strategy: strings.ToLower(strings.TrimSpace(p.Strategy))}
	if out.Strategy == "" {
		out.Strategy = PlacementStrategyRendezvous
	}
	for _, shard := range p.Shards {
		out.Shards = append(out.Shards, PlacementShard{Provider: strings.TrimSpace(shard.Provider), Weight: shard.Weight})
	}
	for _, rule := range p.Replicas {
		out.Replicas = append(out.Replicas, PlacementReplicaRule{From: trim(rule.From), To: trim(rule.To)})
	}
	return out
}

// Equal reports whether two placements are written the same way, once
// normalized.
func (p *BucketPlacement) Equal(other *BucketPlacement) bool {
	if p == nil || other == nil {
		return p == other
	}
	a, b := p.Normalized(), other.Normalized()
	return a.Strategy == b.Strategy && slices.Equal(a.Shards, b.Shards) && slices.EqualFunc(a.Replicas, b.Replicas, func(x, y PlacementReplicaRule) bool {
		return slices.Equal(x.From, y.From) && slices.Equal(x.To, y.To)
	})
}

// ShardIDs lists the shard providers in order.
func (p *BucketPlacement) ShardIDs() []string {
	if p == nil {
		return nil
	}
	ids := make([]string, len(p.Shards))
	for i, shard := range p.Shards {
		ids[i] = shard.Provider
	}
	return ids
}

// ReplicaTargets lists where an object with this primary is copied: the union of
// the To lists of every rule that covers the primary, without the primary. A
// provider that is not a shard is covered by no rule.
func (p *BucketPlacement) ReplicaTargets(primary string) []string {
	if p == nil || !slices.Contains(p.ShardIDs(), primary) {
		return nil
	}
	var targets []string
	for _, rule := range p.Replicas {
		if len(rule.From) > 0 && !slices.Contains(rule.From, primary) {
			continue
		}
		for _, id := range rule.To {
			if id != primary && !slices.Contains(targets, id) {
				targets = append(targets, id)
			}
		}
	}
	return targets
}

// CopyTargets lists where content that has this primary must be copied. For a
// shard that is ReplicaTargets. A primary that is no shard, as of objects written
// before the placement or migrated since, is copied to every To provider but
// itself, so that no object silently loses its extra copies.
func (p *BucketPlacement) CopyTargets(primary string) []string {
	if p == nil || slices.Contains(p.ShardIDs(), primary) {
		return p.ReplicaTargets(primary)
	}
	return slices.DeleteFunc(p.ReplicaProviders(), func(id string) bool { return id == primary })
}

// ReplicaProviders is the union of every To list, which a bucket mirrors in its
// replication provider ids. It is never nil.
func (p *BucketPlacement) ReplicaProviders() []string {
	out := []string{}
	if p == nil {
		return out
	}
	for _, rule := range p.Replicas {
		for _, id := range rule.To {
			if !slices.Contains(out, id) {
				out = append(out, id)
			}
		}
	}
	return out
}

// Validate checks a normalized placement without looking at the providers; see
// CheckPlacementProviders.
func (p *BucketPlacement) Validate() error {
	if p.Strategy != PlacementStrategyRendezvous && p.Strategy != PlacementStrategyPriority {
		return fmt.Errorf("placement strategy must be %s or %s, not %q", PlacementStrategyRendezvous, PlacementStrategyPriority, p.Strategy)
	}
	if len(p.Shards) == 0 {
		return errors.New("a placement needs at least one shard")
	}
	shards := p.ShardIDs()
	if err := distinctIDs("shards", shards); err != nil {
		return err
	}
	for _, shard := range p.Shards {
		if shard.Weight < 1 || shard.Weight > MaxShardWeight {
			return fmt.Errorf("the weight of shard %q must be between 1 and %d", shard.Provider, MaxShardWeight)
		}
	}
	for i, rule := range p.Replicas {
		name := fmt.Sprintf("replica rule %d", i+1)
		if len(rule.To) == 0 {
			return fmt.Errorf("%s needs at least one provider in to", name)
		}
		if err := distinctIDs(name+" from", rule.From); err != nil {
			return err
		}
		if err := distinctIDs(name+" to", rule.To); err != nil {
			return err
		}
		for _, id := range rule.From {
			if !slices.Contains(shards, id) {
				return fmt.Errorf("%s: from provider %q is not a shard", name, id)
			}
			if slices.Contains(rule.To, id) {
				return fmt.Errorf("%s: provider %q is in both from and to", name, id)
			}
		}
		if len(rule.From) > 0 {
			continue
		}
		for _, id := range rule.To {
			if slices.Contains(shards, id) {
				return fmt.Errorf("%s applies to all shards, so %q may not be both a shard and a target; list from to copy between shards", name, id)
			}
		}
	}
	return nil
}

func distinctIDs(list string, ids []string) error {
	for i, id := range ids {
		if id == "" {
			return fmt.Errorf("%s: a provider id is empty", list)
		}
		if slices.Contains(ids[:i], id) {
			return fmt.Errorf("%s: provider %q is listed more than once", list, id)
		}
	}
	return nil
}

// ResolvePlacement returns next as saving it over current stores it. current is
// the zero Bucket for a new one.
//
// A nil placement keeps the stored one: removing it is a separate, explicit
// operation. With a placement, the replication provider ids are derived from it.
// A save may leave them out (nil), repeat the stored ones or give the derived
// ones; anything else is an edit of the legacy setting that the placement would
// contradict, and is refused. While the placement stays the same, the stored ids
// are left as they are, even if an older release made them differ.
func ResolvePlacement(current, next Bucket) (Bucket, error) {
	if next.Placement == nil {
		next.Placement = current.Placement
	}
	if next.Placement == nil {
		return next, nil
	}
	next.Placement = next.Placement.Normalized()
	changed := !next.Placement.Equal(current.Placement)
	mirror := next.Placement.ReplicaProviders()
	if ids := next.ReplicationProviderIDs; ids != nil && !sameProviderSet(ids, mirror) {
		echoed := sameProviderSet(ids, current.ReplicationProviderIDs) && (current.Placement != nil || len(ids) == 0)
		if !echoed {
			return Bucket{}, fmt.Errorf("bucket %q has a placement, which determines its replication targets (%s): change them through the placement, or leave replication_provider_ids out", next.Name, describeProviders(mirror))
		}
	}
	targets := mirror
	if !changed {
		targets = current.ReplicationProviderIDs
	}
	next.ReplicationProviderIDs = targets
	next.ReplicationEnabled = len(targets) > 0
	return next, nil
}

func sameProviderSet(a, b []string) bool {
	covers := func(outer, inner []string) bool {
		return !slices.ContainsFunc(inner, func(id string) bool { return !slices.Contains(outer, id) })
	}
	return covers(a, b) && covers(b, a)
}

func describeProviders(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	return strings.Join(ids, ", ")
}

// PlacementLosses describes the shards and per-shard replica targets that next
// removes. A bucket without a placement copies every object to all of its
// replication targets, which is what a first placement is compared with.
func PlacementLosses(current, next Bucket) []string {
	if next.Placement == nil {
		if current.Placement == nil {
			return nil
		}
		return []string{fmt.Sprintf("the placement is removed: its shards (%s) and per-shard replica rules are discarded", strings.Join(current.Placement.ShardIDs(), ", "))}
	}
	var losses []string
	shards := next.Placement.ShardIDs()
	for _, id := range current.Placement.ShardIDs() {
		if !slices.Contains(shards, id) {
			losses = append(losses, fmt.Sprintf("shard %q is removed from the placement", id))
		}
	}
	for _, shard := range shards {
		var before []string
		if current.Placement != nil {
			before = current.Placement.ReplicaTargets(shard)
		} else {
			before = current.ReplicationProviderIDs
		}
		after := next.Placement.ReplicaTargets(shard)
		var lost []string
		for _, id := range before {
			if id != shard && !slices.Contains(after, id) {
				lost = append(lost, id)
			}
		}
		if len(lost) > 0 {
			losses = append(losses, fmt.Sprintf("objects whose primary is %q are no longer copied to %s", shard, strings.Join(lost, ", ")))
		}
	}
	return losses
}
