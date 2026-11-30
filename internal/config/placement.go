package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/gnurub/bucketmux/internal/domain"
)

// PlacementConfig is the placement of a configured bucket.
type PlacementConfig domain.BucketPlacement

// UnmarshalYAML decodes a placement as the APIs do, so that unknown keys are
// refused and an omitted weight is 1.
func (p *PlacementConfig) UnmarshalYAML(node *yaml.Node) error {
	var document map[string]any
	if err := node.Decode(&document); err != nil {
		return fmt.Errorf("placement must be a mapping: %w", err)
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("placement: %w", err)
	}
	return json.Unmarshal(encoded, (*domain.BucketPlacement)(p))
}

// Domain returns the normalized placement, nil when none is configured.
func (p *PlacementConfig) Domain() *domain.BucketPlacement {
	return (*domain.BucketPlacement)(p).Normalized()
}

// CheckBucketPlacement checks what the file alone can tell about the placement
// of bucket. Providers added through the admin API are not listed in it, so
// startup checks the placement again against every stored provider.
func (c Config) CheckBucketPlacement(bucket BucketConfig) error {
	placement := bucket.Placement.Domain()
	if placement == nil {
		return nil
	}
	if len(bucket.ReplicationProviderIDs) > 0 {
		return errors.New("set either replication_provider_ids or placement, not both: the placement determines the replication targets")
	}
	if err := placement.Validate(); err != nil {
		return err
	}
	accounts := make([]domain.ProviderAccount, len(c.Providers))
	for i, p := range c.Providers {
		accounts[i] = domain.ProviderAccount{ID: p.ID, Kind: domain.ProviderKind(p.Kind), Endpoint: p.Endpoint, Region: p.Region, Bucket: p.Bucket, AccessKey: p.AccessKey, SecretKey: p.SecretKey, Settings: p.Settings}
	}
	if problems := domain.CheckPlacementProviders(placement, accounts, c.Server.DataDir, false); len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}
