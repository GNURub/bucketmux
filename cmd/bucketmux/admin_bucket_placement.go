package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (c *adminCLI) bucketPlacement(ctx context.Context, args []string) error {
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 || !slices.Contains([]string{"show", "set", "remove"}, args[0]) {
		return unknownCommand("buckets placement")
	}
	action := args[0]
	name, rest, err := takeID(args[1:], "bucket name")
	if err != nil {
		return err
	}
	path := bucketsPath + "/" + url.PathEscape(name) + "/placement"
	flags := newAdminFlags("buckets placement " + action)
	var (
		yes                           *bool
		shards, replicateTo, strategy *string
		replicaRules                  stringList
	)
	switch action {
	case "set":
		shards = flags.String("shards", "", "")
		replicateTo = flags.String("replicate-to", "", "")
		flags.Var(&replicaRules, "replica-rule", "")
		strategy = flags.String("strategy", "", "")
		yes = flags.Bool("yes", false, "")
	case "remove":
		yes = flags.Bool("yes", false, "")
	}
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	if action == "show" {
		return c.show(ctx, adminRequest{method: http.MethodGet, path: path})
	}
	var next *domain.BucketPlacement
	if action == "set" {
		if next, err = placementFromFlags(flags, *shards, *replicateTo, replicaRules.list(), *strategy); err != nil {
			return err
		}
	}
	var report domain.PlacementReport
	if err := c.get(ctx, path, &report); err != nil {
		return err
	}
	if next == nil && report.Placement == nil {
		return fmt.Errorf("bucket %q has no placement", name)
	}
	if !*yes {
		before := domain.Bucket{Placement: report.Placement, ReplicationProviderIDs: report.ReplicationProviderIDs}
		// Removing a placement keeps the replication targets.
		after := domain.Bucket{Placement: next, ReplicationProviderIDs: report.ReplicationProviderIDs}
		if next != nil {
			after.ReplicationProviderIDs = next.ReplicaProviders()
		}
		if err := needsYes(domain.ProtectionLosses(before, after)); err != nil {
			return err
		}
	}
	targets := report.ReplicationProviderIDs
	if targets == nil {
		targets = []string{}
	}
	// The server refuses the change if the placement or the targets differ from
	// the ones it was confirmed against.
	return c.sendJSON(ctx, http.MethodPut, path, map[string]any{"placement": next, "expected": report.Placement, "expected_replication_provider_ids": targets})
}

// placementFromFlags builds the placement that "set" describes.
func placementFromFlags(flags *flag.FlagSet, shards, replicateTo string, rules []string, strategy string) (*domain.BucketPlacement, error) {
	if err := requireFlags(flags, "shards"); err != nil {
		return nil, err
	}
	given := visitedFlags(flags)
	if given["replicate-to"] && given["replica-rule"] {
		return nil, errors.New("use --replicate-to or --replica-rule, not both")
	}
	placement := &domain.BucketPlacement{Strategy: strategy}
	for _, entry := range splitList(shards) {
		shard := domain.PlacementShard{Provider: entry, Weight: 1}
		if id, weight, weighted := strings.Cut(entry, "="); weighted {
			parsed, err := strconv.Atoi(strings.TrimSpace(weight))
			if err != nil {
				return nil, fmt.Errorf("the weight of shard %q must be a number", id)
			}
			shard = domain.PlacementShard{Provider: id, Weight: parsed}
		}
		placement.Shards = append(placement.Shards, shard)
	}
	if to := splitList(replicateTo); len(to) > 0 {
		placement.Replicas = []domain.PlacementReplicaRule{{To: to}}
	}
	for _, rule := range rules {
		from, to, found := strings.Cut(rule, ":")
		parsed := domain.PlacementReplicaRule{From: splitList(from), To: splitList(to)}
		if !found || len(parsed.From) == 0 || len(parsed.To) == 0 || strings.Contains(to, ":") {
			return nil, errors.New("--replica-rule must be FROM:TO, each a comma-separated list of provider ids")
		}
		placement.Replicas = append(placement.Replicas, parsed)
	}
	placement = placement.Normalized()
	return placement, placement.Validate()
}

// refuseTargetsAgainstPlacement stops "buckets edit --replicate-to" on a bucket
// whose placement determines its targets, which --yes cannot override.
func refuseTargetsAgainstPlacement(before domain.Bucket, record map[string]any) error {
	after, err := typedBucket(record)
	if err != nil {
		return err
	}
	if _, err := domain.ResolvePlacement(before, after); err != nil {
		return fmt.Errorf("%w (use 'buckets placement set')", err)
	}
	return nil
}
