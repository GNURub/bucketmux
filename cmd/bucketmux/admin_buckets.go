package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

const bucketsPath = "/admin/api/buckets"

func (c *adminCLI) buckets(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.listBuckets(ctx, rest)
	case "create":
		return c.saveBucket(ctx, rest, false)
	case "edit":
		return c.saveBucket(ctx, rest, true)
	case "delete":
		return c.deleteBucket(ctx, rest)
	case "lifecycle":
		return c.bucketLifecycle(ctx, rest)
	case "placement":
		return c.bucketPlacement(ctx, rest)
	case "notifications":
		return c.bucketNotifications(ctx, rest)
	default:
		return errors.New("unknown buckets command (run 'bucketmux admin help')")
	}
}

func (c *adminCLI) deleteBucket(ctx context.Context, args []string) error {
	name, rest, err := takeID(args, "bucket name")
	if err != nil {
		return err
	}
	flags := newAdminFlags("buckets delete")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	if !*yes {
		return errors.New("buckets delete is destructive; pass --yes to confirm")
	}
	if _, err := c.call(ctx, adminRequest{method: http.MethodDelete, path: bucketsPath + "/" + url.PathEscape(name)}); err != nil {
		return err
	}
	return c.printJSON(map[string]any{"ok": true, "deleted": name})
}

func (c *adminCLI) listBuckets(ctx context.Context, args []string) error {
	flags := newAdminFlags("buckets list")
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	return list(ctx, c, adminRequest{method: http.MethodGet, path: bucketsPath}, *table,
		[]string{"NAME", "VERSIONING", "TRASH", "OBJECT_LOCK", "REPLICAS"},
		func(buckets []domain.Bucket) [][]string {
			rows := make([][]string, 0, len(buckets))
			for _, b := range buckets {
				rows = append(rows, []string{b.Name, strconv.FormatBool(b.VersioningEnabled), strconv.FormatBool(b.TrashEnabled), strconv.FormatBool(b.ObjectLockEnabled), strings.Join(b.ReplicationProviderIDs, ",")})
			}
			return rows
		})
}

func (c *adminCLI) requireBucket(ctx context.Context, name string) error {
	var buckets []domain.Bucket
	if err := c.get(ctx, bucketsPath, &buckets); err != nil {
		return err
	}
	for _, bucket := range buckets {
		if bucket.Name == name {
			return nil
		}
	}
	return fmt.Errorf("bucket %q not found", name)
}

func (c *adminCLI) saveBucket(ctx context.Context, args []string, edit bool) error {
	name, rest, err := takeID(args, "bucket name")
	if err != nil {
		return err
	}
	flags := newAdminFlags("buckets create/edit")
	versioning := flags.Bool("versioning", false, "")
	trash := flags.Bool("trash", false, "")
	trashDays := flags.Int("trash-retention-days", 30, "")
	objectLock := flags.Bool("object-lock", false, "")
	retentionMode := flags.String("retention-mode", "", "")
	retentionDays := flags.Int("retention-days", 0, "")
	replicateTo := flags.String("replicate-to", "", "")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	changed := visitedFlags(flags)
	delete(changed, "yes")
	if edit && len(changed) == 0 {
		return errors.New("buckets edit: nothing to change")
	}
	mode := strings.ToUpper(*retentionMode)
	if mode != "" && mode != "GOVERNANCE" && mode != "COMPLIANCE" {
		return errors.New("--retention-mode must be GOVERNANCE or COMPLIANCE")
	}

	// The API route is a full-record upsert. Raw maps keep fields this CLI has
	// no flag for (for example lifecycle_rules) intact on edit.
	var existing []map[string]any
	if err := c.get(ctx, bucketsPath, &existing); err != nil {
		return err
	}
	var current map[string]any
	for _, bucket := range existing {
		if bucket["name"] == name {
			current = bucket
		}
	}
	switch {
	case edit && current == nil:
		return fmt.Errorf("bucket %q not found", name)
	case !edit && current != nil:
		return fmt.Errorf("bucket %q already exists; use 'buckets edit'", name)
	case current == nil:
		current = map[string]any{"name": name, "trash_retention_days": *trashDays}
	}

	values := map[string]struct {
		field string
		value any
	}{
		"versioning":           {"versioning_enabled", *versioning},
		"trash":                {"trash_enabled", *trash},
		"trash-retention-days": {"trash_retention_days", *trashDays},
		"object-lock":          {"object_lock_enabled", *objectLock},
		"retention-mode":       {"default_retention_mode", mode},
		"retention-days":       {"default_retention_days", *retentionDays},
		// The server trims and deduplicates ids; "" clears replication.
		"replicate-to": {"replication_provider_ids", splitList(*replicateTo)},
	}
	before, err := typedBucket(current)
	if err != nil {
		return err
	}
	for flagName := range changed {
		current[values[flagName].field] = values[flagName].value
	}
	// The server refuses object lock without versioning, so enabling the lock
	// also enables versioning, as the admin UI form does.
	if current["object_lock_enabled"] == true {
		if changed["versioning"] && !*versioning {
			return errors.New("object lock requires versioning")
		}
		current["versioning_enabled"] = true
	}
	if changed["replicate-to"] && before.Placement != nil {
		if err := refuseTargetsAgainstPlacement(before, current); err != nil {
			return err
		}
	}
	if !*yes {
		after, err := typedBucket(current)
		if err != nil {
			return err
		}
		if !edit {
			before = domain.Bucket{}
		}
		if err := needsYes(domain.BucketReplacementRisks(before, after)); err != nil {
			return err
		}
	}
	body, err := json.Marshal(current)
	if err != nil {
		return err
	}
	// An edit replaces the whole record, so it only applies to the record that
	// was read.
	query := url.Values{}
	if updated, ok := current["updated_at"].(string); ok && edit && !before.UpdatedAt.IsZero() {
		query.Set("if_updated_at", updated)
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: bucketsPath, query: query, body: body})
}

func splitList(raw string) []string {
	out := []string{}
	for part := range strings.SplitSeq(raw, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
