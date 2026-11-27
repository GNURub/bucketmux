package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (c *adminCLI) bucketLifecycle(ctx context.Context, args []string) error {
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 {
		return unknownCommand("buckets lifecycle")
	}
	action := args[0]
	if !slices.Contains([]string{"get", "add", "set", "remove", "clear"}, action) {
		return unknownCommand("buckets lifecycle")
	}
	name, rest, err := takeID(args[1:], "bucket name")
	if err != nil {
		return err
	}
	path := bucketsPath + "/" + url.PathEscape(name) + "/lifecycle"
	flags := newAdminFlags("buckets lifecycle " + action)
	var (
		table, yes, disabled *bool
		id, prefix, file     *string
		expire, purge        *int
	)
	switch action {
	case "get":
		table = flags.Bool("table", false, "")
	case "add":
		id = flags.String("id", "", "")
		prefix = flags.String("prefix", "", "")
		expire = flags.Int("expire-after-days", 0, "")
		purge = flags.Int("purge-trash-after-days", 0, "")
		disabled = flags.Bool("disabled", false, "")
		yes = flags.Bool("yes", false, "")
	case "set":
		file = flags.String("file", "", "")
		yes = flags.Bool("yes", false, "")
	case "remove":
		id = flags.String("id", "", "")
		yes = flags.Bool("yes", false, "")
	case "clear":
		yes = flags.Bool("yes", false, "")
	}
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	if id != nil {
		if err := requireFlags(flags, "id"); err != nil {
			return err
		}
	}
	if action == "get" {
		body, err := c.call(ctx, adminRequest{method: http.MethodGet, path: path})
		if err != nil || !*table {
			if err == nil {
				err = c.printBody(body)
			}
			return err
		}
		return c.printRows(body, tableSpec{rows: "rules", columns: []string{"ID=id", "PREFIX=prefix", "EXPIRE_AFTER_DAYS=expire_after_days", "PURGE_TRASH_AFTER_DAYS=purge_trash_after_days", "ENABLED=enabled"}})
	}

	// The file is sent as written, so the server rejects unknown fields; its
	// typed form only serves to tell what would be lost.
	var declared any
	var next []domain.LifecycleRule
	if action == "set" {
		if err := requireFlags(flags, "file"); err != nil {
			return err
		}
		if declared, next, err = readList[domain.LifecycleRule](*file, "rules"); err != nil {
			return err
		}
	}
	var response struct {
		Rules []domain.LifecycleRule `json:"rules"`
	}
	if err := c.get(ctx, path, &response); err != nil {
		return err
	}
	current := response.Rules
	hasID := func(rule domain.LifecycleRule) bool { return id != nil && rule.ID == *id }
	switch action {
	case "add":
		if slices.ContainsFunc(current, hasID) {
			return fmt.Errorf("lifecycle rule %q already exists; remove it first or use 'buckets lifecycle set'", *id)
		}
		next = append(slices.Clone(current), domain.LifecycleRule{ID: *id, Prefix: *prefix, ExpireAfterDays: *expire, PurgeTrashAfterDays: *purge, Enabled: !*disabled})
		declared = next
	case "remove":
		if !slices.ContainsFunc(current, hasID) {
			return fmt.Errorf("lifecycle rule %q not found", *id)
		}
		next = slices.DeleteFunc(slices.Clone(current), hasID)
		declared = next
	case "clear":
		next = []domain.LifecycleRule{}
		declared = next
	}
	if !*yes {
		risks := domain.ProtectionLosses(domain.Bucket{LifecycleRules: current}, domain.Bucket{LifecycleRules: next})
		if err := needsYes(append(risks, domain.LifecycleExpiryRisks(current, next)...)); err != nil {
			return err
		}
	}
	if current == nil {
		current = []domain.LifecycleRule{}
	}
	// The server refuses the change if the rules differ from the ones it was
	// derived from and confirmed against.
	return c.sendJSON(ctx, http.MethodPut, path, map[string]any{"rules": declared, "expected_rules": current})
}
