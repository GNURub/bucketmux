package main

// Trash, jobs, reports and the other operational commands.

import (
	"context"
	"errors"
	"net/http"
	"net/url"
)

const (
	trashPath      = "/admin/api/trash"
	migrationsPath = "/admin/api/migrations"
	inventoryPath  = "/admin/api/inventory-jobs"
	repairJobsPath = "/admin/api/repair-jobs"
)

func unknownCommand(resource string) error {
	return errors.New("unknown " + resource + " command (run 'bucketmux admin help')")
}

func (c *adminCLI) trash(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		flags := newAdminFlags("trash list")
		flags.String("bucket", "", "")
		flags.String("prefix", "", "")
		flags.Int("limit", 200, "")
		return c.listFlags(ctx, flags, rest, trashPath, map[string]string{"bucket": "bucket", "prefix": "prefix", "limit": "limit"}, nil,
			tableSpec{columns: []string{"ID=id", "BUCKET=object.Bucket", "KEY=object.Key", "SIZE=object.Size", "DELETED_AT=deleted_at", "PURGE_AFTER=purge_after"}})
	case "restore":
		id, rest, err := takeID(rest, "trash id")
		if err != nil {
			return err
		}
		if err := endOfCommand(rest); err != nil {
			return err
		}
		return c.show(ctx, adminRequest{method: http.MethodPost, path: trashPath + "/" + url.PathEscape(id) + "/restore"})
	case "purge":
		id, rest, err := takeID(rest, "trash id")
		if err != nil {
			return err
		}
		flags := newAdminFlags("trash purge")
		confirm := flags.String("confirm", "", "")
		if err := parseAdminFlags(flags, rest); err != nil {
			return err
		}
		if err := requirePhrase("trash purge", *confirm); err != nil {
			return err
		}
		if _, err := c.call(ctx, adminRequest{method: http.MethodDelete, path: trashPath + "/" + url.PathEscape(id), query: url.Values{"confirm": {*confirm}}}); err != nil {
			return err
		}
		return c.printJSON(map[string]any{"ok": true, "purged": id})
	default:
		return unknownCommand("trash")
	}
}

func (c *adminCLI) migrations(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		flags := newAdminFlags("migrations list")
		flags.Int("limit", 25, "")
		return c.listFlags(ctx, flags, rest, migrationsPath, map[string]string{"limit": "limit"}, nil,
			tableSpec{columns: []string{"ID=id", "BUCKET=bucket", "PREFIX=prefix", "SOURCE=source_provider_id", "TARGET=target_provider_id", "MODE=mode", "STATUS=status", "SUCCEEDED=succeeded_objects", "FAILED=failed_objects"}})
	case "create":
		flags := newAdminFlags("migrations create")
		bucket := flags.String("bucket", "", "")
		prefix := flags.String("prefix", "", "")
		source := flags.String("source", "", "")
		target := flags.String("target", "", "")
		mode := flags.String("mode", "copy", "")
		confirm := flags.String("confirm", "", "")
		if err := parseAdminFlags(flags, rest); err != nil {
			return err
		}
		if err := requireFlags(flags, "bucket", "source", "target"); err != nil {
			return err
		}
		// A move removes the content from the source provider.
		if *mode == "move" {
			if err := requirePhrase("a move migration", *confirm); err != nil {
				return err
			}
		}
		return c.sendJSON(ctx, http.MethodPost, migrationsPath, map[string]string{"bucket": *bucket, "prefix": *prefix, "source_provider_id": *source, "target_provider_id": *target, "mode": *mode, "confirm": *confirm})
	default:
		return unknownCommand("migrations")
	}
}

func (c *adminCLI) inventory(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.simpleList(ctx, "inventory list", rest, inventoryPath, "ID=id", "PROVIDER=provider_account_id", "BUCKET=bucket", "MODE=mode", "STATUS=status", "DISCOVERED=discovered_objects", "IMPORTED=imported_objects", "MISSING=missing_objects", "ERROR=last_error")
	case "create":
		flags := newAdminFlags("inventory create")
		provider := flags.String("provider", "", "")
		bucket := flags.String("bucket", "", "")
		remote := flags.String("remote-bucket", "", "")
		prefix := flags.String("prefix", "", "")
		mode := flags.String("mode", "import", "")
		if err := parseAdminFlags(flags, rest); err != nil {
			return err
		}
		if err := requireFlags(flags, "provider", "bucket"); err != nil {
			return err
		}
		return c.sendJSON(ctx, http.MethodPost, inventoryPath, map[string]string{"provider_account_id": *provider, "bucket": *bucket, "remote_bucket": *remote, "prefix": *prefix, "mode": *mode})
	default:
		return unknownCommand("inventory")
	}
}

func (c *adminCLI) repairs(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.simpleList(ctx, "repairs list", rest, repairJobsPath, "ID=id", "BUCKET=bucket", "PREFIX=prefix", "STATUS=status", "CHECKED=checked_objects", "REPAIRED=repaired_objects", "FAILED=failed_objects", "ERROR=last_error")
	case "create":
		flags := newAdminFlags("repairs create")
		bucket := flags.String("bucket", "", "")
		prefix := flags.String("prefix", "", "")
		if err := parseAdminFlags(flags, rest); err != nil {
			return err
		}
		if err := requireFlags(flags, "bucket"); err != nil {
			return err
		}
		return c.sendJSON(ctx, http.MethodPost, repairJobsPath, map[string]string{"bucket": *bucket, "prefix": *prefix})
	default:
		return unknownCommand("repairs")
	}
}

func (c *adminCLI) lifecycle(ctx context.Context, args []string) error {
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 || args[0] != "run" {
		return unknownCommand("lifecycle")
	}
	flags := newAdminFlags("lifecycle run")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, args[1:]); err != nil {
		return err
	}
	if !*yes {
		return errors.New("lifecycle run is destructive: it expires objects and purges due trash now; pass --yes to confirm")
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/lifecycle/run"})
}

func (c *adminCLI) placement(ctx context.Context, args []string) error {
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 || args[0] != "plan" {
		return unknownCommand("placement")
	}
	flags := newAdminFlags("placement plan")
	bucket := flags.String("bucket", "", "")
	size := flags.Int64("size", -1, "")
	if err := parseAdminFlags(flags, args[1:]); err != nil {
		return err
	}
	if *size < 0 {
		return errors.New("placement plan requires --size, in bytes")
	}
	query := listQuery(flags, map[string]string{"size": "size"})
	if *bucket != "" {
		query.Set("bucket", *bucket)
	}
	return c.show(ctx, adminRequest{method: http.MethodGet, path: "/admin/api/placement-plan", query: query})
}

func (c *adminCLI) usage(ctx context.Context, args []string) error {
	// The usage route serializes Go field names.
	return c.simpleList(ctx, "usage", args, "/admin/api/usage", "PROVIDER=ProviderAccountID", "BUCKET=Bucket", "OBJECTS=ObjectCount", "BYTES=Bytes")
}

func (c *adminCLI) alerts(ctx context.Context, args []string) error {
	flags := newAdminFlags("alerts")
	flags.String("status", "", "")
	return c.listFlags(ctx, flags, args, "/admin/api/alerts", map[string]string{"status": "status"}, nil,
		tableSpec{columns: []string{"ID=id", "SEVERITY=severity", "TYPE=type", "STATUS=status", "PROVIDER=provider_account_id", "BUCKET=bucket", "MESSAGE=message"}})
}

func (c *adminCLI) audit(ctx context.Context, args []string) error {
	flags := newAdminFlags("audit")
	flags.Int("limit", 50, "")
	return c.listFlags(ctx, flags, args, "/admin/api/audit-events", map[string]string{"limit": "limit"}, nil,
		tableSpec{columns: []string{"TIME=created_at", "ACTOR=actor", "ACTION=action", "BUCKET=bucket", "KEY=key", "TARGET=target_id", "DETAIL=detail"}})
}
