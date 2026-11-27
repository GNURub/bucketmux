package main

// Object versions, object lock, multipart uploads and presigned URLs.

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	versionsPath  = "/admin/api/object-versions"
	retentionPath = "/admin/api/object-retention"
	legalHoldPath = "/admin/api/object-legal-hold"
	multipartPath = "/admin/api/multipart-uploads"
)

// objectFlags are the flags that name an object, or one of its versions.
type objectFlags struct {
	set       *flag.FlagSet
	target    objectTarget
	versionID *string
}

func newObjectFlags(command string, withVersion bool) *objectFlags {
	f := &objectFlags{set: newAdminFlags(command), versionID: new(string)}
	f.set.StringVar(&f.target.bucket, "bucket", "", "")
	f.set.StringVar(&f.target.key, "key", "", "")
	if withVersion {
		f.set.StringVar(f.versionID, "version-id", "", "")
	}
	return f
}

func (f *objectFlags) parse(args []string) error {
	if err := parseAdminFlags(f.set, args); err != nil {
		return err
	}
	return f.target.validate(f.set.Name())
}

func (f *objectFlags) query() url.Values {
	query := url.Values{"bucket": {f.target.bucket}, "key": {f.target.key}}
	if *f.versionID != "" {
		query.Set("version_id", *f.versionID)
	}
	return query
}

// body returns the fields that name the object in a JSON request, plus extra.
func (f *objectFlags) body(extra map[string]any) map[string]any {
	extra["bucket"], extra["key"], extra["version_id"] = f.target.bucket, f.target.key, *f.versionID
	return extra
}

func (c *adminCLI) listVersions(ctx context.Context, args []string) error {
	flags := newAdminFlags("objects versions")
	flags.String("bucket", "", "")
	flags.String("prefix", "", "")
	flags.String("key-marker", "", "")
	flags.String("version-id-marker", "", "")
	flags.Int("limit", 1000, "")
	return c.listFlags(ctx, flags, args, versionsPath, map[string]string{"bucket": "bucket", "prefix": "prefix", "key-marker": "key_marker", "version-id-marker": "version_id_marker", "limit": "limit"}, []string{"bucket"},
		tableSpec{rows: "versions", columns: []string{"KEY=key", "VERSION_ID=version_id", "LATEST=is_latest", "DELETE_MARKER=is_delete_marker", "SIZE=size", "LAST_MODIFIED=last_modified"}, next: [][2]string{{"next_key_marker", "--key-marker"}, {"next_version_id_marker", "--version-id-marker"}}})
}

func (c *adminCLI) deleteVersion(ctx context.Context, args []string) error {
	f := newObjectFlags("objects delete-version", true)
	confirm := f.set.String("confirm", "", "")
	bypass := f.set.Bool("bypass-governance", false, "")
	if err := f.parse(args); err != nil {
		return err
	}
	if *f.versionID == "" {
		return errors.New("objects delete-version requires --version-id")
	}
	if err := requirePhrase("objects delete-version", *confirm); err != nil {
		return err
	}
	return c.sendJSON(ctx, http.MethodDelete, versionsPath, f.body(map[string]any{"confirm": *confirm, "bypass_governance": *bypass}))
}

// showObject prints an attribute of an object named by flags.
func (c *adminCLI) showObject(ctx context.Context, command, path string, args []string) error {
	f := newObjectFlags(command, true)
	if err := f.parse(args); err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodGet, path: path, query: f.query()})
}

func (c *adminCLI) setRetention(ctx context.Context, args []string) error {
	f := newObjectFlags("objects set-retention", true)
	mode := f.set.String("mode", "", "")
	retainUntil := f.set.String("retain-until", "", "")
	bypass := f.set.Bool("bypass-governance", false, "")
	confirm := f.set.String("confirm", "", "")
	yes := f.set.Bool("yes", false, "")
	if err := f.parse(args); err != nil {
		return err
	}
	normalized := strings.ToUpper(*mode)
	if normalized != "GOVERNANCE" && normalized != "COMPLIANCE" {
		return errors.New("--mode must be GOVERNANCE or COMPLIANCE")
	}
	if _, err := time.Parse(time.RFC3339, *retainUntil); err != nil {
		return errors.New("--retain-until must be an RFC3339 time")
	}
	if normalized == "COMPLIANCE" && !*yes {
		return needsYes([]string{"COMPLIANCE retention is irreversible: nobody can delete the object, or shorten its retention, before " + *retainUntil})
	}
	if *bypass {
		if err := requirePhrase("bypassing GOVERNANCE retention", *confirm); err != nil {
			return err
		}
	}
	return c.sendJSON(ctx, http.MethodPut, retentionPath, f.body(map[string]any{"mode": normalized, "retain_until": *retainUntil, "bypass_governance": *bypass, "confirm": *confirm}))
}

func (c *adminCLI) setLegalHold(ctx context.Context, args []string) error {
	f := newObjectFlags("objects set-legal-hold", true)
	status := f.set.String("status", "", "")
	yes := f.set.Bool("yes", false, "")
	if err := f.parse(args); err != nil {
		return err
	}
	if *status != "on" && *status != "off" {
		return errors.New("--status must be on or off")
	}
	if *status == "off" && !*yes {
		return errors.New("releasing a legal hold removes protection: the object can then be deleted; pass --yes to confirm")
	}
	return c.sendJSON(ctx, http.MethodPut, legalHoldPath, f.body(map[string]any{"held": *status == "on"}))
}

func (c *adminCLI) repairObject(ctx context.Context, args []string) error {
	f := newObjectFlags("objects repair", false)
	if err := f.parse(args); err != nil {
		return err
	}
	return c.sendJSON(ctx, http.MethodPost, "/admin/api/repair", map[string]string{"bucket": f.target.bucket, "key": f.target.key})
}

func (c *adminCLI) presignObject(ctx context.Context, args []string) error {
	f := newObjectFlags("objects presign", false)
	f.set.Int("expires", 900, "")
	if err := f.parse(args); err != nil {
		return err
	}
	query := listQuery(f.set, map[string]string{"bucket": "bucket", "key": "key", "expires": "expires"})
	return c.show(ctx, adminRequest{method: http.MethodGet, path: presignPath, query: query})
}

func (c *adminCLI) multipart(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		flags := newAdminFlags("multipart list")
		flags.String("bucket", "", "")
		flags.String("prefix", "", "")
		flags.String("key-marker", "", "")
		flags.String("upload-id-marker", "", "")
		flags.Int("limit", 1000, "")
		return c.listFlags(ctx, flags, rest, multipartPath, map[string]string{"bucket": "bucket", "prefix": "prefix", "key-marker": "key_marker", "upload-id-marker": "upload_id_marker", "limit": "limit"}, []string{"bucket"},
			tableSpec{rows: "uploads", columns: []string{"KEY=key", "UPLOAD_ID=upload_id", "CREATED_AT=created_at"}, next: [][2]string{{"next_key_marker", "--key-marker"}, {"next_upload_id_marker", "--upload-id-marker"}}})
	case "abort":
		f := newObjectFlags("multipart abort", false)
		uploadID := f.set.String("upload-id", "", "")
		confirm := f.set.String("confirm", "", "")
		if err := f.parse(rest); err != nil {
			return err
		}
		if err := requireFlags(f.set, "upload-id"); err != nil {
			return err
		}
		if err := requirePhrase("multipart abort", *confirm); err != nil {
			return err
		}
		return c.sendJSON(ctx, http.MethodDelete, multipartPath, map[string]string{"bucket": f.target.bucket, "key": f.target.key, "upload_id": *uploadID, "confirm": *confirm})
	default:
		return unknownCommand("multipart")
	}
}
