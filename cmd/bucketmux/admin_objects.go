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
)

const objectsPath = "/admin/api/objects"

func (c *adminCLI) objects(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.listObjects(ctx, rest)
	case "delete":
		return c.deleteObject(ctx, rest)
	case "upload":
		return c.uploadObject(ctx, rest)
	case "download":
		return c.downloadObject(ctx, rest)
	case "presign":
		return c.presignObject(ctx, rest)
	case "versions":
		return c.listVersions(ctx, rest)
	case "delete-version":
		return c.deleteVersion(ctx, rest)
	case "retention":
		return c.showObject(ctx, "objects retention", retentionPath, rest)
	case "set-retention":
		return c.setRetention(ctx, rest)
	case "legal-hold":
		return c.showObject(ctx, "objects legal-hold", legalHoldPath, rest)
	case "set-legal-hold":
		return c.setLegalHold(ctx, rest)
	case "tags":
		return c.showObject(ctx, "objects tags", objectTagsPath, rest)
	case "set-tags":
		return c.changeTags(ctx, "objects set-tags", rest, true)
	case "delete-tags":
		return c.changeTags(ctx, "objects delete-tags", rest, false)
	case "repair":
		return c.repairObject(ctx, rest)
	default:
		return errors.New("unknown objects command (run 'bucketmux admin help')")
	}
}

type objectListing struct {
	Prefixes []string `json:"prefixes"`
	Objects  []struct {
		Key               string `json:"key"`
		ProviderAccountID string `json:"providerAccountId"`
		Size              int64  `json:"size"`
		UpdatedAt         string `json:"updatedAt"`
	} `json:"objects"`
	NextStartAfter string `json:"nextStartAfter"`
}

func (c *adminCLI) listObjects(ctx context.Context, args []string) error {
	flags := newAdminFlags("objects list")
	bucket := flags.String("bucket", "", "")
	prefix := flags.String("prefix", "", "")
	startAfter := flags.String("start-after", "", "")
	limit := flags.Int("limit", 500, "")
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if *bucket == "" {
		return errors.New("objects list requires --bucket")
	}
	// Checked before any request, and naming the flag.
	if *limit < 1 || *limit > 1000 {
		return errors.New("--limit must be between 1 and 1000")
	}
	// The server answers 404 for an unknown bucket; checking first names it.
	if err := c.requireBucket(ctx, *bucket); err != nil {
		return err
	}
	query := url.Values{"bucket": {*bucket}, "limit": {strconv.Itoa(*limit)}}
	if *prefix != "" {
		query.Set("prefix", *prefix)
	}
	if *startAfter != "" {
		query.Set("start_after", *startAfter)
	}
	next := ""
	err := list(ctx, c, adminRequest{method: http.MethodGet, path: objectsPath, query: query}, *table,
		[]string{"KEY", "SIZE", "PROVIDER", "UPDATED_AT"},
		func(listing objectListing) [][]string {
			next = listing.NextStartAfter
			var rows [][]string
			for _, p := range listing.Prefixes {
				rows = append(rows, []string{p, "-", "-", "-"})
			}
			for _, o := range listing.Objects {
				rows = append(rows, []string{o.Key, strconv.FormatInt(o.Size, 10), o.ProviderAccountID, o.UpdatedAt})
			}
			return rows
		})
	if err == nil && next != "" {
		_, err = fmt.Fprintf(c.stdout, "next --start-after: %s\n", next)
	}
	return err
}

// objectTarget holds the flags that identify a single object.
type objectTarget struct{ bucket, key string }

func (t objectTarget) validate(command string) error {
	if t.bucket == "" || strings.TrimLeft(t.key, "/") == "" {
		return fmt.Errorf("%s requires --bucket and --key", command)
	}
	return nil
}

func (c *adminCLI) deleteObject(ctx context.Context, args []string) error {
	flags := newAdminFlags("objects delete")
	var target objectTarget
	flags.StringVar(&target.bucket, "bucket", "", "")
	flags.StringVar(&target.key, "key", "", "")
	confirm := flags.String("confirm", "", "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if err := target.validate("objects delete"); err != nil {
		return err
	}
	if *confirm == "" {
		return errors.New("objects delete is destructive; pass --confirm with the exact confirmation phrase required by the server")
	}
	// The server owns the phrase: it is forwarded verbatim and validated there.
	body, err := json.Marshal(map[string]string{"bucket": target.bucket, "key": target.key, "confirm": *confirm})
	if err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodDelete, path: objectsPath, body: body})
}
