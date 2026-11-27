package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

const providerSecretEnv = "BUCKETMUX_PROVIDER_SECRET_KEY"

// providerPayload mirrors the admin API providerRequest body.
type providerPayload struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Kind          string            `json:"kind"`
	Endpoint      string            `json:"endpoint"`
	Region        string            `json:"region"`
	Bucket        string            `json:"bucket"`
	AccessKey     string            `json:"access_key"`
	SecretKey     string            `json:"secret_key"` // empty keeps the stored secret
	CapacityBytes int64             `json:"capacity_bytes"`
	UsedBytes     int64             `json:"used_bytes"`
	Priority      int               `json:"priority"`
	Enabled       bool              `json:"enabled"`
	Settings      map[string]string `json:"settings"`
}

func (c *adminCLI) providers(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.listProviders(ctx, rest)
	case "add":
		return c.addProvider(ctx, rest)
	case "edit":
		return c.editProvider(ctx, rest)
	case "delete":
		return c.deleteProvider(ctx, rest)
	case "abandon-cleanups":
		return c.abandonProviderCleanups(ctx, rest)
	case "test":
		return c.providerAction(ctx, rest, "/test")
	case "discover":
		return c.discoverBuckets(ctx, rest)
	case "reconcile":
		return c.providerAction(ctx, rest, "/quota/reconcile")
	default:
		return errors.New("unknown providers command (run 'bucketmux admin help')")
	}
}

func (c *adminCLI) listProviders(ctx context.Context, args []string) error {
	flags := newAdminFlags("providers list")
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	// The list endpoint serializes domain.ProviderAccount with Go field names.
	return list(ctx, c, adminRequest{method: http.MethodGet, path: "/admin/api/providers"}, *table,
		[]string{"ID", "NAME", "KIND", "BUCKET", "ENABLED", "PRIORITY", "USED_BYTES", "CAPACITY_BYTES"},
		func(accounts []domain.ProviderAccount) [][]string {
			rows := make([][]string, 0, len(accounts))
			for _, a := range accounts {
				rows = append(rows, []string{a.ID, a.Name, string(a.Kind), a.Bucket, strconv.FormatBool(a.Enabled), strconv.Itoa(a.Priority), strconv.FormatInt(a.UsedBytes, 10), strconv.FormatInt(a.CapacityBytes, 10)})
			}
			return rows
		})
}

type providerFlags struct {
	set                    *flag.FlagSet
	values                 providerPayload
	settings               keyValues
	secretStdin, secretEnv bool
}

func newProviderFlags(name string) *providerFlags {
	f := &providerFlags{set: newAdminFlags(name), settings: keyValues{}}
	f.set.StringVar(&f.values.Name, "name", "", "")
	f.set.StringVar(&f.values.Kind, "kind", "", "")
	f.set.StringVar(&f.values.Endpoint, "endpoint", "", "")
	f.set.StringVar(&f.values.Region, "region", "", "")
	f.set.StringVar(&f.values.Bucket, "bucket", "", "")
	f.set.StringVar(&f.values.AccessKey, "access-key", "", "")
	f.set.Int64Var(&f.values.CapacityBytes, "capacity-bytes", 0, "")
	f.set.IntVar(&f.values.Priority, "priority", 100, "")
	f.set.BoolVar(&f.values.Enabled, "enabled", false, "")
	f.set.Var(f.settings, "setting", "")
	f.set.BoolVar(&f.secretStdin, "secret-stdin", false, "")
	f.set.BoolVar(&f.secretEnv, "secret-env", false, "")
	return f
}

// readProviderSecret reads the secret key only when explicitly requested, so an
// exported variable never rotates a stored secret by accident.
func (c *adminCLI) readProviderSecret(fromStdin, fromEnv bool) (string, error) {
	var secret string
	switch {
	case fromStdin && fromEnv:
		return "", errors.New("use only one of --secret-stdin and --secret-env")
	case fromStdin:
		raw, err := io.ReadAll(io.LimitReader(c.stdin, 64<<10))
		if err != nil {
			return "", fmt.Errorf("read secret from stdin: %w", err)
		}
		secret = strings.TrimRight(string(raw), "\r\n")
		if secret == "" {
			return "", errors.New("the secret read from stdin is empty")
		}
	case fromEnv:
		secret = os.Getenv(providerSecretEnv)
		if secret == "" {
			return "", fmt.Errorf("--secret-env requires the %s environment variable", providerSecretEnv)
		}
	}
	c.secrets = append(c.secrets, secret)
	return secret, nil
}

func (c *adminCLI) findProvider(ctx context.Context, id string) (domain.ProviderAccount, bool, error) {
	var accounts []domain.ProviderAccount
	if err := c.get(ctx, "/admin/api/providers", &accounts); err != nil {
		return domain.ProviderAccount{}, false, err
	}
	for _, account := range accounts {
		if account.ID == id {
			return account, true, nil
		}
	}
	return domain.ProviderAccount{}, false, nil
}

func (c *adminCLI) existingProvider(ctx context.Context, id string) (domain.ProviderAccount, error) {
	account, found, err := c.findProvider(ctx, id)
	if err == nil && !found {
		err = fmt.Errorf("provider %q not found", id)
	}
	return account, err
}

func (c *adminCLI) addProvider(ctx context.Context, args []string) error {
	f := newProviderFlags("providers add")
	id := f.set.String("id", "", "")
	if err := parseAdminFlags(f.set, args); err != nil {
		return err
	}
	payload := f.values
	payload.ID, payload.Settings = *id, f.settings
	// New providers are enabled, as new credentials are.
	if !visitedFlags(f.set)["enabled"] {
		payload.Enabled = true
	}
	if payload.ID == "" || payload.Kind == "" || payload.Bucket == "" {
		return errors.New("providers add requires --id, --kind and --bucket")
	}
	if payload.Name == "" {
		payload.Name = payload.ID
	}
	secret, err := c.readProviderSecret(f.secretStdin, f.secretEnv)
	if err != nil {
		return err
	}
	payload.SecretKey = secret
	// The API route is an upsert, so guard against silently overwriting.
	_, found, err := c.findProvider(ctx, payload.ID)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("provider %q already exists; use 'providers edit'", payload.ID)
	}
	return c.postJSON(ctx, "/admin/api/providers", payload)
}

func (c *adminCLI) editProvider(ctx context.Context, args []string) error {
	id, rest, err := takeID(args, "provider id")
	if err != nil {
		return err
	}
	f := newProviderFlags("providers edit")
	if err := parseAdminFlags(f.set, rest); err != nil {
		return err
	}
	changed := visitedFlags(f.set)
	if len(changed) == 0 {
		return errors.New("providers edit: nothing to change")
	}
	secret, err := c.readProviderSecret(f.secretStdin, f.secretEnv)
	if err != nil {
		return err
	}
	current, err := c.existingProvider(ctx, id)
	if err != nil {
		return err
	}
	// The upsert replaces the whole record: start from the current values.
	payload := providerPayload{
		ID: current.ID, Name: current.Name, Kind: string(current.Kind), Endpoint: current.Endpoint, Region: current.Region,
		Bucket: current.Bucket, AccessKey: current.AccessKey, SecretKey: secret, CapacityBytes: current.CapacityBytes,
		UsedBytes: current.UsedBytes, Priority: current.Priority, Enabled: current.Enabled, Settings: current.Settings,
	}
	apply := map[string]func(){
		"name":           func() { payload.Name = f.values.Name },
		"kind":           func() { payload.Kind = f.values.Kind },
		"endpoint":       func() { payload.Endpoint = f.values.Endpoint },
		"region":         func() { payload.Region = f.values.Region },
		"bucket":         func() { payload.Bucket = f.values.Bucket },
		"access-key":     func() { payload.AccessKey = f.values.AccessKey },
		"capacity-bytes": func() { payload.CapacityBytes = f.values.CapacityBytes },
		"priority":       func() { payload.Priority = f.values.Priority },
		"enabled":        func() { payload.Enabled = f.values.Enabled },
	}
	for name := range changed {
		if set, ok := apply[name]; ok {
			set()
		}
	}
	if payload.Settings == nil {
		payload.Settings = map[string]string{}
	}
	for key, value := range f.settings {
		if value == "" {
			delete(payload.Settings, key)
			continue
		}
		payload.Settings[key] = value
	}
	return c.postJSON(ctx, "/admin/api/providers", payload)
}

func (c *adminCLI) deleteProvider(ctx context.Context, args []string) error {
	id, rest, err := takeID(args, "provider id")
	if err != nil {
		return err
	}
	flags := newAdminFlags("providers delete")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	if !*yes {
		return errors.New("providers delete is destructive; pass --yes to confirm")
	}
	// The server answers 204 even for unknown ids, so verify first.
	if _, err := c.existingProvider(ctx, id); err != nil {
		return err
	}
	if _, err := c.call(ctx, adminRequest{method: http.MethodDelete, path: "/admin/api/providers/" + url.PathEscape(id)}); err != nil {
		return err
	}
	return c.printJSON(map[string]any{"ok": true, "deleted": id})
}

func (c *adminCLI) abandonProviderCleanups(ctx context.Context, args []string) error {
	id, rest, err := takeID(args, "provider id")
	if err != nil {
		return err
	}
	flags := newAdminFlags("providers abandon-cleanups")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	if !*yes {
		return errors.New("providers abandon-cleanups is destructive: BucketMux will never delete those blobs; pass --yes to confirm")
	}
	body, err := json.Marshal(map[string]string{"confirm": app.AbandonCleanupsConfirmationPhrase})
	if err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/providers/" + url.PathEscape(id) + "/cleanups/abandon", body: body})
}

func (c *adminCLI) providerAction(ctx context.Context, args []string, suffix string) error {
	id, rest, err := takeID(args, "provider id")
	if err != nil {
		return err
	}
	if err := endOfCommand(rest); err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/providers/" + url.PathEscape(id) + suffix})
}

func (c *adminCLI) discoverBuckets(ctx context.Context, args []string) error {
	id, rest, err := takeID(args, "provider id")
	if err != nil {
		return err
	}
	if err := endOfCommand(rest); err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodGet, path: "/admin/api/providers/" + url.PathEscape(id) + "/buckets"})
}
