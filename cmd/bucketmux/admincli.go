package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"gopkg.in/yaml.v3"
)

const adminUsage = `Usage: bucketmux admin <command> [flags]

Commands:
  providers [list] [--table]                List storage providers
  providers add --id ID --kind KIND --bucket NAME [provider flags]
  providers edit ID [provider flags]        Change only the given fields
  providers delete ID --yes                 Delete a provider
  providers abandon-cleanups ID --yes       Give up cleanups of an unreachable provider
  providers test ID                         Test credentials and connectivity
  providers reconcile ID                    Reconcile remote quota and usage
      Provider flags: --name --kind --endpoint --region --bucket --access-key
      --capacity-bytes --priority --enabled[=false] --setting key=value
      (repeatable; "key=" removes it). Secret key: --secret-stdin, or
      --secret-env to read BUCKETMUX_PROVIDER_SECRET_KEY. Never pass it as an argument.
  buckets [list] [--table]                  List buckets
  buckets create NAME [bucket flags]        Create a bucket
  buckets edit NAME [bucket flags] [--yes]  Change only the given fields
      --yes is required to disable versioning or trash.
  buckets delete NAME --yes                 Delete an empty bucket
      Bucket flags: --versioning[=false] --trash[=false] --trash-retention-days N
      --object-lock[=false] --retention-mode GOVERNANCE|COMPLIANCE
      --retention-days N --replicate-to ID,ID ("" disables replication)
      Bucket deletion is not available in the admin API.
  objects [list] --bucket B [--prefix P] [--limit 1-1000] [--start-after KEY] [--table]
  objects upload --bucket B --file PATH [--key K] [--content-type T] [--timeout 15m]
  objects download --bucket B --key K --out PATH [--force] [--timeout 15m]
  objects delete --bucket B --key K --confirm PHRASE
      The server requires the exact phrase "Delete permanently".
  health [--table]                          Provider health checks
  quotas [--table]                          Provider quotas
  status                                    Health and quotas together
  hooks | inventory | repairs
  credentials | trash | cost | openapi      Print the resource as JSON
  apply <config.yaml> [--yes]               Apply a declarative configuration
      --yes is required when it would disable versioning or trash.
  help, -h, --help                          Show this help

Environment:
  BUCKETMUX_ADMIN_URL  Admin server URL (default http://127.0.0.1:8080)
  ADMIN_USER           Admin Basic Auth user
  ADMIN_PASSWORD       Admin Basic Auth password
`

var adminResourcePaths = map[string]string{
	"providers":   "/admin/api/providers",
	"buckets":     "/admin/api/buckets",
	"hooks":       "/admin/api/hooks",
	"inventory":   "/admin/api/inventory-jobs",
	"repairs":     "/admin/api/repair-jobs",
	"credentials": "/admin/api/access-credentials",
	"trash":       "/admin/api/trash",
	"cost":        "/admin/api/cost-optimizations",
	"openapi":     "/admin/openapi.json",
}

type adminCLI struct {
	stdin   io.Reader
	stdout  io.Writer
	secrets []string // values that must never reach the terminal
}

// adminMain runs one admin command and returns the process exit code.
func adminMain(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, adminUsage)
		return 1
	}
	if args[0] == "help" || slices.Contains(args, "-h") || slices.Contains(args, "--help") {
		_, _ = io.WriteString(stdout, adminUsage)
		return 0
	}
	cli := &adminCLI{stdin: stdin, stdout: stdout, secrets: []string{os.Getenv("ADMIN_PASSWORD")}}
	if err := cli.run(ctx, args); err != nil {
		_, _ = fmt.Fprintln(stderr, "error:", cli.redact(err.Error()))
		return 1
	}
	return 0
}

func (c *adminCLI) redact(message string) string {
	for _, secret := range c.secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "[redacted]")
		}
	}
	return message
}

func (c *adminCLI) run(ctx context.Context, args []string) error {
	command, rest := args[0], args[1:]
	switch command {
	case "apply":
		return c.apply(ctx, rest)
	case "providers":
		return c.providers(ctx, rest)
	case "buckets":
		return c.buckets(ctx, rest)
	case "objects":
		return c.objects(ctx, rest)
	case "health":
		return c.health(ctx, rest)
	case "quotas":
		return c.quotas(ctx, rest)
	case "status":
		return c.status(ctx, rest)
	}
	path, ok := adminResourcePaths[command]
	if !ok {
		return fmt.Errorf("unknown admin resource %q (run 'bucketmux admin help')", command)
	}
	if err := noArguments(rest); err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodGet, path: path})
}

// noArguments rejects leftovers without echoing them, because a mistyped
// invocation may carry a secret.
func noArguments(rest []string) error {
	if len(rest) > 0 {
		return errors.New("unexpected argument (run 'bucketmux admin help')")
	}
	return nil
}

func (c *adminCLI) apply(ctx context.Context, args []string) error {
	usage := errors.New("usage: bucketmux admin apply <config.yaml> [--yes]")
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return usage
	}
	flags := newAdminFlags("apply")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, args[1:]); err != nil {
		return err
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		return fmt.Errorf("read declarative config: %w", err)
	}
	var document any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		return fmt.Errorf("parse declarative config: %w", err)
	}
	body, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("encode declarative config: %w", err)
	}
	if !*yes {
		if err := c.refuseDisablingProtection(ctx, body); err != nil {
			return err
		}
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/declarative/apply", body: body})
}

// refuseDisablingProtection fails when applying body would disable versioning or
// trash on an existing bucket. Apply replaces whole bucket records, so omitting
// a setting disables it. The body is decoded as the server decodes it.
func (c *adminCLI) refuseDisablingProtection(ctx context.Context, body []byte) error {
	var declared struct {
		Buckets []domain.Bucket `json:"buckets"`
	}
	if err := json.Unmarshal(body, &declared); err != nil {
		return fmt.Errorf("parse declarative config: %w", err)
	}
	if len(declared.Buckets) == 0 {
		return nil
	}
	var existing []domain.Bucket
	if err := c.get(ctx, bucketsPath, &existing); err != nil {
		return err
	}
	for _, bucket := range declared.Buckets {
		for _, current := range existing {
			if current.Name == bucket.Name && (current.VersioningEnabled && !bucket.VersioningEnabled || current.TrashEnabled && !bucket.TrashEnabled) {
				return fmt.Errorf("apply would disable versioning or trash on bucket %q (an omitted setting disables it); set it in the file or pass --yes to confirm", bucket.Name)
			}
		}
	}
	return nil
}
