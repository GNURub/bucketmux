package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

const adminUsage = `Usage: bucketmux admin <command> [flags]

Providers:
  providers [list] [--table]                List storage providers
  providers add --id ID --kind KIND --bucket NAME [provider flags]
  providers edit ID [provider flags]        Change only the given fields
  providers delete ID --yes                 Delete a provider
  providers abandon-cleanups ID --yes       Give up cleanups of an unreachable provider
  providers test ID                         Test credentials and connectivity
  providers reconcile ID                    Reconcile remote quota and usage
  providers discover ID                     List the buckets the provider can see
      Provider flags: --name --kind --endpoint --region --bucket --access-key
      --capacity-bytes --priority --enabled[=false] --setting key=value
      (repeatable; "key=" removes it). A new provider is enabled, and must pass
      its connection test, unless --enabled=false creates it disabled; edit only
      changes it with the flag. Secret key: --secret-stdin, or
      --secret-env to read BUCKETMUX_PROVIDER_SECRET_KEY. Never pass it as an argument.

Buckets:
  buckets [list] [--table]                  List buckets
  buckets create NAME [bucket flags] [--yes]  Create a bucket
  buckets edit NAME [bucket flags] [--yes]  Change only the given fields
  buckets delete NAME --yes                 Delete an empty bucket
      Bucket flags: --versioning[=false] --trash[=false] --trash-retention-days N
      --object-lock[=false] --retention-mode GOVERNANCE|COMPLIANCE
      --retention-days N --replicate-to ID,ID ("" disables replication)
      A bucket is empty when it has no objects, versions, delete markers, trash
      entries or multipart uploads and no pending job (see 'objects versions',
      'multipart list' and 'trash list').
  buckets lifecycle get NAME [--table]      Show lifecycle rules
  buckets lifecycle add NAME --id ID [--prefix P] [--expire-after-days N]
      [--purge-trash-after-days N] [--disabled] [--yes]
  buckets lifecycle set NAME --file FILE [--yes]  Replace all rules (YAML or JSON list)
  buckets lifecycle remove NAME --id ID --yes
  buckets lifecycle clear NAME --yes
  buckets placement show NAME               Show shards, copies and warnings
  buckets placement set NAME --shards ID[=WEIGHT],ID...
      [--replicate-to ID,ID | --replica-rule FROM:TO ...]
      [--strategy rendezvous|priority] [--yes]  Replace the whole placement.
      --replicate-to copies every shard to those providers; --replica-rule is
      repeatable and FROM and TO are comma-separated ids. Primaries go only to
      the shards: rendezvous (default) picks one per object key by weight,
      priority takes them in provider priority order and ignores weights. A
      shard that cannot take a write is skipped; when none can, the upload
      fails. Each object is then copied to the targets of its primary, only the
      current version, and later. A change applies to later writes: it does not
      move existing objects, copy them to new targets or remove extra copies.
  buckets placement remove NAME --yes       Keeps the replication targets
  buckets notifications get NAME [--table]  Show event notifications
  buckets notifications set NAME --file FILE [--yes]  Replace them all; FILE is a
      YAML or JSON list of {id, hook_id, events, prefix, suffix}, with events
      object.created and object.deleted
  buckets notifications clear NAME [--yes]  Remove them all

  --yes is required whenever a change removes or weakens protection
  (versioning, trash or its retention, default retention, replication targets,
  a placement, its shards or their replica targets, an existing lifecycle rule), adds or changes an enabled lifecycle rule that
  expires objects or purges trash, sets or lengthens a COMPLIANCE default
  retention, or removes or changes stored notifications or object tags. The
  error says what would happen. A change fails if the bucket or its rules
  changed since the CLI read them.

Objects:
  objects [list] --bucket B [--prefix P] [--limit 1-1000] [--start-after KEY] [--table]
  objects upload --bucket B --file PATH [--key K] [--content-type T] [--timeout 15m]
      [--metadata name=value] [--tag key=value]  Both repeatable
  objects download --bucket B --key K --out PATH [--force] [--timeout 15m]
  objects presign --bucket B --key K [--expires SECONDS]  Print a presigned GET URL
  objects delete --bucket B --key K --confirm PHRASE
      The server requires the exact phrase "Delete permanently".
  objects versions --bucket B [--prefix P] [--key-marker KEY]
      [--version-id-marker ID] [--limit 1-1000] [--table]
      Lists versions and delete markers; --limit counts them, so one key may
      span several pages. Resume with both markers.
  objects delete-version --bucket B --key K --version-id V --confirm PHRASE
      [--bypass-governance]                 Permanently delete a version or delete marker
  objects retention --bucket B --key K [--version-id V]
  objects set-retention --bucket B --key K [--version-id V]
      --mode GOVERNANCE|COMPLIANCE --retain-until RFC3339 [--yes]
      [--bypass-governance --confirm PHRASE]
      COMPLIANCE retention is irreversible, can only be extended and needs --yes.
      Shortening GOVERNANCE retention needs --bypass-governance and the phrase.
  objects legal-hold --bucket B --key K [--version-id V]
  objects set-legal-hold --bucket B --key K [--version-id V] --status on|off [--yes]
      --yes is required to release a hold.
  objects tags --bucket B --key K [--version-id V]
  objects set-tags --bucket B --key K [--version-id V] --tag key=value [--yes]
      Replaces all tags; --tag is repeatable.
  objects delete-tags --bucket B --key K [--version-id V] [--yes]
  objects repair --bucket B --key K         Check and repair one object

Multipart uploads:
  multipart list --bucket B [--prefix P] [--key-marker K] [--upload-id-marker ID]
      [--limit 1-1000] [--table]
  multipart abort --bucket B --key K --upload-id ID --confirm PHRASE

Trash:
  trash list [--bucket B] [--prefix P] [--limit N] [--table]
      With --bucket the oldest entries of that bucket come first. --prefix
      needs --bucket.
  trash restore ID
  trash purge ID --confirm PHRASE           The phrase is "Purge permanently"

Jobs:
  migrations list [--limit N] [--table]
  migrations create --bucket B [--prefix P] --source ID --target ID
      [--mode copy|move] [--confirm PHRASE]
      A move requires the phrase "Migrate permanently", and in a bucket with a
      placement it may only target one of its shards.
  inventory list [--table]
  inventory create --provider ID --bucket B [--remote-bucket R] [--prefix P]
      [--mode import|reconcile]
  repairs list [--table]
  repairs create --bucket B [--prefix P]
  lifecycle run --yes                       Expire objects and purge trash now

Access credentials:
  credentials list [--table]
  credentials create --name N [credential flags]
  credentials update ID [credential flags]  Change only the given fields
  credentials rotate ID --yes               Replace the secret; the old one stops working
  credentials delete ID --yes
      Credential flags: --role admin|read-write|read-only --permission P
      --bucket-pattern P --prefix-pattern P (the last three are repeatable and
      replace the list; --permission "" clears the permissions, patterns cannot
      be empty) --enabled[=false] (default true) --expires-at RFC3339
      ("" never expires). create and rotate print the new secret key once.

Hooks:
  hooks list [--table]
  hooks create --id ID --url URL [hook flags]
  hooks edit ID [hook flags]                Change only the given fields
  hooks delete ID --yes
  hooks deliveries [--limit N] [--table]
      Hook flags: --name --url --method --event E (repeatable) --enabled[=false].
      A new hook is enabled unless --enabled=false creates it disabled; edit
      only changes it with the flag.
      Headers, as "Name: value" lines, are secrets: --secret-stdin, or
      --secret-env to read BUCKETMUX_HOOK_HEADERS. Omitting them keeps the
      stored headers.

WASM plugins and embeddings:
  plugins list [--table]
  plugins validate FILE [--module MODULE.wasm]  FILE is the YAML or JSON manifest
  plugins install FILE [--module MODULE.wasm]   Create or replace a plugin
  plugins delete ID --yes                   Delete a plugin and its job history
  plugins jobs [--table]
  embeddings capabilities
  embeddings list --bucket B --key K
  embeddings import FILE                    YAML or JSON request
  embeddings search FILE                    YAML or JSON query

Operations:
  health [--table]                          Provider health checks
  quotas [--table]                          Provider quotas
  status                                    Health and quotas together
  usage [--table]                           Storage usage by provider and bucket
  alerts [--status open|resolved] [--table]
  audit [--limit 1-200] [--table]           Audit events of admin changes
  placement plan --size BYTES [--bucket B]  Simulate placement and cost
  cost                                      Estimated provider savings
  openapi                                   Admin API contract
  apply <config.yaml> [--yes]               Apply a declarative configuration
      Apply replaces whole provider, bucket, hook and plugin records, so an
      omitted setting is cleared, and an omitted "enabled" disables. --yes is
      required when it would lose, replace, weaken or irreversibly lock anything
      (the server compares, including secrets, and the error names each case),
      and when that comparison cannot be made.
  help, -h, --help                          Show this help

Environment:
  BUCKETMUX_ADMIN_URL  Admin server URL (default http://127.0.0.1:8080)
  ADMIN_USER           Admin Basic Auth user
  ADMIN_PASSWORD       Admin Basic Auth password
`

var adminResourcePaths = map[string]string{
	"cost":    "/admin/api/cost-optimizations",
	"openapi": "/admin/openapi.json",
}

// adminCommands dispatches the commands that take subcommands or flags.
var adminCommands = map[string]func(*adminCLI, context.Context, []string) error{
	"alerts":      (*adminCLI).alerts,
	"apply":       (*adminCLI).apply,
	"audit":       (*adminCLI).audit,
	"buckets":     (*adminCLI).buckets,
	"credentials": (*adminCLI).credentials,
	"embeddings":  (*adminCLI).embeddings,
	"health":      (*adminCLI).health,
	"hooks":       (*adminCLI).hooks,
	"inventory":   (*adminCLI).inventory,
	"lifecycle":   (*adminCLI).lifecycle,
	"migrations":  (*adminCLI).migrations,
	"multipart":   (*adminCLI).multipart,
	"objects":     (*adminCLI).objects,
	"placement":   (*adminCLI).placement,
	"plugins":     (*adminCLI).plugins,
	"providers":   (*adminCLI).providers,
	"quotas":      (*adminCLI).quotas,
	"repairs":     (*adminCLI).repairs,
	"status":      (*adminCLI).status,
	"trash":       (*adminCLI).trash,
	"usage":       (*adminCLI).usage,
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
	if args[0] == "help" || isHelp(args[0]) {
		_, _ = io.WriteString(stdout, adminUsage)
		return 0
	}
	cli := &adminCLI{stdin: stdin, stdout: stdout, secrets: []string{os.Getenv("ADMIN_PASSWORD")}}
	if err := cli.run(ctx, args); err != nil {
		// Only the flag parser and the positions where a flag may start report
		// help, so "-h" given as a value never skips a command with exit 0.
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, adminUsage)
			return 0
		}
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
	if run, ok := adminCommands[command]; ok {
		return run(c, ctx, rest)
	}
	path, ok := adminResourcePaths[command]
	if !ok {
		return fmt.Errorf("unknown admin resource %q (run 'bucketmux admin help')", command)
	}
	if err := endOfCommand(rest); err != nil {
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

func isHelp(arg string) bool { return arg == "-h" || arg == "--help" }

// endOfCommand is noArguments for a command without flags, where help may still
// be asked for.
func endOfCommand(rest []string) error {
	if len(rest) > 0 && isHelp(rest[0]) {
		return flag.ErrHelp
	}
	return noArguments(rest)
}

func (c *adminCLI) apply(ctx context.Context, args []string) error {
	usage := errors.New("usage: bucketmux admin apply <config.yaml> [--yes]")
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return usage
	}
	flags := newAdminFlags("apply")
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, args[1:]); err != nil {
		return err
	}
	document, err := readDocument(args[0])
	if err != nil {
		return err
	}
	body, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("encode declarative config: %w", err)
	}
	if !*yes {
		if err := c.refuseDestructiveApply(ctx, body); err != nil {
			return err
		}
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/declarative/apply", body: body})
}

// refuseDestructiveApply fails unless the server reports that applying body
// loses, weakens and locks nothing. The server compares, because secrets never
// leave it. Anything but such a report fails closed.
func (c *adminCLI) refuseDestructiveApply(ctx context.Context, body []byte) error {
	var plan struct {
		Losses *[]string `json:"losses"`
	}
	response, err := c.call(ctx, adminRequest{method: http.MethodPost, path: "/admin/api/declarative/plan", body: body})
	if err == nil {
		err = decodeResponse(response, &plan)
	}
	if err == nil && plan.Losses == nil {
		err = errors.New("the server did not report what would change")
	}
	if err != nil {
		return fmt.Errorf("apply could not compare the file with the current state, so nothing was applied: %w. Fix the error, or pass --yes to apply without the check", err)
	}
	if len(*plan.Losses) > 0 {
		return fmt.Errorf("apply replaces whole records, where an omitted setting is cleared. %s. Set the values in the file or pass --yes to confirm", strings.Join(*plan.Losses, ". "))
	}
	return nil
}
