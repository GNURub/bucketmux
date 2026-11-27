package main

// Access credentials and hooks.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

const (
	credentialsPath = "/admin/api/access-credentials"
	hooksPath       = "/admin/api/hooks"
	hookHeadersEnv  = "BUCKETMUX_HOOK_HEADERS"
)

// credentialPayload mirrors the admin API access credential request body.
type credentialPayload struct {
	Name           string   `json:"name"`
	Role           string   `json:"role"`
	Permissions    []string `json:"permissions"`
	BucketPatterns []string `json:"bucket_patterns"`
	PrefixPatterns []string `json:"prefix_patterns"`
	Enabled        bool     `json:"enabled"`
	ExpiresAt      string   `json:"expires_at"`
}

func (c *adminCLI) credentials(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	idOf := func(credential domain.AccessCredential) string { return credential.ID }
	switch action {
	case "list":
		return c.simpleList(ctx, "credentials list", rest, credentialsPath, "ID=id", "NAME=name", "ACCESS_KEY=access_key", "ROLE=role", "BUCKETS=bucket_patterns", "PREFIXES=prefix_patterns", "ENABLED=enabled", "EXPIRES_AT=expires_at")
	case "create":
		return c.saveCredential(ctx, "credentials create", rest, credentialPayload{Enabled: true, Permissions: []string{}, BucketPatterns: []string{}, PrefixPatterns: []string{}}, http.MethodPost, credentialsPath)
	case "update":
		id, rest, err := takeID(rest, "credential id")
		if err != nil {
			return err
		}
		if len(rest) == 0 {
			return errors.New("credentials update: nothing to change")
		}
		if len(rest) == 1 && isHelp(rest[0]) {
			return endOfCommand(rest)
		}
		current, err := findRecord(ctx, c, credentialsPath, "credential", id, idOf)
		if err != nil {
			return err
		}
		// The update replaces the whole record: start from the current values.
		payload := credentialPayload{Name: current.Name, Role: current.Role, Permissions: current.Permissions, BucketPatterns: current.BucketPatterns, PrefixPatterns: current.PrefixPatterns, Enabled: current.Enabled}
		if !current.ExpiresAt.IsZero() {
			payload.ExpiresAt = current.ExpiresAt.UTC().Format(time.RFC3339)
		}
		return c.saveCredential(ctx, "credentials update", rest, payload, http.MethodPut, credentialsPath+"/"+url.PathEscape(id))
	case "rotate":
		id, err := confirmedID("credentials rotate", "credential id", "the current secret key stops working", rest)
		if err != nil {
			return err
		}
		return c.show(ctx, adminRequest{method: http.MethodPost, path: credentialsPath + "/" + url.PathEscape(id) + "/rotate"})
	case "delete":
		id, err := confirmedID("credentials delete", "credential id", "clients using this key lose access", rest)
		if err != nil {
			return err
		}
		if _, err := findRecord(ctx, c, credentialsPath, "credential", id, idOf); err != nil {
			return err
		}
		return c.deleteRecord(ctx, credentialsPath, id)
	default:
		return unknownCommand("credentials")
	}
}

// saveCredential applies the given flags to payload and sends it.
func (c *adminCLI) saveCredential(ctx context.Context, command string, args []string, payload credentialPayload, method, path string) error {
	flags := newAdminFlags(command)
	name := flags.String("name", "", "")
	role := flags.String("role", "", "")
	enabled := flags.Bool("enabled", true, "")
	expiresAt := flags.String("expires-at", "", "")
	var permissions stringList
	var buckets, prefixes patternList
	flags.Var(&permissions, "permission", "")
	flags.Var(&buckets, "bucket-pattern", "")
	flags.Var(&prefixes, "prefix-pattern", "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	changed := visitedFlags(flags)
	for flagName, apply := range map[string]func(){
		"name":           func() { payload.Name = *name },
		"role":           func() { payload.Role = *role },
		"enabled":        func() { payload.Enabled = *enabled },
		"expires-at":     func() { payload.ExpiresAt = *expiresAt },
		"permission":     func() { payload.Permissions = permissions.list() },
		"bucket-pattern": func() { payload.BucketPatterns = buckets.list() },
		"prefix-pattern": func() { payload.PrefixPatterns = prefixes.list() },
	} {
		if changed[flagName] {
			apply()
		}
	}
	if payload.Name == "" {
		return fmt.Errorf("%s requires --name", command)
	}
	if payload.ExpiresAt != "" {
		if _, err := time.Parse(time.RFC3339, payload.ExpiresAt); err != nil {
			return errors.New("--expires-at must be an RFC3339 time")
		}
	}
	return c.sendJSON(ctx, method, path, payload)
}

// hookPayload mirrors the admin API hookRequest body.
type hookPayload struct {
	ID      string            `json:"id"`
	Name    string            `json:"name"`
	Kind    string            `json:"kind"`
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Events  []string          `json:"events"`
	Headers map[string]string `json:"headers"` // null keeps the stored headers
	Enabled bool              `json:"enabled"`
}

func (c *adminCLI) hooks(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	idOf := func(hook domain.Hook) string { return hook.ID }
	switch action {
	case "list":
		return c.simpleList(ctx, "hooks list", rest, hooksPath, "ID=id", "NAME=name", "METHOD=method", "URL=url", "EVENTS=events", "ENABLED=enabled", "HEADERS=header_names")
	case "create":
		// New hooks are enabled, as new credentials are.
		return c.saveHook(ctx, "hooks create", rest, hookPayload{Kind: string(domain.HookKindHTTP), Method: http.MethodPost, Events: []string{}, Enabled: true}, false)
	case "edit":
		id, rest, err := takeID(rest, "hook id")
		if err != nil {
			return err
		}
		if len(rest) == 0 {
			return errors.New("hooks edit: nothing to change")
		}
		return c.saveHook(ctx, "hooks edit", rest, hookPayload{ID: id}, true)
	case "delete":
		id, err := confirmedID("hooks delete", "hook id", "events stop being delivered to it", rest)
		if err != nil {
			return err
		}
		if _, err := findRecord(ctx, c, hooksPath, "hook", id, idOf); err != nil {
			return err
		}
		return c.deleteRecord(ctx, hooksPath, id)
	case "deliveries":
		flags := newAdminFlags("hooks deliveries")
		flags.Int("limit", 50, "")
		return c.listFlags(ctx, flags, rest, "/admin/api/hook-deliveries", map[string]string{"limit": "limit"}, nil,
			tableSpec{columns: []string{"ID=id", "HOOK=hook_id", "EVENT=event", "BUCKET=bucket", "KEY=key", "STATUS=status", "ATTEMPTS=attempts", "ERROR=last_error"}})
	default:
		return unknownCommand("hooks")
	}
}

func (c *adminCLI) saveHook(ctx context.Context, command string, args []string, payload hookPayload, edit bool) error {
	flags := newAdminFlags(command)
	var id *string
	if !edit {
		id = flags.String("id", "", "")
	}
	name := flags.String("name", "", "")
	target := flags.String("url", "", "")
	method := flags.String("method", "", "")
	enabled := flags.Bool("enabled", false, "")
	var events stringList
	flags.Var(&events, "event", "")
	secretStdin := flags.Bool("secret-stdin", false, "")
	secretEnv := flags.Bool("secret-env", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if !edit {
		if err := requireFlags(flags, "id", "url"); err != nil {
			return err
		}
		payload.ID = *id
	}
	headers, err := c.readHookHeaders(*secretStdin, *secretEnv)
	if err != nil {
		return err
	}
	var existing []domain.Hook
	if err := c.get(ctx, hooksPath, &existing); err != nil {
		return err
	}
	found := false
	for _, hook := range existing {
		if hook.ID != payload.ID {
			continue
		}
		found = true
		// The upsert replaces the whole record: start from the current values.
		payload = hookPayload{ID: hook.ID, Name: hook.Name, Kind: string(hook.Kind), URL: hook.URL, Method: hook.Method, Events: hook.Events, Enabled: hook.Enabled}
	}
	switch {
	case edit && !found:
		return fmt.Errorf("hook %q not found", payload.ID)
	case !edit && found:
		return fmt.Errorf("hook %q already exists; use 'hooks edit'", payload.ID)
	}
	changed := visitedFlags(flags)
	for flagName, apply := range map[string]func(){
		"name":    func() { payload.Name = *name },
		"url":     func() { payload.URL = *target },
		"method":  func() { payload.Method = *method },
		"enabled": func() { payload.Enabled = *enabled },
		"event":   func() { payload.Events = events.list() },
	} {
		if changed[flagName] {
			apply()
		}
	}
	if payload.Name == "" {
		payload.Name = payload.ID
	}
	payload.Headers = headers
	return c.sendJSON(ctx, http.MethodPost, hooksPath, payload)
}

// readHookHeaders reads "Name: value" lines, which usually carry credentials, so
// they are never accepted as arguments or repeated in errors. It returns nil when
// headers were not requested, which keeps the stored ones.
func (c *adminCLI) readHookHeaders(fromStdin, fromEnv bool) (map[string]string, error) {
	var raw string
	switch {
	case fromStdin && fromEnv:
		return nil, errors.New("use only one of --secret-stdin and --secret-env")
	case fromStdin:
		data, err := io.ReadAll(io.LimitReader(c.stdin, 64<<10))
		if err != nil {
			return nil, fmt.Errorf("read headers from stdin: %w", err)
		}
		raw = string(data)
	case fromEnv:
		raw = os.Getenv(hookHeadersEnv)
	default:
		return nil, nil
	}
	headers := map[string]string{}
	for line := range strings.Lines(raw) {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !ok || name == "" || value == "" {
			return nil, errors.New(`every header line must have the form "Name: value"`)
		}
		headers[name] = value
		c.secrets = append(c.secrets, value)
	}
	if len(headers) == 0 {
		return nil, fmt.Errorf("no headers were read (stdin or %s)", hookHeadersEnv)
	}
	return headers, nil
}
