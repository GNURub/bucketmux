package app

// What replacing a stored provider, hook or WASM plugin would lose. The upserts
// replace whole records, so an omitted setting is cleared. The comparison runs
// here because secrets never leave the service; no secret, header, setting or
// configuration value is ever part of a description.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

type losses []string

func (l *losses) add(format string, args ...any) { *l = append(*l, fmt.Sprintf(format, args...)) }

// disabled reports a resource that stops being enabled.
func (l *losses) disabled(current, next bool) {
	if current && !next {
		l.add("is disabled")
	}
}

// text reports a set value that is cleared or replaced, naming both values.
func (l *losses) text(what, current, next string) {
	switch {
	case current == "" || current == next:
	case next == "":
		l.add("%s %q is cleared", what, current)
	default:
		l.add("%s changes from %q to %q", what, current, next)
	}
}

// hidden is text for values that may hold credentials.
func (l *losses) hidden(what, current, next string) {
	switch {
	case current == "" || current == next:
	case next == "":
		l.add("%s is cleared", what)
	default:
		l.add("%s is replaced", what)
	}
}

func (l *losses) number(what string, current, next int64) {
	if current != next {
		l.add("%s changes from %d to %d", what, current, next)
	}
}

// entries reports removed and changed entries of a map by name only.
func (l *losses) entries(what string, current, next map[string]string) {
	for _, name := range slices.Sorted(maps.Keys(current)) {
		value, kept := next[name]
		switch {
		case !kept:
			l.add("%s %q is removed", what, name)
		case value != current[name]:
			l.add("%s %q changes", what, name)
		}
	}
}

// added reports new entries of a map by name only.
func (l *losses) added(what string, current, next map[string]string) {
	for _, name := range slices.Sorted(maps.Keys(next)) {
		if _, existed := current[name]; !existed {
			l.add("%s %q is added", what, name)
		}
	}
}

func (l *losses) removed(what string, current, next []string) {
	for _, value := range current {
		if !slices.Contains(next, value) {
			l.add("%s %q is removed", what, value)
		}
	}
}

// ProviderReplacementLosses describes what UpsertProviderFromAdmin would lose.
// It is empty for a new provider.
func (s *Service) ProviderReplacementLosses(ctx context.Context, next domain.ProviderAccount, secretKey string) ([]string, error) {
	current, err := s.Store.GetProvider(ctx, next.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	next.Settings = maps.Clone(next.Settings)
	if next.Settings == nil {
		next.Settings = map[string]string{}
	}
	keepVercelAccess(&next, current)
	var found losses
	found.disabled(current.Enabled, next.Enabled)
	found.text("name", current.Name, next.Name)
	found.text("kind", string(current.Kind), string(next.Kind))
	found.text("bucket", current.Bucket, next.Bucket)
	found.text("region", current.Region, next.Region)
	found.hidden("endpoint", current.Endpoint, next.Endpoint)
	if current.Endpoint == "" && next.Endpoint != "" {
		found.add("endpoint is added")
	}
	found.hidden("access key", current.AccessKey, next.AccessKey)
	// An omitted secret keeps the stored one.
	if secretKey != "" && current.SecretEncrypted != "" {
		stored, err := s.Secrets.Decrypt(current.SecretEncrypted)
		if err != nil {
			return nil, fmt.Errorf("compare provider %s secret: %w", current.ID, err)
		}
		if stored != secretKey {
			found.add("the stored secret key is replaced")
		}
	}
	found.number("capacity in bytes (0 is unlimited)", current.CapacityBytes, next.CapacityBytes)
	found.number("priority", int64(current.Priority), int64(next.Priority))
	found.entries("setting", current.Settings, next.Settings)
	// A new setting can change where blobs live or what the provider accepts.
	found.added("setting", current.Settings, next.Settings)
	return found, nil
}

// HookReplacementLosses describes what UpsertHookFromAdmin would lose. It is
// empty for a new hook.
func (s *Service) HookReplacementLosses(ctx context.Context, next domain.Hook) ([]string, error) {
	next = normalizeHook(next)
	if err := validateHook(next); err != nil {
		return nil, err
	}
	current, err := s.Store.GetHook(ctx, next.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var found losses
	found.disabled(current.Enabled, next.Enabled)
	found.text("name", current.Name, next.Name)
	found.text("kind", string(current.Kind), string(next.Kind))
	found.text("method", current.Method, next.Method)
	found.hidden("url", current.URL, next.URL)
	found.removed("event", current.Events, next.Events)
	// No headers keeps the stored ones; any header replaces them all.
	if len(next.Headers) > 0 && current.HeadersEncrypted != "" {
		plain, err := s.Secrets.Decrypt(current.HeadersEncrypted)
		if err != nil {
			return nil, fmt.Errorf("compare hook %s headers: %w", current.ID, err)
		}
		var stored map[string]string
		if err := json.Unmarshal([]byte(plain), &stored); err != nil {
			return nil, fmt.Errorf("compare hook %s headers: %w", current.ID, err)
		}
		for _, name := range slices.Sorted(maps.Keys(stored)) {
			value, kept := next.Headers[name]
			switch {
			case !kept:
				found.add("header %q is removed", name)
			case value != stored[name]:
				found.add("header %q is replaced", name)
			}
		}
	}
	return found, nil
}

// WASMPluginReplacementLosses describes what UpsertWASMPlugin would lose. It is
// empty for a new plugin.
func (s *Service) WASMPluginReplacementLosses(ctx context.Context, next domain.WASMPlugin) ([]string, error) {
	if err := s.normalizeWASMPlugin(&next); err != nil {
		return nil, err
	}
	current, err := s.Store.GetWASMPlugin(ctx, next.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	module, err := base64.StdEncoding.DecodeString(next.ModuleBase64)
	if err != nil {
		return nil, fmt.Errorf("decode wasm module: %w", err)
	}
	var found losses
	found.disabled(current.Enabled, next.Enabled)
	found.text("name", current.Name, next.Name)
	found.text("description", current.Description, next.Description)
	if digest := sha256.Sum256(module); !strings.EqualFold(current.ModuleSHA256, hex.EncodeToString(digest[:])) {
		found.add("the module is replaced")
	}
	found.removed("event", current.Events, next.Events)
	found.text("bucket pattern", current.BucketPattern, next.BucketPattern)
	// An empty filter matches everything, so adding one is a change too.
	for _, filter := range [][3]string{{"key prefix", current.KeyPrefix, next.KeyPrefix}, {"key suffix", current.KeySuffix, next.KeySuffix}} {
		if filter[1] != filter[2] {
			found.add("%s changes from %q to %q", filter[0], filter[1], filter[2])
		}
	}
	if !slices.Equal(current.ContentTypes, next.ContentTypes) {
		found.add("content types change")
	}
	found.entries("config", current.Config, next.Config)
	// A new key can change what the plugin does.
	found.added("config", current.Config, next.Config)
	policy := current.OperationPolicy
	if !samePolicy(policy, next.OperationPolicy) {
		found.add("the operation policy changes")
	}
	found.number("timeout in milliseconds", int64(current.TimeoutMillis), int64(next.TimeoutMillis))
	found.number("memory limit in bytes", current.MemoryLimitBytes, next.MemoryLimitBytes)
	found.number("max input bytes", current.MaxInputBytes, next.MaxInputBytes)
	found.number("max output bytes", current.MaxOutputBytes, next.MaxOutputBytes)
	found.number("max attempts", int64(current.MaxAttempts), int64(next.MaxAttempts))
	return found, nil
}

// samePolicy compares policies, taking absent and empty lists as equal.
func samePolicy(a, b domain.WASMPluginOperationPolicy) bool {
	return a.MaxOperations == b.MaxOperations && slices.Equal(a.AllowedOperations, b.AllowedOperations) &&
		slices.Equal(a.BucketPatterns, b.BucketPatterns) && slices.Equal(a.KeyPrefixes, b.KeyPrefixes)
}
