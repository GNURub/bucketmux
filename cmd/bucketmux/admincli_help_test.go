package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestHelpOnlyInFlagPosition(t *testing.T) {
	config := writeTestFile(t, "config.yaml", "hooks: []\n")
	for name, args := range map[string][]string{
		"word":                     {"help"},
		"short":                    {"-h"},
		"long":                     {"--help"},
		"resource":                 {"providers", "-h"},
		"before the identifier":    {"providers", "delete", "-h"},
		"after the identifier":     {"providers", "delete", "p1", "--help"},
		"after a destructive flag": {"providers", "delete", "p1", "--yes", "-h"},
		"no-flag command":          {"status", "--help"},
		"no-flag subcommand":       {"providers", "test", "-h"},
		"identified no-flag":       {"providers", "test", "p1", "-h"},
		"apply":                    {"apply", "-h"},
		"apply after the file":     {"apply", config, "--yes", "--help"},
		"object flags":             {"objects", "delete", "--bucket", "images", "-h"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{})
			result := runCLI(t, "", args...)
			requireOK(t, result)
			if !strings.Contains(result.stdout, "Usage: bucketmux admin") {
				t.Fatalf("help was not printed: %q", result.stdout)
			}
			if len(fake.recorded()) != 0 {
				t.Fatalf("help must not call the server: %+v", fake.recorded())
			}
		})
	}
}

func TestHelpTextAsAFlagValueIsAValue(t *testing.T) {
	for name, args := range map[string][]string{
		"key without confirmation": {"objects", "delete", "--bucket", "images", "--key", "-h"},
		"long key":                 {"objects", "delete", "--bucket", "images", "--key", "--help"},
		"confirmation value":       {"objects", "delete", "--bucket", "images", "--confirm", "-h"},
		"after the terminator":     {"providers", "delete", "p1", "--yes", "--", "-h"},
		"stray positional":         {"providers", "delete", "p1", "help-me", "-h"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{})
			result := runCLI(t, "", args...)
			if result.code == 0 {
				t.Fatalf("a skipped destructive command exited 0: %q", result.stdout)
			}
			if len(fake.mutations()) != 0 {
				t.Fatalf("mutations=%+v", fake.mutations())
			}
		})
	}

	t.Run("a key named -h can be deleted", func(t *testing.T) {
		fake := newFakeAdmin(t, map[string]fakeResponse{"DELETE /admin/api/objects": {200, `{"ok":true}`}})
		requireOK(t, runCLI(t, "", "objects", "delete", "--bucket", "images", "--key", "-h", "--confirm", confirmPhrase))
		if len(fake.mutations()) != 1 {
			t.Fatalf("mutations=%+v", fake.mutations())
		}
		var body map[string]string
		if err := json.Unmarshal(fake.mutations()[0].Body, &body); err != nil || body["key"] != "-h" {
			t.Fatalf("body=%s err=%v", fake.mutations()[0].Body, err)
		}
	})
}

func TestHelpTextDocumentsEveryCommand(t *testing.T) {
	for _, stale := range []string{"not available"} {
		if strings.Contains(adminUsage, stale) {
			t.Errorf("stale help text: %q", stale)
		}
	}
	for _, command := range []string{
		"providers discover", "buckets delete", "buckets lifecycle get", "buckets lifecycle set", "buckets lifecycle add", "buckets lifecycle remove", "buckets lifecycle clear",
		"objects presign", "objects versions", "objects delete-version", "objects retention", "objects set-retention", "objects legal-hold", "objects set-legal-hold", "objects repair",
		"multipart list", "multipart abort", "trash list", "trash restore", "trash purge", "migrations list", "migrations create",
		"inventory create", "repairs create", "credentials create", "credentials update", "credentials rotate", "credentials delete",
		"hooks create", "hooks edit", "hooks delete", "hooks deliveries", "lifecycle run", "placement plan", "usage", "alerts", "audit",
		"plugins list", "plugins validate", "plugins install", "plugins delete", "plugins jobs",
		"embeddings capabilities", "embeddings list", "embeddings import", "embeddings search",
	} {
		if !strings.Contains(adminUsage, command) {
			t.Errorf("help does not document %q", command)
		}
	}
}
