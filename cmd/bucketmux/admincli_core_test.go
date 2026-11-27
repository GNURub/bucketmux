package main

import (
	"net/http"
	"strings"
	"testing"
)

func TestAdminMainHelp(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"-h"}, {"--help"}} {
		t.Run(args[0], func(t *testing.T) {
			result := runCLI(t, "", args...)
			requireOK(t, result)
			for _, want := range []string{"Usage: bucketmux admin", "apply <config.yaml>", "BUCKETMUX_ADMIN_URL", "ADMIN_USER", "ADMIN_PASSWORD"} {
				if !strings.Contains(result.stdout, want) {
					t.Fatalf("help missing %q: %s", want, result.stdout)
				}
			}
		})
	}
}

func TestAdminMainErrorsGoToStderr(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/providers": {500, `{"detail":"boom"}`}})
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"no arguments", nil, "Usage: bucketmux admin"},
		{"unknown resource", []string{"nope"}, `unknown admin resource "nope"`},
		{"http error", []string{"providers"}, "boom"},
		{"apply without file", []string{"apply"}, "usage: bucketmux admin apply"},
		{"trailing argument", []string{"inventory", "extra-sentinel"}, "unexpected argument"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := runCLI(t, "", tt.args...)
			requireFailure(t, result, tt.want)
			if result.stdout != "" {
				t.Fatalf("stdout must stay empty, got %q", result.stdout)
			}
		})
	}
}

func TestAdminCLILegacyResourcePaths(t *testing.T) {
	paths := map[string]string{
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
	for name, path := range paths {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{"GET " + path: {200, `[{"ok":true}]`}})
			result := runCLI(t, "", name)
			requireOK(t, result)
			if !strings.Contains(result.stdout, `"ok": true`) {
				t.Fatalf("stdout=%q", result.stdout)
			}
			if requests := fake.recorded(); len(requests) != 1 || requests[0].Method != http.MethodGet || requests[0].Path != path {
				t.Fatalf("requests=%+v", requests)
			}
		})
	}
}

func TestAdminCLIErrorRedactsAdminPassword(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/providers": {500, `{"detail":"echo ` + testAdminPassword + `"}`}})
	result := runCLI(t, "", "providers")
	requireFailure(t, result, "[redacted]")
	if strings.Contains(result.stderr, testAdminPassword) {
		t.Fatalf("password leaked: %q", result.stderr)
	}
}

func TestAdminCLIMissingCredentials(t *testing.T) {
	fake := newFakeAdmin(t, nil)
	t.Setenv("ADMIN_PASSWORD", "")
	requireFailure(t, runCLI(t, "", "providers"), "ADMIN_USER and ADMIN_PASSWORD")
	if len(fake.recorded()) != 0 {
		t.Fatalf("no request expected: %+v", fake.recorded())
	}
}

func TestAdminCLIDoesNotFollowRedirects(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/providers": {http.StatusSeeOther, ""}})
	requireFailure(t, runCLI(t, "", "providers"), "303")
}

func TestAdminCLIOversizedResponseFails(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/trash": {200, `["` + strings.Repeat("a", adminMaxResponseBytes) + `"]`}})
	result := runCLI(t, "", "trash")
	requireFailure(t, result, "response exceeds")
	if result.stdout != "" {
		t.Fatal("truncated output must not be printed")
	}
}

func TestAdminCLIHelpNeverExecutes(t *testing.T) {
	fake := newFakeAdmin(t, providerRoutes())
	for _, args := range [][]string{{"providers", "delete", "p1", "--yes", "--help"}, {"providers", "-h"}, {"objects", "delete", "-h"}} {
		requireOK(t, runCLI(t, "", args...))
	}
	if len(fake.recorded()) != 0 {
		t.Fatalf("requests=%+v", fake.recorded())
	}
}

func TestAdminCLIHelpListsEveryCommand(t *testing.T) {
	help := runCLI(t, "", "help").stdout
	for _, want := range []string{
		"providers [list]", "providers add", "providers edit", "providers delete", "providers test", "providers reconcile",
		"buckets [list]", "buckets create", "buckets edit", "objects [list]", "objects upload", "objects download", "objects delete",
		"health", "quotas", "status", "hooks", "inventory", "repairs", "credentials", "trash", "cost", "openapi", "--secret-stdin",
	} {
		if !strings.Contains(help, want) {
			t.Errorf("help missing %q", want)
		}
	}
}
