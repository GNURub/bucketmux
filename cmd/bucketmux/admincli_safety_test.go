package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFlagErrorsNeverEchoValues(t *testing.T) {
	const secret = "s3cr3t-sentinel-value"
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"bool secret flag":      {[]string{"providers", "edit", "p1", "--secret-stdin=" + secret}, "-secret-stdin"},
		"bool env flag":         {[]string{"providers", "add", "--secret-env=" + secret}, "-secret-env"},
		"number flag":           {[]string{"providers", "edit", "p1", "--capacity-bytes=" + secret}, "invalid value for flag -capacity-bytes"},
		"separate value":        {[]string{"providers", "edit", "p1", "--priority", secret}, "invalid value for flag -priority"},
		"setting without value": {[]string{"providers", "edit", "p1", "--setting", secret}, "expected key=value"},
		"unknown flag":          {[]string{"providers", "edit", "p1", "--" + secret}, "not defined"},
		"unknown flag value":    {[]string{"providers", "edit", "p1", "--secret=" + secret}, "not defined"},
		"bad syntax":            {[]string{"providers", "edit", "p1", "---" + secret}, "bad flag syntax"},
		"missing argument":      {[]string{"providers", "edit", "p1", "--name"}, "flag needs an argument: -name"},
		"forged message":        {[]string{"providers", "edit", "p1", "--priority", "for flag -name: " + secret}, "invalid value for flag -priority"},
		"yes flag":              {[]string{"providers", "delete", "p1", "--yes=" + secret}, "-yes"},
	} {
		t.Run(name, func(t *testing.T) {
			newFakeAdmin(t, map[string]fakeResponse{})
			result := runCLI(t, "", tt.args...)
			requireFailure(t, result, tt.want)
			if strings.Contains(result.stderr+result.stdout, secret) {
				t.Errorf("the value was echoed: %s", result.stderr)
			}
		})
	}
}

const protectedBuckets = `[{"name":"images","versioning_enabled":true,"trash_enabled":true},{"name":"plain","versioning_enabled":false,"trash_enabled":false}]`

func protectedRoutes() map[string]fakeResponse {
	return map[string]fakeResponse{
		"GET /admin/api/buckets":            {200, protectedBuckets},
		"POST /admin/api/buckets":           {201, `{"name":"ok"}`},
		"POST /admin/api/declarative/apply": {200, `{"ok":true}`},
	}
}

func TestDisablingProtectionNeedsYes(t *testing.T) {
	config := func(t *testing.T, content string) string {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for name, tt := range map[string]struct {
		args    []string
		yaml    string
		refused bool
	}{
		"edit disables versioning":      {args: []string{"buckets", "edit", "images", "--versioning=false"}, refused: true},
		"edit disables trash":           {args: []string{"buckets", "edit", "images", "--trash=false"}, refused: true},
		"edit with yes":                 {args: []string{"buckets", "edit", "images", "--versioning=false", "--trash=false", "--yes"}},
		"edit enables":                  {args: []string{"buckets", "edit", "plain", "--versioning", "--trash"}},
		"edit of an unrelated field":    {args: []string{"buckets", "edit", "images", "--trash-retention-days", "3"}},
		"edit of disabled protection":   {args: []string{"buckets", "edit", "plain", "--versioning=false"}},
		"apply omits the protection":    {yaml: "buckets:\n  - name: images\n", refused: true},
		"apply disables trash":          {yaml: "buckets:\n  - name: images\n    versioning_enabled: true\n    trash_enabled: false\n", refused: true},
		"apply matches names like JSON": {yaml: "Buckets:\n  - Name: images\n    Versioning_Enabled: false\n    trash_enabled: true\n", refused: true},
		"apply a later duplicate":       {yaml: "buckets:\n  - {name: images, versioning_enabled: true, trash_enabled: true}\n  - {name: images}\n", refused: true},
		"apply keeps the protection":    {yaml: "buckets:\n  - {name: images, versioning_enabled: true, trash_enabled: true}\n  - {name: new}\n  - {name: plain}\n"},
		"apply with yes":                {yaml: "buckets:\n  - name: images\n", args: []string{"--yes"}},
		"apply without buckets":         {yaml: "hooks: []\n"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, protectedRoutes())
			args := tt.args
			if tt.yaml != "" {
				args = append([]string{"apply", config(t, tt.yaml)}, tt.args...)
			}
			result := runCLI(t, "", args...)
			if !tt.refused {
				requireOK(t, result)
				if len(fake.mutations()) != 1 {
					t.Fatalf("mutations=%+v", fake.mutations())
				}
				return
			}
			requireFailure(t, result, "--yes")
			if len(fake.mutations()) != 0 {
				t.Fatalf("unexpected mutations: %+v", fake.mutations())
			}
		})
	}
}

func TestProviderDeleteConflictIsShown(t *testing.T) {
	newFakeAdmin(t, map[string]fakeResponse{
		"GET /admin/api/providers":       {200, `[{"id":"p1"}]`},
		"DELETE /admin/api/providers/p1": {409, `{"detail":"provider is still in use: 2 pending blob cleanups"}`},
	})
	result := runCLI(t, "", "providers", "delete", "p1", "--yes")
	requireFailure(t, result, "409")
	requireFailure(t, result, "provider is still in use")
}
