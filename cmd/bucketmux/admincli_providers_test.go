package main

import (
	"encoding/json"
	"strings"
	"testing"
)

const providerSecretSentinel = "provider-secret-sentinel"

const existingProviders = `[{"ID":"p1","Name":"Primary","Kind":"s3-compatible","Endpoint":"https://s3.example.test","Region":"eu","Bucket":"remote","AccessKey":"AK","CapacityBytes":1000,"UsedBytes":10,"Priority":5,"Enabled":true,"Settings":{"path":"/a","min_free_bytes":"1"}}]`

func decodeBody(t *testing.T, request recordedRequest) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(request.Body, &out); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	return out
}

func providerRoutes() map[string]fakeResponse {
	return map[string]fakeResponse{
		"GET /admin/api/providers":                      {200, existingProviders},
		"POST /admin/api/providers":                     {201, `{"id":"p2"}`},
		"DELETE /admin/api/providers/p1":                {204, ""},
		"POST /admin/api/providers/p1/cleanups/abandon": {200, `{"abandoned_cleanups":2}`},
		"POST /admin/api/providers/p1/test":             {200, `{"provider_account_id":"p1","status":"healthy"}`},
		"POST /admin/api/providers/p1/quota/reconcile":  {200, `{"provider_account_id":"p1","used_bytes":10}`},
	}
}

func TestProvidersList(t *testing.T) {
	newFakeAdmin(t, providerRoutes())
	result := runCLI(t, "", "providers", "list")
	requireOK(t, result)
	if !strings.Contains(result.stdout, `"ID": "p1"`) {
		t.Fatalf("stdout=%q", result.stdout)
	}
	table := runCLI(t, "", "providers", "list", "--table")
	requireOK(t, table)
	for _, want := range []string{"ID", "KIND", "ENABLED", "p1", "s3-compatible", "true"} {
		if !strings.Contains(table.stdout, want) {
			t.Fatalf("table missing %q: %s", want, table.stdout)
		}
	}
}

func TestProvidersAddReadsSecretWithoutPrintingIt(t *testing.T) {
	tests := []struct {
		name  string
		stdin string
		env   string
		flag  string
	}{
		{"stdin", providerSecretSentinel + "\n", "", "--secret-stdin"},
		{"environment", "", providerSecretSentinel, "--secret-env"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, providerRoutes())
			t.Setenv("BUCKETMUX_PROVIDER_SECRET_KEY", tt.env)
			result := runCLI(t, tt.stdin, "providers", "add", "--id", "p2", "--kind", "s3-compatible", "--bucket", "b", "--access-key", "AK2", "--enabled", "--setting", "path=/x=y", tt.flag)
			requireOK(t, result)
			mutations := fake.mutations()
			if len(mutations) != 1 || mutations[0].Method != "POST" || mutations[0].Path != "/admin/api/providers" {
				t.Fatalf("mutations=%d", len(mutations))
			}
			body := decodeBody(t, mutations[0])
			if body["secret_key"] != providerSecretSentinel || body["name"] != "p2" || body["priority"] != float64(100) || body["enabled"] != true || body["access_key"] != "AK2" {
				t.Fatal("unexpected provider payload")
			}
			if body["settings"].(map[string]any)["path"] != "/x=y" {
				t.Fatal("unexpected settings")
			}
			if mutations[0].Header.Get("Content-Type") != "application/json" || mutations[0].Header.Get("Origin") != "" {
				t.Fatalf("headers=%v", mutations[0].Header)
			}
			if strings.Contains(result.stdout+result.stderr, providerSecretSentinel) {
				t.Fatal("secret printed")
			}
		})
	}
}

func TestProvidersAddRedactsSecretEchoedByServer(t *testing.T) {
	routes := providerRoutes()
	routes["POST /admin/api/providers"] = fakeResponse{400, `{"detail":"bad ` + providerSecretSentinel + `"}`}
	newFakeAdmin(t, routes)
	result := runCLI(t, providerSecretSentinel, "providers", "add", "--id", "p2", "--kind", "local", "--bucket", "b", "--secret-stdin")
	requireFailure(t, result, "[redacted]")
	if strings.Contains(result.stdout+result.stderr, providerSecretSentinel) {
		t.Fatal("secret printed")
	}
}

func TestProvidersEditMergesExistingValues(t *testing.T) {
	fake := newFakeAdmin(t, providerRoutes())
	requireOK(t, runCLI(t, "", "providers", "edit", "p1", "--priority", "9", "--enabled=false", "--setting", "path=/b", "--setting", "min_free_bytes="))
	mutations := fake.mutations()
	if len(mutations) != 1 || mutations[0].Path != "/admin/api/providers" || mutations[0].Method != "POST" {
		t.Fatalf("mutations=%+v", mutations)
	}
	body := decodeBody(t, mutations[0])
	want := map[string]any{"id": "p1", "name": "Primary", "kind": "s3-compatible", "endpoint": "https://s3.example.test", "region": "eu", "bucket": "remote", "access_key": "AK", "capacity_bytes": float64(1000), "used_bytes": float64(10), "priority": float64(9), "enabled": false, "secret_key": ""}
	for key, value := range want {
		if body[key] != value {
			t.Errorf("%s=%v want %v", key, body[key], value)
		}
	}
	settings := body["settings"].(map[string]any)
	if len(settings) != 1 || settings["path"] != "/b" {
		t.Fatalf("settings=%v", settings)
	}
}

func TestProvidersEditDoesNotPickUpSecretImplicitly(t *testing.T) {
	fake := newFakeAdmin(t, providerRoutes())
	t.Setenv("BUCKETMUX_PROVIDER_SECRET_KEY", providerSecretSentinel)
	requireOK(t, runCLI(t, "", "providers", "edit", "p1", "--name", "Renamed"))
	if body := decodeBody(t, fake.mutations()[0]); body["secret_key"] != "" {
		t.Fatal("secret must only be sent when explicitly requested")
	}
}

func TestProvidersDeleteTestAndReconcile(t *testing.T) {
	tests := []struct {
		args         []string
		method, path string
		output       string
	}{
		{[]string{"delete", "p1", "--yes"}, "DELETE", "/admin/api/providers/p1", `"deleted": "p1"`},
		{[]string{"abandon-cleanups", "p1", "--yes"}, "POST", "/admin/api/providers/p1/cleanups/abandon", `"abandoned_cleanups": 2`},
		{[]string{"test", "p1"}, "POST", "/admin/api/providers/p1/test", `"status": "healthy"`},
		{[]string{"reconcile", "p1"}, "POST", "/admin/api/providers/p1/quota/reconcile", `"used_bytes": 10`},
	}
	for _, tt := range tests {
		t.Run(tt.args[0], func(t *testing.T) {
			fake := newFakeAdmin(t, providerRoutes())
			result := runCLI(t, "", append([]string{"providers"}, tt.args...)...)
			requireOK(t, result)
			mutations := fake.mutations()
			if len(mutations) != 1 || mutations[0].Method != tt.method || mutations[0].Path != tt.path {
				t.Fatalf("mutations=%+v", mutations)
			}
			if !strings.Contains(result.stdout, tt.output) {
				t.Fatalf("stdout=%q", result.stdout)
			}
		})
	}
}

func TestProvidersFailSafely(t *testing.T) {
	add := []string{"providers", "add", "--id", "p2", "--kind", "local", "--bucket", "b"}
	with := func(extra ...string) []string { return append(append([]string{}, add...), extra...) }
	tests := []struct {
		name  string
		stdin string
		args  []string
		want  string
	}{
		{"delete without yes", "", []string{"providers", "delete", "p1"}, "--yes"},
		{"delete yes false", "", []string{"providers", "delete", "p1", "--yes=false"}, "--yes"},
		{"delete unknown id", "", []string{"providers", "delete", "ghost", "--yes"}, "not found"},
		{"abandon cleanups without yes", "", []string{"providers", "abandon-cleanups", "p1"}, "--yes"},
		{"abandon cleanups without id", "", []string{"providers", "abandon-cleanups", "--yes"}, "provider id"},
		{"delete without id", "", []string{"providers", "delete", "--yes"}, "provider id"},
		{"delete id with slash", "", []string{"providers", "delete", "a/b", "--yes"}, "provider id"},
		{"test without id", "", []string{"providers", "test"}, "provider id"},
		{"edit unknown id", "", []string{"providers", "edit", "ghost", "--name", "x"}, "not found"},
		{"edit without changes", "", []string{"providers", "edit", "p1"}, "nothing to change"},
		{"edit cannot rename id", "", []string{"providers", "edit", "p1", "--id", "p9"}, "flag provided but not defined"},
		{"add missing bucket", "", []string{"providers", "add", "--id", "p2", "--kind", "local"}, "--bucket"},
		{"add existing id", "", []string{"providers", "add", "--id", "p1", "--kind", "local", "--bucket", "b"}, "already exists"},
		{"bad setting", "", with("--setting", "novalue"), "key=value"},
		{"bad number", "", with("--priority", "high"), "invalid value"},
		{"secret as flag", "", with("--secret-key=" + providerSecretSentinel), "flag provided but not defined"},
		{"secret as separate argument", "", with("--secret-key", providerSecretSentinel), "flag provided but not defined"},
		{"secret as positional", "", with(providerSecretSentinel), "unexpected argument"},
		{"empty stdin secret", "\n", with("--secret-stdin"), "empty"},
		{"empty env secret", "", with("--secret-env"), "BUCKETMUX_PROVIDER_SECRET_KEY"},
		{"two secret sources", "x", with("--secret-env", "--secret-stdin"), "only one"},
		{"unknown subcommand", "", []string{"providers", "destroy"}, "unknown providers command"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, providerRoutes())
			result := runCLI(t, tt.stdin, tt.args...)
			requireFailure(t, result, tt.want)
			if len(fake.mutations()) != 0 {
				t.Fatalf("unexpected mutation: %d", len(fake.mutations()))
			}
			if strings.Contains(result.stdout+result.stderr, providerSecretSentinel) {
				t.Fatal("secret printed")
			}
		})
	}
}

func TestProvidersTestReportsUnhealthy(t *testing.T) {
	routes := providerRoutes()
	routes["POST /admin/api/providers/p1/test"] = fakeResponse{502, `{"status":"unhealthy","message":"denied"}`}
	newFakeAdmin(t, routes)
	requireFailure(t, runCLI(t, "", "providers", "test", "p1"), "unhealthy")
}
