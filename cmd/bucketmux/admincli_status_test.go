package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func statusRoutes() map[string]fakeResponse {
	return map[string]fakeResponse{
		"GET /admin/api/provider-health": {200, `[{"provider_account_id":"p1","status":"healthy","message":"ok","latency_millis":4}]`},
		"GET /admin/api/provider-quotas": {200, `[{"provider_account_id":"p1","capacity_bytes":100,"used_bytes":40,"available_bytes":60,"source":"configured","reliable":true}]`},
	}
}

func TestHealthAndQuotaTables(t *testing.T) {
	tests := map[string][]string{
		"health": {"STATUS", "LATENCY_MS", "p1", "healthy"},
		"quotas": {"AVAILABLE_BYTES", "RELIABLE", "p1", "60", "configured"},
	}
	for command, wants := range tests {
		t.Run(command, func(t *testing.T) {
			newFakeAdmin(t, statusRoutes())
			requireOK(t, runCLI(t, "", command))
			table := runCLI(t, "", command, "--table")
			requireOK(t, table)
			for _, want := range wants {
				if !strings.Contains(table.stdout, want) {
					t.Fatalf("table missing %q: %s", want, table.stdout)
				}
			}
		})
	}
}

func TestStatusCombinesHealthAndQuotas(t *testing.T) {
	newFakeAdmin(t, statusRoutes())
	result := runCLI(t, "", "status")
	requireOK(t, result)
	var out map[string][]map[string]any
	if err := json.Unmarshal([]byte(result.stdout), &out); err != nil {
		t.Fatal(err)
	}
	if out["provider_health"][0]["status"] != "healthy" || out["provider_quotas"][0]["available_bytes"] != float64(60) {
		t.Fatalf("status=%v", out)
	}
}

func TestStatusFailures(t *testing.T) {
	routes := statusRoutes()
	delete(routes, "GET /admin/api/provider-quotas")
	newFakeAdmin(t, routes)
	requireFailure(t, runCLI(t, "", "status"), "404")
	requireFailure(t, runCLI(t, "", "status", "extra"), "unexpected argument")
	requireFailure(t, runCLI(t, "", "health", "--bogus"), "flag provided but not defined")
}
