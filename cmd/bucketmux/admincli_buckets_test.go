package main

import (
	"strings"
	"testing"
)

const existingBuckets = `[{"name":"images","replication_enabled":true,"replication_provider_ids":["p1"],"versioning_enabled":false,"trash_enabled":true,"trash_retention_days":7,"object_lock_enabled":false,"default_retention_mode":"","default_retention_days":0,"lifecycle_rules":[{"id":"r1","expire_after_days":3,"enabled":true}],"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}]`

func bucketRoutes() map[string]fakeResponse {
	return map[string]fakeResponse{
		"GET /admin/api/buckets":  {200, existingBuckets},
		"POST /admin/api/buckets": {201, `{"name":"ok"}`},
	}
}

func TestBucketsListTable(t *testing.T) {
	newFakeAdmin(t, bucketRoutes())
	result := runCLI(t, "", "buckets", "list", "--table")
	requireOK(t, result)
	for _, want := range []string{"NAME", "VERSIONING", "REPLICAS", "images", "p1"} {
		if !strings.Contains(result.stdout, want) {
			t.Fatalf("table missing %q: %s", want, result.stdout)
		}
	}
}

func TestBucketsCreate(t *testing.T) {
	fake := newFakeAdmin(t, bucketRoutes())
	requireOK(t, runCLI(t, "", "buckets", "create", "archive", "--object-lock", "--retention-mode", "governance", "--retention-days", "2", "--replicate-to", "p1,p2"))
	mutations := fake.mutations()
	if len(mutations) != 1 || mutations[0].Path != "/admin/api/buckets" || mutations[0].Method != "POST" {
		t.Fatalf("mutations=%+v", mutations)
	}
	body := decodeBody(t, mutations[0])
	// Object Lock implies versioning, matching the admin UI form.
	if body["name"] != "archive" || body["object_lock_enabled"] != true || body["versioning_enabled"] != true || body["default_retention_mode"] != "GOVERNANCE" || body["default_retention_days"] != float64(2) {
		t.Fatalf("body=%v", body)
	}
	if ids := body["replication_provider_ids"].([]any); len(ids) != 2 || ids[1] != "p2" {
		t.Fatalf("replicas=%v", ids)
	}
}

func TestBucketsEditPreservesUnchangedFields(t *testing.T) {
	fake := newFakeAdmin(t, bucketRoutes())
	requireOK(t, runCLI(t, "", "buckets", "edit", "images", "--versioning", "--replicate-to", "", "--yes"))
	body := decodeBody(t, fake.mutations()[0])
	if body["versioning_enabled"] != true || body["trash_enabled"] != true || body["trash_retention_days"] != float64(7) {
		t.Fatalf("body=%v", body)
	}
	if ids := body["replication_provider_ids"].([]any); len(ids) != 0 {
		t.Fatalf("replicas=%v", ids)
	}
	if rules := body["lifecycle_rules"].([]any); len(rules) != 1 {
		t.Fatalf("lifecycle rules lost: %v", rules)
	}
}

func TestBucketsFailSafely(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"create without name", []string{"create"}, "bucket name"},
		{"create existing", []string{"create", "images"}, "already exists"},
		{"edit unknown", []string{"edit", "ghost", "--trash"}, "not found"},
		{"edit without changes", []string{"edit", "images"}, "nothing to change"},
		{"lock without versioning", []string{"create", "a", "--object-lock", "--versioning=false"}, "requires versioning"},
		{"bad retention mode", []string{"create", "a", "--retention-mode", "forever"}, "GOVERNANCE or COMPLIANCE"},
		{"bad number", []string{"create", "a", "--retention-days", "x"}, "invalid value"},
		{"delete without confirmation", []string{"delete", "images"}, "--yes"},
		{"delete without name", []string{"delete", "--yes"}, "bucket name"},
		{"unknown subcommand", []string{"drop"}, "unknown buckets command"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, bucketRoutes())
			requireFailure(t, runCLI(t, "", append([]string{"buckets"}, tt.args...)...), tt.want)
			if len(fake.mutations()) != 0 {
				t.Fatalf("unexpected mutations: %+v", fake.mutations())
			}
		})
	}
}

func TestBucketsCreateHTTPError(t *testing.T) {
	routes := bucketRoutes()
	routes["POST /admin/api/buckets"] = fakeResponse{403, `{"detail":"Cross-site admin mutations are forbidden"}`}
	newFakeAdmin(t, routes)
	requireFailure(t, runCLI(t, "", "buckets", "create", "a"), "403")
}

func TestBucketsDelete(t *testing.T) {
	routes := bucketRoutes()
	routes["DELETE /admin/api/buckets/images"] = fakeResponse{204, ""}
	routes["DELETE /admin/api/buckets/full"] = fakeResponse{409, `{"detail":"bucket is not empty"}`}
	fake := newFakeAdmin(t, routes)
	result := runCLI(t, "", "buckets", "delete", "images", "--yes")
	requireOK(t, result)
	mutations := fake.mutations()
	if len(mutations) != 1 || mutations[0].Method != "DELETE" || mutations[0].Path != "/admin/api/buckets/images" || !strings.Contains(result.stdout, `"deleted"`) {
		t.Fatalf("mutations=%+v stdout=%s", mutations, result.stdout)
	}
	requireFailure(t, runCLI(t, "", "buckets", "delete", "full", "--yes"), "not empty")
}
