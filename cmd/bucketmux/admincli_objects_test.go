package main

import (
	"net/url"
	"strings"
	"testing"
)

const objectListBody = `{"bucket":"images","prefix":"a/","limit":2,"prefixes":["a/sub/"],"objects":[{"bucket":"images","key":"a/one.txt","providerAccountId":"p1","size":3,"updatedAt":"2026-01-01T00:00:00Z"}],"nextStartAfter":"a/one.txt"}`

// The phrase is typed by the operator; the CLI only forwards it.
const confirmPhrase = "Delete permanently"

func objectRoutes() map[string]fakeResponse {
	return map[string]fakeResponse{
		"GET /admin/api/buckets":    {200, `[{"name":"images"}]`},
		"GET /admin/api/objects":    {200, objectListBody},
		"DELETE /admin/api/objects": {200, `{"ok":true,"bucket":"images","key":"a/one.txt"}`},
	}
}

func TestObjectsList(t *testing.T) {
	fake := newFakeAdmin(t, objectRoutes())
	requireOK(t, runCLI(t, "", "objects", "list", "--bucket", "images", "--prefix", "a/ &", "--limit", "2", "--start-after", "a/0"))
	query, err := url.ParseQuery(fake.recorded()[len(fake.recorded())-1].Query)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"bucket": "images", "prefix": "a/ &", "limit": "2", "start_after": "a/0"} {
		if query.Get(key) != want {
			t.Fatalf("%s=%q", key, query.Get(key))
		}
	}
	table := runCLI(t, "", "objects", "list", "--bucket", "images", "--table")
	requireOK(t, table)
	for _, want := range []string{"KEY", "a/sub/", "a/one.txt", "p1", "next --start-after: a/one.txt"} {
		if !strings.Contains(table.stdout, want) {
			t.Fatalf("table missing %q: %s", want, table.stdout)
		}
	}
}

func TestObjectsDeleteForwardsConfirmation(t *testing.T) {
	fake := newFakeAdmin(t, objectRoutes())
	requireOK(t, runCLI(t, "", "objects", "delete", "--bucket", "images", "--key", "a/one.txt", "--confirm", confirmPhrase))
	mutations := fake.mutations()
	if len(mutations) != 1 || mutations[0].Method != "DELETE" || mutations[0].Path != "/admin/api/objects" || mutations[0].Header.Get("Content-Type") != "application/json" {
		t.Fatalf("mutations=%+v", mutations)
	}
	body := decodeBody(t, mutations[0])
	if body["bucket"] != "images" || body["key"] != "a/one.txt" || body["confirm"] != confirmPhrase {
		t.Fatalf("body=%v", body)
	}
}

func TestObjectsFailSafely(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"list without bucket", []string{"list"}, "--bucket"},
		{"list bad limit", []string{"list", "--bucket", "b", "--limit", "0"}, "--limit"},
		{"delete without confirmation", []string{"delete", "--bucket", "b", "--key", "k"}, "--confirm"},
		{"delete yes is not enough", []string{"delete", "--bucket", "b", "--key", "k", "--yes"}, "flag provided but not defined"},
		{"delete without key", []string{"delete", "--bucket", "b", "--confirm", confirmPhrase}, "--key"},
		{"unknown subcommand", []string{"purge"}, "unknown objects command"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAdmin(t, objectRoutes())
			requireFailure(t, runCLI(t, "", append([]string{"objects"}, tt.args...)...), tt.want)
			if len(fake.recorded()) != 0 {
				t.Fatalf("unexpected requests: %+v", fake.recorded())
			}
		})
	}
}

func TestObjectsDeleteWrongPhraseRejectedByServer(t *testing.T) {
	routes := objectRoutes()
	routes["DELETE /admin/api/objects"] = fakeResponse{400, `{"detail":"confirmation must exactly match"}`}
	fake := newFakeAdmin(t, routes)
	requireFailure(t, runCLI(t, "", "objects", "delete", "--bucket", "b", "--key", "k", "--confirm", "nope"), "must exactly match")
	if body := decodeBody(t, fake.mutations()[0]); body["confirm"] != "nope" {
		t.Fatalf("the phrase must be forwarded verbatim: %v", body)
	}
}

// GET /admin/api/objects creates unknown buckets server side, and the admin API
// cannot delete them, so a typo must stop before that request.
func TestObjectsListUnknownBucketDoesNotReachObjectsRoute(t *testing.T) {
	fake := newFakeAdmin(t, objectRoutes())
	requireFailure(t, runCLI(t, "", "objects", "list", "--bucket", "imagez"), `bucket "imagez" not found`)
	for _, request := range fake.recorded() {
		if request.Path == "/admin/api/objects" {
			t.Fatal("objects route must not be called")
		}
	}
}
