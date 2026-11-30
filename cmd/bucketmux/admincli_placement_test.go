package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

// newPlacementAdmin is newRealAdmin with four more local providers, a to d.
func newPlacementAdmin(t *testing.T) *app.Service {
	t.Helper()
	svc := newRealAdmin(t)
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := svc.Store.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "storage", Enabled: true, Settings: map[string]string{"path": "providers/" + id}}); err != nil {
			t.Fatal(err)
		}
	}
	return svc
}

func cliBucket(t *testing.T, svc *app.Service) domain.Bucket {
	t.Helper()
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

func placementCommand(action string, args ...string) []string {
	return append([]string{"buckets", "placement", action, "images"}, args...)
}

func requireShards(t *testing.T, svc *app.Service, targets []string, shards ...string) {
	t.Helper()
	bucket := cliBucket(t, svc)
	if !slices.Equal(bucket.Placement.ShardIDs(), shards) || !slices.Equal(bucket.ReplicationProviderIDs, targets) {
		t.Fatalf("placement=%+v targets=%v, want shards %v and targets %v", bucket.Placement, bucket.ReplicationProviderIDs, shards, targets)
	}
}

func TestPlacementCommands(t *testing.T) {
	svc := newPlacementAdmin(t)
	run := func(args ...string) cliResult { return runCLI(t, "", args...) }
	refused := func(args []string, wants ...string) {
		t.Helper()
		before := cliBucket(t, svc)
		result := run(args...)
		for _, want := range wants {
			requireFailure(t, result, want)
		}
		after := cliBucket(t, svc)
		if !after.Placement.Equal(before.Placement) || !slices.Equal(after.ReplicationProviderIDs, before.ReplicationProviderIDs) {
			t.Fatalf("a refused command changed the bucket: %+v", after)
		}
	}

	shown := run(placementCommand("show")...)
	requireOK(t, shown)
	if !strings.Contains(shown.stdout, `"placement": null`) {
		t.Fatalf("show = %s", shown.stdout)
	}
	requireFailure(t, run(placementCommand("remove", "--yes")...), "has no placement")
	requireFailure(t, run("buckets", "placement", "show", "absent"), "bucket not found")

	// A first placement on a bucket without targets loses nothing.
	set := run(placementCommand("set", "--shards", "a=2,b", "--replicate-to", "c,d")...)
	requireOK(t, set)
	if !strings.Contains(set.stdout, `"routing_enforced": true`) || strings.Contains(set.stdout, "not implemented") {
		t.Fatalf("set = %s", set.stdout)
	}
	help := run("help")
	requireOK(t, help)
	for _, want := range []string{"Primaries go only to the shards", "only the current version", "does not move existing objects"} {
		if !strings.Contains(strings.Join(strings.Fields(help.stdout), " "), want) {
			t.Fatalf("help does not say %q", want)
		}
	}
	if strings.Contains(help.stdout, "do not route") {
		t.Fatal("help still says that writes do not route")
	}
	requireShards(t, svc, []string{"c", "d"}, "a", "b")
	if got := cliBucket(t, svc).Placement; got.Strategy != domain.PlacementStrategyRendezvous || got.Shards[0].Weight != 2 || got.Shards[1].Weight != 1 {
		t.Fatalf("placement = %+v", got)
	}

	// Weights, strategy and added copies need no confirmation.
	requireOK(t, run(placementCommand("set", "--shards", "a=5,b=7", "--replicate-to", "c,d", "--strategy", "priority")...))

	paired := []string{"--shards", "a,b", "--replica-rule", "a:c", "--replica-rule", "b:d"}
	refused(placementCommand("set", paired...), "--yes", `primary is "a" are no longer copied to d`, `primary is "b" are no longer copied to c`)
	requireOK(t, run(placementCommand("set", append(paired, "--yes")...)...))
	requireShards(t, svc, []string{"c", "d"}, "a", "b")

	refused(placementCommand("set", "--shards", "a", "--replica-rule", "a:c"), "--yes", `shard "b" is removed`, "replication to d stops")
	refused(placementCommand("set", "--shards", "a,b"), "--yes", "replication to c, d stops")

	for want, args := range map[string][]string{
		"--shards":                   {"--replicate-to", "c"},
		"not both":                   {"--shards", "a", "--replicate-to", "c", "--replica-rule", "a:c"},
		"FROM:TO":                    {"--shards", "a", "--replica-rule", "a"},
		"weight":                     {"--shards", "a=heavy"},
		"between 1 and 1000":         {"--shards", "a=0", "--yes"},
		"more than once":             {"--shards", "a,a", "--yes"},
		"placement strategy must be": {"--shards", "a", "--strategy", "random", "--yes"},
		"does not exist":             {"--shards", "x", "--yes"},
		"unexpected argument":        {"--shards", "a", "extra"},
	} {
		refused(placementCommand("set", args...), want)
	}
	requireFailure(t, run("buckets", "placement", "move", "images"), "unknown")

	// The generic bucket commands keep the placement, and cannot contradict it.
	requireOK(t, run("buckets", "edit", "images", "--versioning"))
	requireShards(t, svc, []string{"c", "d"}, "a", "b")
	refused([]string{"buckets", "edit", "images", "--replicate-to", "a", "--yes"}, "has a placement")
	refused([]string{"buckets", "edit", "images", "--replicate-to", "", "--yes"}, "has a placement")

	refused(placementCommand("remove"), "--yes", "placement is removed")
	requireOK(t, run(placementCommand("remove", "--yes")...))
	if got := cliBucket(t, svc); got.Placement != nil || !slices.Equal(got.ReplicationProviderIDs, []string{"c", "d"}) {
		t.Fatalf("removed = %+v", got)
	}

	// Replacing legacy targets with a placement that has fewer.
	refused(placementCommand("set", "--shards", "a,b", "--replicate-to", "c"), "--yes", "replication to d stops")
	requireOK(t, run(placementCommand("set", "--shards", "a,b", "--replicate-to", "c", "--yes")...))
	requireShards(t, svc, []string{"c"}, "a", "b")
}

func TestDeletingAProviderOfAPlacementIsRefused(t *testing.T) {
	svc := newPlacementAdmin(t)
	requireOK(t, runCLI(t, "", placementCommand("set", "--shards", "a,b", "--replicate-to", "c")...))
	for _, id := range []string{"b", "c"} {
		requireFailure(t, runCLI(t, "", "providers", "delete", id, "--yes"), `placement of bucket(s) \"images\"`)
		requireOK(t, runCLI(t, "", "providers", "abandon-cleanups", id, "--yes"))
		requireFailure(t, runCLI(t, "", "providers", "delete", id, "--yes"), "409")
		if _, err := svc.Store.GetProvider(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	requireOK(t, runCLI(t, "", placementCommand("remove", "--yes")...))
	requireOK(t, runCLI(t, "", "providers", "delete", "b", "--yes"))
}

func TestPlacementChangesAreConditionalOnWhatTheCLIRead(t *testing.T) {
	current := `{"bucket":"images","placement":{"strategy":"rendezvous","shards":[{"provider":"a","weight":1}]},"replication_provider_ids":["z"]}`
	fake := newFakeAdmin(t, map[string]fakeResponse{
		"GET /admin/api/buckets/images/placement": {200, current},
		"PUT /admin/api/buckets/images/placement": {200, current},
	})
	requireOK(t, runCLI(t, "", placementCommand("remove", "--yes")...))
	requireOK(t, runCLI(t, "", placementCommand("set", "--shards", "b", "--yes")...))
	var bodies []string
	for _, request := range fake.mutations() {
		bodies = append(bodies, string(request.Body))
	}
	want := []string{
		`{"expected":{"strategy":"rendezvous","shards":[{"provider":"a","weight":1}]},"expected_replication_provider_ids":["z"],"placement":null}`,
		`{"expected":{"strategy":"rendezvous","shards":[{"provider":"a","weight":1}]},"expected_replication_provider_ids":["z"],"placement":{"strategy":"rendezvous","shards":[{"provider":"b","weight":1}]}}`,
	}
	if !slices.Equal(bodies, want) {
		t.Fatalf("bodies = %v", bodies)
	}
}

func TestApplyNamesPlacementRisks(t *testing.T) {
	svc := newPlacementAdmin(t)
	apply := func(declaration string, args ...string) cliResult {
		return runCLI(t, "", append([]string{"apply", writeTestFile(t, "config.yaml", "buckets:\n  - "+declaration+"\n")}, args...)...)
	}
	paired := "{name: images, placement: {shards: [{provider: a}, {provider: b}], replicas: [{from: [a], to: [c]}, {from: [b], to: [d]}]}}"
	requireOK(t, apply(paired))
	requireShards(t, svc, []string{"c", "d"}, "a", "b")
	requireOK(t, apply(paired))
	// An omitted placement is kept, so it loses nothing.
	requireOK(t, apply("{name: images}"))
	requireShards(t, svc, []string{"c", "d"}, "a", "b")

	weaker := "{name: images, placement: {shards: [{provider: a}], replicas: [{to: [c]}]}}"
	result := apply(weaker)
	for _, want := range []string{"--yes", `shard "b" is removed`, "replication to d stops"} {
		requireFailure(t, result, want)
	}
	requireShards(t, svc, []string{"c", "d"}, "a", "b")
	// --yes confirms losses; it does not override a contradiction.
	requireFailure(t, apply("{name: images, replication_provider_ids: []}", "--yes"), "has a placement")
	requireOK(t, apply(weaker, "--yes"))
	requireShards(t, svc, []string{"c"}, "a")
}
