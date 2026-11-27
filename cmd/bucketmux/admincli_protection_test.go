package main

import "testing"

const guardedBuckets = `[{"name":"images","versioning_enabled":true,"trash_enabled":true,"trash_retention_days":30,"object_lock_enabled":true,"default_retention_mode":"COMPLIANCE","default_retention_days":90,"replication_enabled":true,"replication_provider_ids":["a","b"],"lifecycle_rules":[{"id":"expire-tmp","prefix":"tmp/","expire_after_days":7,"enabled":true}]}]`

func TestWeakeningProtectionNeedsYesAndNamesTheLoss(t *testing.T) {
	routes := func() map[string]fakeResponse {
		return map[string]fakeResponse{
			"GET /admin/api/buckets":  {200, guardedBuckets},
			"POST /admin/api/buckets": {201, `{"name":"ok"}`},
		}
	}
	for name, tt := range map[string]struct {
		args  []string
		wants []string
	}{
		"edit clears default retention":    {args: []string{"buckets", "edit", "images", "--retention-mode", "", "--retention-days", "0"}, wants: []string{"default retention", "COMPLIANCE 90 days"}},
		"edit shortens default retention":  {args: []string{"buckets", "edit", "images", "--retention-days", "10"}, wants: []string{"default retention"}},
		"edit weakens the mode":            {args: []string{"buckets", "edit", "images", "--retention-mode", "GOVERNANCE"}, wants: []string{"default retention"}},
		"edit shortens trash retention":    {args: []string{"buckets", "edit", "images", "--trash-retention-days", "1"}, wants: []string{"trash retention"}},
		"edit disables replication":        {args: []string{"buckets", "edit", "images", "--replicate-to", ""}, wants: []string{"replication to a, b"}},
		"edit drops one replica":           {args: []string{"buckets", "edit", "images", "--replicate-to", "a"}, wants: []string{"replication to b"}},
		"edit lengthens default retention": {args: []string{"buckets", "edit", "images", "--retention-days", "365"}, wants: []string{"COMPLIANCE", "irreversible"}},
		"edit adds a replica":              {args: []string{"buckets", "edit", "images", "--replicate-to", "a,b,c"}},
	} {
		t.Run(name, func(t *testing.T) {
			run := func(extra ...string) (*fakeAdmin, cliResult) {
				fake := newFakeAdmin(t, routes())
				return fake, runCLI(t, "", append(append([]string{}, tt.args...), extra...)...)
			}
			fake, result := run()
			if len(tt.wants) == 0 {
				requireOK(t, result)
				if len(fake.mutations()) != 1 {
					t.Fatalf("mutations=%+v", fake.mutations())
				}
				return
			}
			requireFailure(t, result, "--yes")
			for _, want := range tt.wants {
				requireFailure(t, result, want)
			}
			if len(fake.mutations()) != 0 {
				t.Fatalf("unexpected mutations: %+v", fake.mutations())
			}
			confirmed, result := run("--yes")
			requireOK(t, result)
			if len(confirmed.mutations()) != 1 {
				t.Fatalf("mutations=%+v", confirmed.mutations())
			}
		})
	}
}
