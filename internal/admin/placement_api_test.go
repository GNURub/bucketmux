package admin

import (
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

const placementPath = "/admin/api/buckets/placed/placement"

// newPlacementAPI adds four local providers, a to d, and the bucket "placed".
func newPlacementAPI(t *testing.T) protectionAPI {
	t.Helper()
	api := newProtectionAPI(t)
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := api.handler.svc.Store.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "storage", Enabled: true, Settings: map[string]string{"path": "providers/" + id}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "placed", ReplicationProviderIDs: []string{"d"}}); err != nil {
		t.Fatal(err)
	}
	return api
}

func (api protectionAPI) bucket(name string) domain.Bucket {
	api.t.Helper()
	bucket, err := api.handler.svc.Store.GetBucket(api.t.Context(), name)
	if err != nil {
		api.t.Fatal(err)
	}
	return bucket
}

func pairedBody() map[string]any {
	return map[string]any{
		"shards":   []any{map[string]any{"provider": "a", "weight": 2}, map[string]any{"provider": "b"}},
		"replicas": []any{map[string]any{"from": []string{"a"}, "to": []string{"c"}}, map[string]any{"from": []string{"b"}, "to": []string{"d"}}},
	}
}

func TestBucketPlacementAPI(t *testing.T) {
	api := newPlacementAPI(t)
	empty := api.call(http.MethodGet, placementPath, nil, http.StatusOK)
	if empty["placement"] != nil || empty["routing_enforced"] != false || len(empty["copies"].([]any)) != 0 || len(empty["warnings"].([]any)) != 0 {
		t.Fatalf("empty = %v", empty)
	}
	api.call(http.MethodGet, "/admin/api/buckets/absent/placement", nil, http.StatusNotFound)
	api.call(http.MethodPut, "/admin/api/buckets/absent/placement", map[string]any{"placement": pairedBody()}, http.StatusNotFound)
	api.call(http.MethodPost, placementPath, map[string]any{"placement": pairedBody()}, http.StatusMethodNotAllowed)

	// A body that does not say what to store changes nothing.
	for _, body := range []any{
		map[string]any{},
		map[string]any{"expected": nil},
		map[string]any{"placment": nil},
		map[string]any{"placement": map[string]any{"shards": []any{map[string]any{"provider": "a"}}, "replica": []any{}}},
		map[string]any{"placement": map[string]any{"shards": []any{}}},
		map[string]any{"placement": map[string]any{"shards": []any{map[string]any{"provider": "nowhere"}}}},
	} {
		api.call(http.MethodPut, placementPath, body, http.StatusBadRequest)
	}
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody()}, http.StatusForbidden, "Origin", "https://evil.example")
	api.call(http.MethodDelete, placementPath, nil, http.StatusForbidden, "Sec-Fetch-Site", "cross-site")
	api.requireAudit(domain.AuditActionBucketPlacementSet, 0)

	// Compare-and-swap on the placement and on the targets that were read.
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody(), "expected": pairedBody()}, http.StatusConflict)
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody(), "expected": nil, "expected_replication_provider_ids": []string{"c"}}, http.StatusConflict)
	saved := api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody(), "expected": nil, "expected_replication_provider_ids": []string{"d"}}, http.StatusOK)
	if saved["routing_enforced"] != true || strings.Contains(strings.Join(stringsOf(saved["warnings"]), "\n"), "not implemented") {
		t.Fatalf("saved = %v", saved)
	}
	copies := saved["copies"].([]any)
	if first := copies[0].(map[string]any); len(copies) != 2 || first["shard"] != "a" || first["copies"] != float64(2) || first["weight"] != float64(2) {
		t.Fatalf("copies = %v", copies)
	}
	if got := api.bucket("placed"); got.Placement == nil || !slices.Equal(got.ReplicationProviderIDs, []string{"c", "d"}) {
		t.Fatalf("stored = %+v", got)
	}
	api.requireAudit(domain.AuditActionBucketPlacementSet, 1)
	api.call(http.MethodPut, placementPath, map[string]any{"placement": nil, "expected": nil}, http.StatusConflict)

	// An explicit null removes it, and so does DELETE.
	removed := api.call(http.MethodPut, placementPath, map[string]any{"placement": nil, "expected": saved["placement"]}, http.StatusOK)
	if removed["placement"] != nil || !slices.Equal(stringsOf(removed["replication_provider_ids"]), []string{"c", "d"}) {
		t.Fatalf("removed = %v", removed)
	}
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody()}, http.StatusOK)
	api.call(http.MethodDelete, placementPath, nil, http.StatusOK)
	if api.bucket("placed").Placement != nil {
		t.Fatal("DELETE kept the placement")
	}
	api.requireAudit(domain.AuditActionBucketPlacementSet, 4)

	spec := api.call(http.MethodGet, "/admin/api/openapi.json", nil, http.StatusOK)
	operations, ok := spec["paths"].(map[string]any)["/admin/api/buckets/{name}/placement"].(map[string]any)
	if !ok || operations["get"] == nil || operations["put"] == nil || operations["delete"] == nil {
		t.Fatalf("openapi = %v", operations)
	}
}

func stringsOf(value any) []string {
	var out []string
	list, _ := value.([]any)
	for _, item := range list {
		text, _ := item.(string)
		out = append(out, text)
	}
	return out
}

// Every other bucket writer of the admin handler keeps a stored placement.
func TestAdminBucketWritersKeepThePlacement(t *testing.T) {
	api := newPlacementAPI(t)
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody()}, http.StatusOK)
	want := api.bucket("placed").Placement
	require := func(step string) {
		t.Helper()
		got := api.bucket("placed")
		if !got.Placement.Equal(want) || !slices.Equal(got.ReplicationProviderIDs, []string{"c", "d"}) {
			t.Fatalf("%s: placement=%+v targets=%v", step, got.Placement, got.ReplicationProviderIDs)
		}
	}

	var listed []domain.Bucket
	response := adminRequestFor(api.handler, http.MethodGet, "/admin/api/buckets", "")
	if err := json.Unmarshal(response.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(listed, func(b domain.Bucket) bool { return b.Name == "placed" })
	if i < 0 || !listed[i].Placement.Equal(want) {
		t.Fatalf("the bucket list does not carry the placement: %+v", listed)
	}

	// A client that knows nothing about placements.
	created := api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "placed", "versioning_enabled": true}, http.StatusCreated)
	require("upsert without placement")
	if created["placement"] == nil || !slices.Equal(stringsOf(created["replication_provider_ids"]), []string{"c", "d"}) {
		t.Fatalf("the response must show what was stored: %v", created)
	}
	api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "placed", "placement": nil, "replication_provider_ids": []string{"c", "d"}}, http.StatusCreated)
	require("upsert with null placement")
	for _, targets := range [][]string{{}, {"c"}} {
		api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "placed", "replication_provider_ids": targets}, http.StatusBadRequest)
		require("legacy upsert")
	}
	api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "fresh", "placement": pairedBody(), "replication_provider_ids": []string{"a"}}, http.StatusBadRequest)
	fresh := api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "fresh", "placement": pairedBody()}, http.StatusCreated)
	if !slices.Equal(stringsOf(fresh["replication_provider_ids"]), []string{"c", "d"}) || !api.bucket("fresh").Placement.Equal(want) {
		t.Fatalf("fresh = %v", fresh)
	}

	// Declarative plan and apply.
	declared := map[string]any{"buckets": []any{map[string]any{"name": "placed", "versioning_enabled": true}}}
	if plan := api.call(http.MethodPost, "/admin/api/declarative/plan", declared, http.StatusOK); len(plan["losses"].([]any)) != 0 {
		t.Fatalf("plan = %v", plan)
	}
	api.call(http.MethodPost, "/admin/api/declarative/apply", declared, http.StatusOK)
	require("declarative apply without placement")
	contradiction := map[string]any{"buckets": []any{map[string]any{"name": "placed", "versioning_enabled": true, "replication_provider_ids": []string{"a"}}}}
	if refused := api.call(http.MethodPost, "/admin/api/declarative/plan", contradiction, http.StatusBadRequest); !strings.Contains(refused["detail"].(string), "placement") {
		t.Fatalf("plan = %v", refused)
	}
	api.call(http.MethodPost, "/admin/api/declarative/apply", contradiction, http.StatusBadRequest)
	require("declarative apply of legacy targets")
	weaker := map[string]any{"buckets": []any{map[string]any{"name": "placed", "versioning_enabled": true, "placement": map[string]any{"shards": []any{map[string]any{"provider": "a"}}}}}}
	plan := api.call(http.MethodPost, "/admin/api/declarative/plan", weaker, http.StatusOK)
	report := strings.Join(stringsOf(plan["losses"]), "\n")
	for _, loss := range []string{`shard "b" is removed`, `primary is "a" are no longer copied to c`, "replication to c, d stops"} {
		if !strings.Contains(report, loss) {
			t.Fatalf("plan = %q, want %q", report, loss)
		}
	}
	require("plan")

	// The form of the admin UI, which has no field for a placement.
	for _, form := range []url.Values{
		{"name": {"placed"}, "versioning_enabled": {"on"}},
		{"name": {"placed"}, "versioning_enabled": {"on"}, "replication_provider_ids": {"d", "c"}},
	} {
		if response := postBucketForm(t, api.handler, form); response.Code != http.StatusSeeOther {
			t.Fatalf("form: %d %s", response.Code, response.Body.String())
		}
		require("form")
	}
	if response := postBucketForm(t, api.handler, url.Values{"name": {"placed"}, "replication_provider_ids": {"a"}}); response.Code == http.StatusSeeOther || !strings.Contains(response.Body.String(), "has a placement") {
		t.Fatalf("form with other targets: %d", response.Code)
	}
	require("refused form")

	api.call(http.MethodPut, "/admin/api/buckets/placed/lifecycle", map[string]any{"rules": []domain.LifecycleRule{}}, http.StatusOK)
	require("lifecycle")
}

// The page says why a plan recommends nothing, and when advised moves would
// leave the shards of a bucket.
func TestAdminPageShowsWhatThePlacementLimits(t *testing.T) {
	api := newPlacementAPI(t)
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody()}, http.StatusOK)
	if _, err := api.handler.svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "placed", Key: "k", Size: 1}, strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	// Both shards cost alike, so only a provider outside them is cheaper.
	for _, id := range []string{"a", "b"} {
		account, err := api.handler.svc.Store.GetProvider(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		account.Settings["cost_per_gb_month"] = "5"
		if err := api.handler.svc.Store.UpsertProvider(t.Context(), account); err != nil {
			t.Fatal(err)
		}
	}
	page := adminRequestFor(api.handler, http.MethodGet, "/admin", "").Body.String()
	for _, want := range []string{"not a shard of the placement of placed", "payload.note"} {
		if !strings.Contains(page, want) {
			t.Errorf("the page does not contain %q", want)
		}
	}
}

// Without a placement the API stores what it did before.
func TestBucketUpsertWithoutPlacementStoresAnEmptyTargetList(t *testing.T) {
	api := newPlacementAPI(t)
	response := api.call(http.MethodPost, "/admin/api/buckets", map[string]any{"name": "placed"}, http.StatusCreated)
	if got := api.bucket("placed"); got.Placement != nil || got.ReplicationProviderIDs == nil || len(got.ReplicationProviderIDs) != 0 || got.ReplicationEnabled {
		t.Fatalf("stored = %+v", got)
	}
	if list, ok := response["replication_provider_ids"].([]any); !ok || len(list) != 0 {
		t.Fatalf("response = %v", response)
	}
	if _, present := response["placement"]; present {
		t.Fatalf("response = %v", response)
	}
}
