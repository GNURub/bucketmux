package admin

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func (api protectionAPI) plan(body payload) string {
	api.t.Helper()
	response := api.call(http.MethodPost, "/admin/api/declarative/plan", body, http.StatusOK)
	losses, ok := response["losses"].([]any)
	if !ok {
		api.t.Fatalf("plan response=%v", response)
	}
	raw, err := json.Marshal(losses)
	if err != nil {
		api.t.Fatal(err)
	}
	if len(losses) == 0 {
		return ""
	}
	return strings.ReplaceAll(string(raw), `\"`, `"`)
}

func requireLosses(t *testing.T, got string, wants ...string) {
	t.Helper()
	if len(wants) == 0 && got != "" {
		t.Fatalf("losses=%s, want none", got)
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("losses miss %q: %s", want, got)
		}
	}
}

func merged(base payload, extra payload) payload {
	out := payload{}
	for _, source := range []payload{base, extra} {
		for key, value := range source {
			if value == nil {
				delete(out, key)
				continue
			}
			out[key] = value
		}
	}
	return out
}

func TestDeclarativePlanNamesEveryProviderLoss(t *testing.T) {
	const secret = "plan-secret-sentinel"
	api := newProtectionAPI(t)
	stored, err := api.handler.svc.Store.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	// The reported case: a partial entry that applying would accept.
	got := api.plan(payload{"providers": []any{payload{"id": "local-test", "kind": "local", "bucket": "images"}}})
	requireLosses(t, got, "local-test", "disabled", "name", "capacity", "priority", `setting "path" is removed`)

	equal := payload{"id": "local-test", "name": "Local test", "kind": "local", "bucket": "images", "capacity_bytes": stored.CapacityBytes, "priority": 1, "enabled": true, "settings": stored.Settings}
	requireLosses(t, api.plan(payload{"providers": []any{equal}}))

	if err := api.handler.svc.UpsertProviderFromAdmin(t.Context(), stored, secret); err != nil {
		t.Fatal(err)
	}
	requireLosses(t, api.plan(payload{"providers": []any{equal}}))
	requireLosses(t, api.plan(payload{"providers": []any{merged(equal, payload{"secret_key": secret})}}))
	got = api.plan(payload{"providers": []any{merged(equal, payload{"secret_key": secret + "-new", "settings": payload{"path": "/elsewhere/private"}, "access_key": "AK", "endpoint": "http://x.invalid"})}})
	requireLosses(t, got, "secret key is replaced", `setting "path" changes`)
	for _, hidden := range []string{secret, "/elsewhere/private"} {
		if strings.Contains(got, hidden) {
			t.Errorf("the plan echoes %q: %s", hidden, got)
		}
	}
	requireLosses(t, api.plan(payload{"providers": []any{equal, equal}}), "declared more than once")
	requireLosses(t, api.plan(payload{"providers": []any{payload{"id": "new", "kind": "local", "bucket": "b"}}}))
	after, err := api.handler.svc.Store.GetProvider(t.Context(), "local-test")
	if err != nil || !after.Enabled || after.Name != "Local test" {
		t.Fatalf("the plan changed state: %+v err=%v", after, err)
	}
	api.call(http.MethodPost, "/admin/api/declarative/plan", payload{"providers": []any{payload{"id": "x"}}}, http.StatusBadRequest)
}

func TestDeclarativePlanNamesEveryHookLoss(t *testing.T) {
	const secret = "plan-header-sentinel"
	api := newProtectionAPI(t)
	hook := payload{"id": "h1", "name": "Notify", "url": "https://hooks.invalid/a", "method": "PUT", "events": []string{"object.created", "object.deleted"}, "headers": payload{"Authorization": secret, "X-Env": "prod"}, "enabled": true}
	api.call(http.MethodPost, "/admin/api/hooks", hook, http.StatusCreated)
	requireLosses(t, api.plan(payload{"hooks": []any{hook}}))
	requireLosses(t, api.plan(payload{"hooks": []any{merged(hook, payload{"headers": nil, "method": "put"})}}))
	got := api.plan(payload{"hooks": []any{payload{"id": "h1", "url": "https://hooks.invalid/a"}}})
	requireLosses(t, got, "disabled", "name", "method", "object.deleted")
	got = api.plan(payload{"hooks": []any{merged(hook, payload{"url": "https://hooks.invalid/b", "headers": payload{"Authorization": secret + "-new"}})}})
	requireLosses(t, got, "url", `header "Authorization" is replaced`, `header "X-Env" is removed`)
	if strings.Contains(got, secret) {
		t.Errorf("the plan echoes a header value: %s", got)
	}
	requireLosses(t, api.plan(payload{"hooks": []any{payload{"id": "new", "url": "https://hooks.invalid/n"}}}))
}

func TestDeclarativePlanNamesEveryPluginLoss(t *testing.T) {
	api := newProtectionAPI(t)
	plugin := payload{"id": "w1", "name": "W", "description": "does", "module_base64": minimalWASM, "enabled": true, "key_prefix": "in/", "config": payload{"mode": "plan-config-sentinel"}, "max_attempts": 7, "operation_policy": payload{"allowed_operations": []string{"tags.patch"}}}
	api.call(http.MethodPost, "/admin/api/wasm-plugins", plugin, http.StatusCreated)
	requireLosses(t, api.plan(payload{"wasm_plugins": []any{plugin}}))
	got := api.plan(payload{"wasm_plugins": []any{payload{"id": "w1", "name": "W", "module_base64": minimalWASM}}})
	requireLosses(t, got, "disabled", "description", "key prefix", `config "mode" is removed`, "operation policy", "max attempts")
	if strings.Contains(got, "plan-config-sentinel") {
		t.Errorf("the plan echoes a config value: %s", got)
	}
}

func TestDeclarativePlanNamesBucketRisks(t *testing.T) {
	api := newProtectionAPI(t)
	if err := api.handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "bin", TrashEnabled: true, TrashRetentionDays: 30}); err != nil {
		t.Fatal(err)
	}
	// The server defaults an omitted trash retention to 30 days.
	requireLosses(t, api.plan(payload{"buckets": []any{payload{"name": "bin", "trash_enabled": true}}}))
	requireLosses(t, api.plan(payload{"buckets": []any{payload{"name": "bin"}}}), "trash is disabled")
	rule := payload{"id": "all", "expire_after_days": 1, "enabled": true}
	requireLosses(t, api.plan(payload{"buckets": []any{payload{"name": "fresh", "lifecycle_rules": []any{rule}}}}), `lifecycle rule "all"`, "the whole bucket")
	requireLosses(t, api.plan(payload{"buckets": []any{payload{"name": "fresh", "lifecycle_rules": []any{merged(rule, payload{"enabled": false})}}}}))
	requireLosses(t, api.plan(payload{"buckets": []any{payload{"name": "worm", "versioning_enabled": true, "object_lock_enabled": true, "default_retention_mode": "COMPLIANCE", "default_retention_days": 5}}}), "COMPLIANCE")
}

func TestDeclarativePlanNamesAddedPluginConfig(t *testing.T) {
	api := newProtectionAPI(t)
	plugin := payload{"id": "w1", "name": "W", "module_base64": minimalWASM, "config": payload{"mode": "a"}}
	api.call(http.MethodPost, "/admin/api/wasm-plugins", plugin, http.StatusCreated)
	got := api.plan(payload{"wasm_plugins": []any{merged(plugin, payload{"config": payload{"mode": "a", "target": "plan-added-sentinel"}})}})
	requireLosses(t, got, `config "target" is added`)
	if strings.Contains(got, "plan-added-sentinel") {
		t.Errorf("the plan echoes a config value: %s", got)
	}
}
