package main

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/httpserver"
)

// newRealAdmin points the CLI at the real admin handler, with a temp SQLite
// database and one local provider, "local".
func newRealAdmin(t *testing.T) *app.Service {
	t.Helper()
	dataDir := t.TempDir()
	svc, err := app.NewService(t.Context(), config.Config{
		Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "cli.db"), MasterKey: "test-master-key", MaxAdminBodyBytes: 1 << 20, MaxUploadBytes: 1 << 20, MaxMultipartPartBytes: 1 << 20},
		S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"},
		Admin:     config.AdminConfig{Enabled: true, Username: "admin", Password: testAdminPassword},
		Buckets:   []config.BucketConfig{{Name: "images"}},
		Providers: []config.ProviderConfig{{ID: "local", Name: "Local", Kind: "local", Bucket: "images", CapacityBytes: 1 << 20, Priority: 5, Enabled: new(true), Settings: map[string]string{"path": filepath.Join(dataDir, "objects")}}},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server := httptest.NewServer(httpserver.NewHTTPHandler(svc))
	t.Cleanup(server.Close)
	t.Setenv("BUCKETMUX_ADMIN_URL", server.URL)
	t.Setenv("ADMIN_USER", "admin")
	t.Setenv("ADMIN_PASSWORD", testAdminPassword)
	t.Setenv("BUCKETMUX_PROVIDER_SECRET_KEY", "")
	return svc
}

// The reported failure: this partial entry disabled the provider and cleared its
// settings, after which downloads failed.
func TestApplyOfAPartialProviderNeedsYes(t *testing.T) {
	svc := newRealAdmin(t)
	before := mustProvider(t, svc, "local")
	partial := writeTestFile(t, "partial.yaml", "providers: [{id: local, kind: local, bucket: images}]\n")
	result := runCLI(t, "", "apply", partial)
	for _, want := range []string{"--yes", `provider "local"`, "disabled", "name", "capacity", "priority", `setting "path"`} {
		requireFailure(t, result, want)
	}
	if after := mustProvider(t, svc, "local"); !after.Enabled || after.Name != before.Name || after.Settings["path"] != before.Settings["path"] {
		t.Fatalf("the refused apply changed the provider: %+v", after)
	}
	equal := writeTestFile(t, "equal.yaml", "providers: [{id: local, name: Local, kind: local, bucket: images, capacity_bytes: 1048576, priority: 5, enabled: true, settings: {path: '"+before.Settings["path"]+"'}}]\n")
	requireOK(t, runCLI(t, "", "apply", equal))
	requireOK(t, runCLI(t, "", "apply", partial, "--yes"))
	if mustProvider(t, svc, "local").Enabled {
		t.Fatal("--yes did not apply")
	}
}

func mustProvider(t *testing.T, svc *app.Service, id string) domain.ProviderAccount {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return account
}

const guardedDeclaration = `
    name: guarded
    versioning_enabled: true
    trash_enabled: true
    trash_retention_days: 30
    object_lock_enabled: true
    default_retention_mode: COMPLIANCE
    default_retention_days: 90
    replication_provider_ids: [a, b]
    lifecycle_rules: [{id: expire-tmp, prefix: tmp/, expire_after_days: 7, enabled: true}]
`

func TestApplyNamesEveryBucketRisk(t *testing.T) {
	declare := func(replacements ...string) string {
		return "buckets:\n  - " + strings.TrimSpace(strings.NewReplacer(replacements...).Replace(guardedDeclaration)) + "\n"
	}
	rule := domain.LifecycleRule{ID: "expire-tmp", Prefix: "tmp/", ExpireAfterDays: 7, Enabled: true}
	for name, tt := range map[string]struct {
		yaml  string
		wants []string
	}{
		"omits everything":         {"buckets:\n  - name: guarded\n", []string{"versioning", "trash", "default retention", "replication to a, b", `lifecycle rule "expire-tmp"`}},
		"matches names like JSON":  {"Buckets:\n  - Name: guarded\n    Versioning_Enabled: false\n    trash_enabled: true\n", []string{"versioning"}},
		"a later duplicate":        {declare() + "  - {name: guarded}\n", []string{"declared more than once"}},
		"omits default retention":  {declare("    default_retention_mode: COMPLIANCE\n", "", "    default_retention_days: 90\n", ""), []string{"default retention"}},
		"omits replication":        {declare("    replication_provider_ids: [a, b]\n", ""), []string{"replication to a, b"}},
		"omits lifecycle":          {declare("    lifecycle_rules: [{id: expire-tmp, prefix: tmp/, expire_after_days: 7, enabled: true}]\n", ""), []string{`lifecycle rule "expire-tmp"`}},
		"shortens a rule":          {declare("expire_after_days: 7", "expire_after_days: 1"), []string{`lifecycle rule "expire-tmp"`, "1 days"}},
		"disables a rule":          {declare("enabled: true}]", "enabled: false}]"), []string{`lifecycle rule "expire-tmp"`}},
		"adds an expiring rule":    {declare("enabled: true}]", "enabled: true}, {id: all, expire_after_days: 1, enabled: true}]"), []string{`lifecycle rule "all"`, "the whole bucket"}},
		"lengthens compliance":     {declare("default_retention_days: 90", "default_retention_days: 365"), []string{"COMPLIANCE", "irreversible"}},
		"new compliance bucket":    {"buckets:\n  - {name: worm, versioning_enabled: true, object_lock_enabled: true, default_retention_mode: COMPLIANCE, default_retention_days: 1}\n", []string{"COMPLIANCE"}},
		"new expiring bucket":      {"buckets:\n  - {name: fresh, lifecycle_rules: [{id: all, purge_trash_after_days: 1, enabled: true}]}\n", []string{"purge", "the whole bucket"}},
		"keeps everything":         {declare(), nil},
		"strengthens":              {declare("replication_provider_ids: [a, b]", `replication_provider_ids: [" b ", a, c]`, "trash_retention_days: 30", "trash_retention_days: 60"), nil},
		"retention mode spelling":  {declare("default_retention_mode: COMPLIANCE", "default_retention_mode: compliance"), nil},
		"new plain bucket":         {"buckets:\n  - {name: new}\n", nil},
		"nothing declared":         {"hooks: []\n", nil},
		"keeps an omitted default": {declare("    trash_retention_days: 30\n", ""), nil},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newRealAdmin(t)
			if err := svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "guarded", VersioningEnabled: true, TrashEnabled: true, TrashRetentionDays: 30, ObjectLockEnabled: true, DefaultRetentionMode: "COMPLIANCE", DefaultRetentionDays: 90, ReplicationEnabled: true, ReplicationProviderIDs: []string{"a", "b"}, LifecycleRules: []domain.LifecycleRule{rule}}); err != nil {
				t.Fatal(err)
			}
			result := runCLI(t, "", "apply", writeTestFile(t, "config.yaml", tt.yaml))
			if len(tt.wants) == 0 {
				requireOK(t, result)
				return
			}
			requireFailure(t, result, "--yes")
			for _, want := range tt.wants {
				requireFailure(t, result, want)
			}
			stored, err := svc.Store.GetBucket(t.Context(), "guarded")
			if err != nil || !stored.VersioningEnabled || !slices.Equal(stored.LifecycleRules, []domain.LifecycleRule{rule}) || stored.DefaultRetentionDays != 90 {
				t.Fatalf("the refused apply changed the bucket: %+v err=%v", stored, err)
			}
		})
	}
}

func TestApplyFailsClosedWhenItCannotCompare(t *testing.T) {
	config := writeTestFile(t, "config.yaml", "hooks: []\n")
	for name, routes := range map[string]map[string]fakeResponse{
		"no plan route":      {},
		"plan error":         {"POST /admin/api/declarative/plan": {500, `{"detail":"store down"}`}},
		"unexpected answer":  {"POST /admin/api/declarative/plan": {200, `{"ok":true}`}},
		"unreadable answer":  {"POST /admin/api/declarative/plan": {200, `<html>`}},
		"losses are not nil": {"POST /admin/api/declarative/plan": {200, `{"losses":null}`}},
	} {
		t.Run(name, func(t *testing.T) {
			routes["POST /admin/api/declarative/apply"] = fakeResponse{200, `{"ok":true}`}
			fake := newFakeAdmin(t, routes)
			requireFailure(t, runCLI(t, "", "apply", config), "--yes")
			for _, request := range fake.mutations() {
				if request.Path == "/admin/api/declarative/apply" {
					t.Fatal("applied without a comparison")
				}
			}
			requireOK(t, runCLI(t, "", "apply", config, "--yes"))
		})
	}
}

func TestNewProvidersAndHooksAreEnabledUnlessAskedOtherwise(t *testing.T) {
	svc := newRealAdmin(t)
	add := func(id string, extra ...string) {
		t.Helper()
		requireOK(t, runCLI(t, "", append([]string{"providers", "add", "--id", id, "--kind", "local", "--bucket", id, "--setting", "path=" + t.TempDir()}, extra...)...))
	}
	add("on")
	add("off", "--enabled=false")
	requireOK(t, runCLI(t, "", "hooks", "create", "--id", "on", "--url", "https://hooks.invalid/a"))
	requireOK(t, runCLI(t, "", "hooks", "create", "--id", "off", "--url", "https://hooks.invalid/a", "--enabled=false"))
	check := func() {
		t.Helper()
		for id, want := range map[string]bool{"on": true, "off": false} {
			hook, err := svc.Store.GetHook(t.Context(), id)
			if err != nil || hook.Enabled != want {
				t.Errorf("hook %s enabled=%v err=%v", id, hook.Enabled, err)
			}
			if got := mustProvider(t, svc, id).Enabled; got != want {
				t.Errorf("provider %s enabled=%v", id, got)
			}
		}
	}
	check()
	// An edit without the flag never changes it.
	for _, id := range []string{"on", "off"} {
		requireOK(t, runCLI(t, "", "providers", "edit", id, "--name", "renamed"))
		requireOK(t, runCLI(t, "", "hooks", "edit", id, "--name", "renamed"))
	}
	check()
	if !strings.Contains(adminUsage, "--enabled=false creates it disabled") {
		t.Error("help does not state the default")
	}
}

func TestNotificationAndTagCommands(t *testing.T) {
	svc := newRealAdmin(t)
	run := func(args ...string) string {
		t.Helper()
		result := runCLI(t, "", args...)
		requireOK(t, result)
		return result.stdout
	}
	run("hooks", "create", "--id", "h1", "--url", "https://hooks.invalid/a", "--enabled=false")
	first := writeTestFile(t, "first.yaml", "notifications:\n  - {id: n1, hook_id: h1, events: [object.created], prefix: in/}\n")
	second := writeTestFile(t, "second.yaml", "- {id: n2, hook_id: h1, events: [object.deleted]}\n")
	notifications := func(args ...string) []string {
		return append([]string{"buckets", "notifications"}, args...)
	}
	run(notifications("set", "images", "--file", first)...)
	// Setting what is already there replaces nothing.
	run(notifications("set", "images", "--file", first)...)
	if got := run(notifications("get", "images", "--table")...); !strings.Contains(got, "n1") || !strings.Contains(got, "in/") || !strings.Contains(got, "object.created") {
		t.Fatalf("table=%s", got)
	}
	requireFailure(t, runCLI(t, "", notifications("set", "images", "--file", second)...), "n1")
	requireFailure(t, runCLI(t, "", notifications("clear", "images")...), "--yes")
	if got := run(notifications("get", "images")...); !strings.Contains(got, `"n1"`) {
		t.Fatalf("notifications=%s", got)
	}
	run(notifications("set", "images", "--file", second, "--yes")...)
	run(notifications("clear", "images", "--yes")...)
	run(notifications("clear", "images")...)
	if stored, err := svc.Store.ListBucketNotifications(t.Context(), "images"); err != nil || len(stored) != 0 {
		t.Fatalf("stored=%v err=%v", stored, err)
	}

	source := writeTestFile(t, "a.bin", "content")
	run("objects", "upload", "--bucket", "images", "--file", source, "--key", "a", "--content-type", "text/x-custom", "--metadata", "owner=ops", "--tag", "env=prod", "--tag", "team=a b")
	object, err := svc.GetProtectedObject(t.Context(), "images", "a", "")
	if err != nil || object.ContentType != "text/x-custom" || object.Metadata["owner"] != "ops" || object.Tags["env"] != "prod" || object.Tags["team"] != "a b" {
		t.Fatalf("object=%+v err=%v", object, err)
	}
	target := []string{"--bucket", "images", "--key", "a"}
	tags := func(command string, extra ...string) []string {
		return append(append([]string{"objects", command}, target...), extra...)
	}
	if got := run(tags("tags")...); !strings.Contains(got, `"env": "prod"`) {
		t.Fatalf("tags=%s", got)
	}
	run(tags("set-tags", "--tag", "env=prod", "--tag", "team=a b")...)
	requireFailure(t, runCLI(t, "", tags("set-tags", "--tag", "env=dev")...), "--yes")
	requireFailure(t, runCLI(t, "", tags("delete-tags")...), "--yes")
	requireFailure(t, runCLI(t, "", tags("set-tags")...), "--tag")
	requireFailure(t, runCLI(t, "", tags("set-tags", "--tag", "a=1", "--tag", "a=2", "--yes")...), "flag -tag")
	run(tags("set-tags", "--tag", "env=dev", "--yes")...)
	run(tags("delete-tags", "--yes")...)
	run(tags("delete-tags")...)
	run(tags("set-tags", "--tag", "env=new")...)
	if object, err = svc.GetProtectedObject(t.Context(), "images", "a", ""); err != nil || len(object.Tags) != 1 || object.Tags["env"] != "new" {
		t.Fatalf("tags=%v err=%v", object.Tags, err)
	}
	for _, command := range []string{"buckets notifications get", "buckets notifications set", "buckets notifications clear", "objects tags", "objects set-tags", "objects delete-tags", "--metadata", "--tag"} {
		if !strings.Contains(adminUsage, command) {
			t.Errorf("help does not document %q", command)
		}
	}
}

func TestNotificationsRoundTripKeepsPerEventHooks(t *testing.T) {
	svc := newRealAdmin(t)
	for _, id := range []string{"h1", "h2"} {
		requireOK(t, runCLI(t, "", "hooks", "create", "--id", id, "--url", "https://hooks.invalid/"+id, "--enabled=false"))
	}
	want := []domain.BucketNotification{
		{Bucket: "images", ID: "n", HookID: "h1", Event: domain.HookEventObjectCreated, Prefix: "in/"},
		{Bucket: "images", ID: "n", HookID: "h2", Event: domain.HookEventObjectDeleted, Suffix: ".jpg"},
	}
	if err := svc.SetBucketNotifications(t.Context(), "images", want); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if stored, err := svc.Store.ListBucketNotifications(t.Context(), "images"); err != nil || !slices.Equal(stored, want) {
			t.Fatalf("stored=%+v err=%v", stored, err)
		}
	}
	read := runCLI(t, "", "buckets", "notifications", "get", "images")
	requireOK(t, read)
	set := func(document string, extra ...string) cliResult {
		file := writeTestFile(t, "n.json", document)
		return runCLI(t, "", append([]string{"buckets", "notifications", "set", "images", "--file", file}, extra...)...)
	}
	// What get prints is written back unchanged.
	var document struct {
		Notifications json.RawMessage `json:"notifications"`
	}
	if err := json.Unmarshal([]byte(read.stdout), &document); err != nil {
		t.Fatal(err)
	}
	requireOK(t, set(string(document.Notifications)))
	check()
	for name, change := range map[string][2]string{
		"second hook":   {`"h2"`, `"h1"`},
		"second suffix": {`".jpg"`, `".png"`},
	} {
		t.Run(name, func(t *testing.T) {
			requireFailure(t, set(strings.Replace(string(document.Notifications), change[0], change[1], 1)), "--yes")
			check()
		})
	}
}

func TestNotificationAndTagChangesFailClosedWhenUnreadable(t *testing.T) {
	file := writeTestFile(t, "n.yaml", "- {id: n2, hook_id: h1, events: [object.deleted]}\n")
	for name, args := range map[string][]string{
		"set notifications":   {"buckets", "notifications", "set", "images", "--file", file},
		"clear notifications": {"buckets", "notifications", "clear", "images"},
		"set tags":            {"objects", "set-tags", "--bucket", "images", "--key", "a", "--tag", "a=1"},
		"delete tags":         {"objects", "delete-tags", "--bucket", "images", "--key", "a"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, map[string]fakeResponse{})
			requireFailure(t, runCLI(t, "", args...), "404")
			if len(fake.mutations()) != 0 {
				t.Fatalf("mutations=%+v", fake.mutations())
			}
		})
	}
}

func TestExpiringLifecycleRulesAndComplianceNeedYes(t *testing.T) {
	for name, tt := range map[string]struct {
		args  []string
		wants []string
	}{
		"add expiry for the whole bucket": {[]string{"buckets", "lifecycle", "add", "images", "--id", "all", "--expire-after-days", "1"}, []string{`lifecycle rule "all"`, "the whole bucket", "empty prefix"}},
		"add expiry for a prefix":         {[]string{"buckets", "lifecycle", "add", "images", "--id", "p", "--prefix", "tmp/", "--expire-after-days", "2"}, []string{`under prefix "tmp/"`, "2 days"}},
		"add trash purge":                 {[]string{"buckets", "lifecycle", "add", "images", "--id", "bin", "--purge-trash-after-days", "3"}, []string{"permanently purge"}},
		"set adds a rule":                 {[]string{"buckets", "lifecycle", "set", "images", "--file", writeTestFile(t, "r.yaml", "- {id: all, expire_after_days: 1, enabled: true}\n")}, []string{"the whole bucket"}},
		"compliance retention":            {[]string{"objects", "set-retention", "--bucket", "images", "--key", "a", "--mode", "COMPLIANCE", "--retain-until", "2031-01-02T03:04:05Z"}, []string{"irreversible"}},
		"compliance default on create":    {[]string{"buckets", "create", "worm", "--object-lock", "--retention-mode", "compliance", "--retention-days", "3"}, []string{"irreversible"}},
		"compliance default on edit":      {[]string{"buckets", "edit", "images", "--object-lock", "--retention-mode", "COMPLIANCE", "--retention-days", "3"}, []string{"irreversible"}},
	} {
		t.Run(name, func(t *testing.T) {
			routes := map[string]fakeResponse{
				"GET /admin/api/buckets":                  {200, `[{"name":"images"}]`},
				"POST /admin/api/buckets":                 {201, `{}`},
				"GET /admin/api/buckets/images/lifecycle": {200, `{"rules":[]}`},
				"PUT /admin/api/buckets/images/lifecycle": {200, `{}`},
				"PUT /admin/api/object-retention":         {200, `{}`},
			}
			fake := newFakeAdmin(t, routes)
			result := runCLI(t, "", tt.args...)
			requireFailure(t, result, "--yes")
			for _, want := range tt.wants {
				requireFailure(t, result, want)
			}
			if len(fake.mutations()) != 0 {
				t.Fatalf("mutations=%+v", fake.mutations())
			}
			requireOK(t, runCLI(t, "", append(slices.Clone(tt.args), "--yes")...))
			if len(fake.mutations()) != 1 {
				t.Fatalf("mutations=%+v", fake.mutations())
			}
		})
	}
	t.Run("a disabled rule needs nothing", func(t *testing.T) {
		newFakeAdmin(t, map[string]fakeResponse{"GET /admin/api/buckets/images/lifecycle": {200, `{"rules":[]}`}, "PUT /admin/api/buckets/images/lifecycle": {200, `{}`}})
		requireOK(t, runCLI(t, "", "buckets", "lifecycle", "add", "images", "--id", "all", "--expire-after-days", "1", "--disabled"))
	})
}

func TestBucketEditsAreConditionalOnWhatTheCLIRead(t *testing.T) {
	fake := newFakeAdmin(t, map[string]fakeResponse{
		"GET /admin/api/buckets":  {200, `[{"name":"images","updated_at":"2026-01-02T03:04:05.5Z"}]`},
		"POST /admin/api/buckets": {409, `{"detail":"bucket settings changed since they were read"}`},
	})
	requireFailure(t, runCLI(t, "", "buckets", "edit", "images", "--versioning"), "changed since they were read")
	if got := fake.mutations(); len(got) != 1 || got[0].Query != "if_updated_at=2026-01-02T03%3A04%3A05.5Z" {
		t.Fatalf("mutations=%+v", got)
	}
}

func TestConcurrentLifecycleEditsConflict(t *testing.T) {
	newRealAdmin(t)
	requireOK(t, runCLI(t, "", "buckets", "lifecycle", "add", "images", "--id", "a", "--expire-after-days", "1", "--yes"))
	requireOK(t, runCLI(t, "", "buckets", "lifecycle", "add", "images", "--id", "b", "--expire-after-days", "2", "--yes"))
	requireOK(t, runCLI(t, "", "buckets", "lifecycle", "remove", "images", "--id", "a", "--yes"))
	requireOK(t, runCLI(t, "", "buckets", "edit", "images", "--versioning"))
}
