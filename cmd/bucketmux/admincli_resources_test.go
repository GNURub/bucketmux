package main

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

const (
	existingCredentials = `[{"id":"c1","name":"ci","role":"read-only","permissions":["s3:GetObject"],"bucket_patterns":["images"],"prefix_patterns":["*"],"enabled":true,"expires_at":"2030-01-02T03:04:05Z"},{"id":"c2","name":"forever","role":"admin","permissions":[],"bucket_patterns":["*"],"prefix_patterns":["*"],"enabled":false,"expires_at":"0001-01-01T00:00:00Z"}]`
	existingHooks       = `[{"id":"h1","name":"notify","kind":"http","url":"https://hooks.invalid/a","method":"POST","events":["object.created"],"enabled":true,"header_names":["Authorization"]}]`
	lifecycleResponse   = `{"bucket":"images","rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true}]}`
)

func resourceRoutes() map[string]fakeResponse {
	routes := map[string]fakeResponse{
		"GET /admin/api/access-credentials":       {200, existingCredentials},
		"GET /admin/api/hooks":                    {200, existingHooks},
		"GET /admin/api/wasm-plugins":             {200, `[{"id":"w1"}]`},
		"GET /admin/api/buckets/images/lifecycle": {200, lifecycleResponse},
	}
	for _, route := range []string{
		"GET /admin/api/providers/p1/buckets", "GET /admin/api/trash", "POST /admin/api/trash/t1/restore", "DELETE /admin/api/trash/t1",
		"GET /admin/api/migrations", "POST /admin/api/migrations", "GET /admin/api/inventory-jobs", "POST /admin/api/inventory-jobs",
		"GET /admin/api/repair-jobs", "POST /admin/api/repair-jobs", "POST /admin/api/repair",
		"POST /admin/api/access-credentials", "PUT /admin/api/access-credentials/c1", "PUT /admin/api/access-credentials/c2", "DELETE /admin/api/access-credentials/c1", "POST /admin/api/access-credentials/c1/rotate",
		"POST /admin/api/hooks", "DELETE /admin/api/hooks/h1", "GET /admin/api/hook-deliveries",
		"POST /admin/api/lifecycle/run", "GET /admin/api/placement-plan", "GET /admin/api/usage", "GET /admin/api/alerts", "GET /admin/api/audit-events",
		"GET /admin/api/wasm-plugin-jobs", "POST /admin/api/wasm-plugins", "POST /admin/api/wasm-plugins/validate", "DELETE /admin/api/wasm-plugins/w1",
		"GET /admin/api/embeddings", "POST /admin/api/embeddings", "POST /admin/api/embeddings/search", "GET /admin/api/embeddings/capabilities",
		"GET /admin/api/objects/presign", "GET /admin/api/object-versions", "DELETE /admin/api/object-versions",
		"GET /admin/api/object-retention", "PUT /admin/api/object-retention", "GET /admin/api/object-legal-hold", "PUT /admin/api/object-legal-hold",
		"GET /admin/api/multipart-uploads", "DELETE /admin/api/multipart-uploads", "PUT /admin/api/buckets/images/lifecycle",
	} {
		if _, ok := routes[route]; !ok {
			routes[route] = fakeResponse{200, `{}`}
		}
	}
	return routes
}

func TestAdminCommandsSendTheExpectedRequest(t *testing.T) {
	manifest := writeTestFile(t, "plugin.yaml", "id: w1\nname: Thumbs\nevents: [object.created]\n")
	module := writeTestFile(t, "plugin.wasm", "\x00asm")
	document := writeTestFile(t, "request.yaml", "model: m\nvalues: [1, 2]\n")
	rules := writeTestFile(t, "rules.yaml", "rules:\n  - {id: tmp, prefix: tmp/, expire_after_days: 3, enabled: true}\n  - {id: bin, purge_trash_after_days: 9, enabled: true}\n")
	moduleBase64 := base64.StdEncoding.EncodeToString([]byte("\x00asm"))
	object := []string{"--bucket", "images", "--key", "a b.txt"}
	with := func(prefix []string, rest ...string) []string { return append(append([]string{}, prefix...), rest...) }

	for name, tt := range map[string]struct {
		args         []string
		method, path string
		query        string
		body         string
	}{
		"discover":                  {args: []string{"providers", "discover", "p1"}, method: "GET", path: "/admin/api/providers/p1/buckets"},
		"trash default":             {args: []string{"trash"}, method: "GET", path: "/admin/api/trash"},
		"trash list":                {args: []string{"trash", "list", "--bucket", "images", "--prefix", "x/", "--limit", "5"}, method: "GET", path: "/admin/api/trash", query: "bucket=images&limit=5&prefix=x%2F"},
		"trash restore":             {args: []string{"trash", "restore", "t1"}, method: "POST", path: "/admin/api/trash/t1/restore"},
		"trash purge":               {args: []string{"trash", "purge", "t1", "--confirm", "Purge permanently"}, method: "DELETE", path: "/admin/api/trash/t1", query: "confirm=Purge+permanently"},
		"migrations list":           {args: []string{"migrations", "list", "--limit", "5"}, method: "GET", path: "/admin/api/migrations", query: "limit=5"},
		"migrations copy":           {args: []string{"migrations", "create", "--bucket", "images", "--prefix", "a/", "--source", "p1", "--target", "p2"}, method: "POST", path: "/admin/api/migrations", body: `{"bucket":"images","prefix":"a/","source_provider_id":"p1","target_provider_id":"p2","mode":"copy","confirm":""}`},
		"migrations move":           {args: []string{"migrations", "create", "--bucket", "images", "--source", "p1", "--target", "p2", "--mode", "move", "--confirm", "Migrate permanently"}, method: "POST", path: "/admin/api/migrations", body: `{"bucket":"images","prefix":"","source_provider_id":"p1","target_provider_id":"p2","mode":"move","confirm":"Migrate permanently"}`},
		"inventory list":            {args: []string{"inventory"}, method: "GET", path: "/admin/api/inventory-jobs"},
		"inventory create":          {args: []string{"inventory", "create", "--provider", "p1", "--bucket", "images", "--remote-bucket", "r", "--prefix", "x", "--mode", "reconcile"}, method: "POST", path: "/admin/api/inventory-jobs", body: `{"provider_account_id":"p1","bucket":"images","remote_bucket":"r","prefix":"x","mode":"reconcile"}`},
		"repairs list":              {args: []string{"repairs"}, method: "GET", path: "/admin/api/repair-jobs"},
		"repairs create":            {args: []string{"repairs", "create", "--bucket", "images", "--prefix", "x"}, method: "POST", path: "/admin/api/repair-jobs", body: `{"bucket":"images","prefix":"x"}`},
		"object repair":             {args: with([]string{"objects", "repair"}, object...), method: "POST", path: "/admin/api/repair", body: `{"bucket":"images","key":"a b.txt"}`},
		"credentials create":        {args: []string{"credentials", "create", "--name", "ci", "--role", "read-only", "--bucket-pattern", "img*", "--bucket-pattern", "docs", "--permission", "s3:GetObject"}, method: "POST", path: "/admin/api/access-credentials", body: `{"name":"ci","role":"read-only","permissions":["s3:GetObject"],"bucket_patterns":["img*","docs"],"prefix_patterns":[],"enabled":true,"expires_at":""}`},
		"credentials update":        {args: []string{"credentials", "update", "c1", "--enabled=false"}, method: "PUT", path: "/admin/api/access-credentials/c1", body: `{"name":"ci","role":"read-only","permissions":["s3:GetObject"],"bucket_patterns":["images"],"prefix_patterns":["*"],"enabled":false,"expires_at":"2030-01-02T03:04:05Z"}`},
		"credentials never expires": {args: []string{"credentials", "update", "c2", "--name", "n", "--permission", ""}, method: "PUT", path: "/admin/api/access-credentials/c2", body: `{"name":"n","role":"admin","permissions":[],"bucket_patterns":["*"],"prefix_patterns":["*"],"enabled":false,"expires_at":""}`},
		"credentials rotate":        {args: []string{"credentials", "rotate", "c1", "--yes"}, method: "POST", path: "/admin/api/access-credentials/c1/rotate"},
		"credentials delete":        {args: []string{"credentials", "delete", "c1", "--yes"}, method: "DELETE", path: "/admin/api/access-credentials/c1"},
		"hooks create":              {args: []string{"hooks", "create", "--id", "h2", "--url", "https://hooks.invalid/b", "--event", "object.created", "--event", "object.deleted", "--enabled"}, method: "POST", path: "/admin/api/hooks", body: `{"id":"h2","name":"h2","kind":"http","url":"https://hooks.invalid/b","method":"POST","events":["object.created","object.deleted"],"headers":null,"enabled":true}`},
		"hooks edit":                {args: []string{"hooks", "edit", "h1", "--url", "https://hooks.invalid/c"}, method: "POST", path: "/admin/api/hooks", body: `{"id":"h1","name":"notify","kind":"http","url":"https://hooks.invalid/c","method":"POST","events":["object.created"],"headers":null,"enabled":true}`},
		"hooks delete":              {args: []string{"hooks", "delete", "h1", "--yes"}, method: "DELETE", path: "/admin/api/hooks/h1"},
		"hooks deliveries":          {args: []string{"hooks", "deliveries", "--limit", "3"}, method: "GET", path: "/admin/api/hook-deliveries", query: "limit=3"},
		"lifecycle run":             {args: []string{"lifecycle", "run", "--yes"}, method: "POST", path: "/admin/api/lifecycle/run"},
		"placement plan":            {args: []string{"placement", "plan", "--size", "10", "--bucket", "images"}, method: "GET", path: "/admin/api/placement-plan", query: "bucket=images&size=10"},
		"usage":                     {args: []string{"usage"}, method: "GET", path: "/admin/api/usage"},
		"alerts":                    {args: []string{"alerts", "--status", "open"}, method: "GET", path: "/admin/api/alerts", query: "status=open"},
		"audit":                     {args: []string{"audit", "--limit", "7"}, method: "GET", path: "/admin/api/audit-events", query: "limit=7"},
		"plugins list":              {args: []string{"plugins", "list"}, method: "GET", path: "/admin/api/wasm-plugins"},
		"plugins validate":          {args: []string{"plugins", "validate", manifest, "--module", module}, method: "POST", path: "/admin/api/wasm-plugins/validate", body: `{"id":"w1","name":"Thumbs","events":["object.created"],"module_base64":"` + moduleBase64 + `"}`},
		"plugins install":           {args: []string{"plugins", "install", manifest}, method: "POST", path: "/admin/api/wasm-plugins", body: `{"id":"w1","name":"Thumbs","events":["object.created"]}`},
		"plugins delete":            {args: []string{"plugins", "delete", "w1", "--yes"}, method: "DELETE", path: "/admin/api/wasm-plugins/w1"},
		"plugins jobs":              {args: []string{"plugins", "jobs"}, method: "GET", path: "/admin/api/wasm-plugin-jobs"},
		"embeddings capabilities":   {args: []string{"embeddings", "capabilities"}, method: "GET", path: "/admin/api/embeddings/capabilities"},
		"embeddings list":           {args: with([]string{"embeddings", "list"}, object...), method: "GET", path: "/admin/api/embeddings", query: "bucket=images&key=a+b.txt"},
		"embeddings import":         {args: []string{"embeddings", "import", document}, method: "POST", path: "/admin/api/embeddings", body: `{"model":"m","values":[1,2]}`},
		"embeddings search":         {args: []string{"embeddings", "search", document}, method: "POST", path: "/admin/api/embeddings/search", body: `{"model":"m","values":[1,2]}`},
		"versions":                  {args: []string{"objects", "versions", "--bucket", "images", "--prefix", "a", "--key-marker", "b", "--limit", "2"}, method: "GET", path: "/admin/api/object-versions", query: "bucket=images&key_marker=b&limit=2&prefix=a"},
		"delete version":            {args: with([]string{"objects", "delete-version"}, with(object, "--version-id", "v1", "--confirm", confirmPhrase)...), method: "DELETE", path: "/admin/api/object-versions", body: `{"bucket":"images","key":"a b.txt","version_id":"v1","confirm":"Delete permanently","bypass_governance":false}`},
		"delete version bypass":     {args: with([]string{"objects", "delete-version"}, with(object, "--version-id", "v1", "--bypass-governance", "--confirm", confirmPhrase)...), method: "DELETE", path: "/admin/api/object-versions", body: `{"bucket":"images","key":"a b.txt","version_id":"v1","confirm":"Delete permanently","bypass_governance":true}`},
		"retention get":             {args: with([]string{"objects", "retention"}, with(object, "--version-id", "v1")...), method: "GET", path: "/admin/api/object-retention", query: "bucket=images&key=a+b.txt&version_id=v1"},
		"retention set":             {args: with([]string{"objects", "set-retention"}, with(object, "--mode", "governance", "--retain-until", "2030-01-02T03:04:05Z")...), method: "PUT", path: "/admin/api/object-retention", body: `{"bucket":"images","key":"a b.txt","version_id":"","mode":"GOVERNANCE","retain_until":"2030-01-02T03:04:05Z","bypass_governance":false,"confirm":""}`},
		"legal hold get":            {args: with([]string{"objects", "legal-hold"}, object...), method: "GET", path: "/admin/api/object-legal-hold", query: "bucket=images&key=a+b.txt"},
		"legal hold on":             {args: with([]string{"objects", "set-legal-hold"}, with(object, "--status", "on")...), method: "PUT", path: "/admin/api/object-legal-hold", body: `{"bucket":"images","key":"a b.txt","version_id":"","held":true}`},
		"legal hold off":            {args: with([]string{"objects", "set-legal-hold"}, with(object, "--status", "off", "--yes")...), method: "PUT", path: "/admin/api/object-legal-hold", body: `{"bucket":"images","key":"a b.txt","version_id":"","held":false}`},
		"presign":                   {args: with([]string{"objects", "presign"}, with(object, "--expires", "60")...), method: "GET", path: "/admin/api/objects/presign", query: "bucket=images&expires=60&key=a+b.txt"},
		"multipart default":         {args: []string{"multipart", "--bucket", "images"}, method: "GET", path: "/admin/api/multipart-uploads", query: "bucket=images"},
		"multipart list":            {args: []string{"multipart", "list", "--bucket", "images", "--key-marker", "k", "--upload-id-marker", "u", "--limit", "2"}, method: "GET", path: "/admin/api/multipart-uploads", query: "bucket=images&key_marker=k&limit=2&upload_id_marker=u"},
		"multipart abort":           {args: []string{"multipart", "abort", "--bucket", "images", "--key", "k", "--upload-id", "u", "--confirm", confirmPhrase}, method: "DELETE", path: "/admin/api/multipart-uploads", body: `{"bucket":"images","key":"k","upload_id":"u","confirm":"Delete permanently"}`},
		"bucket lifecycle get":      {args: []string{"buckets", "lifecycle", "get", "images"}, method: "GET", path: "/admin/api/buckets/images/lifecycle"},
		"bucket lifecycle add":      {args: []string{"buckets", "lifecycle", "add", "images", "--id", "bin", "--purge-trash-after-days", "9", "--yes"}, method: "PUT", path: "/admin/api/buckets/images/lifecycle", body: `{"expected_rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true}],"rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true},{"id":"bin","enabled":true,"purge_trash_after_days":9}]}`},
		"bucket lifecycle set":      {args: []string{"buckets", "lifecycle", "set", "images", "--file", rules, "--yes"}, method: "PUT", path: "/admin/api/buckets/images/lifecycle", body: `{"expected_rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true}],"rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true},{"id":"bin","purge_trash_after_days":9,"enabled":true}]}`},
		"bucket lifecycle remove":   {args: []string{"buckets", "lifecycle", "remove", "images", "--id", "tmp", "--yes"}, method: "PUT", path: "/admin/api/buckets/images/lifecycle", body: `{"expected_rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true}],"rules":[]}`},
		"bucket lifecycle clear":    {args: []string{"buckets", "lifecycle", "clear", "images", "--yes"}, method: "PUT", path: "/admin/api/buckets/images/lifecycle", body: `{"expected_rules":[{"id":"tmp","prefix":"tmp/","expire_after_days":3,"enabled":true}],"rules":[]}`},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, resourceRoutes())
			requireOK(t, runCLI(t, "", tt.args...))
			requests := fake.recorded()
			if len(requests) == 0 {
				t.Fatal("no request")
			}
			got := requests[len(requests)-1]
			if got.Method != tt.method || got.Path != tt.path {
				t.Fatalf("sent %s %s, want %s %s", got.Method, got.Path, tt.method, tt.path)
			}
			gotQuery, err := url.ParseQuery(got.Query)
			if err != nil {
				t.Fatal(err)
			}
			wantQuery, _ := url.ParseQuery(tt.query)
			if !reflect.DeepEqual(gotQuery, wantQuery) {
				t.Fatalf("query=%q, want %q", got.Query, tt.query)
			}
			if tt.body == "" {
				if len(got.Body) != 0 {
					t.Fatalf("unexpected body %s", got.Body)
				}
				return
			}
			var gotBody, wantBody any
			if err := json.Unmarshal(got.Body, &gotBody); err != nil {
				t.Fatalf("body=%q err=%v", got.Body, err)
			}
			if err := json.Unmarshal([]byte(tt.body), &wantBody); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(gotBody, wantBody) {
				t.Fatalf("body=%s\nwant %s", got.Body, tt.body)
			}
		})
	}
}

func TestAdminCommandsRefuseWithoutConfirmationOrInput(t *testing.T) {
	shorter := writeTestFile(t, "rules.yaml", "- {id: tmp, prefix: tmp/, expire_after_days: 1, enabled: true}\n")
	notRules := writeTestFile(t, "bad.yaml", "id: tmp\n")
	object := []string{"--bucket", "images", "--key", "k"}
	with := func(prefix []string, rest ...string) []string { return append(append([]string{}, prefix...), rest...) }
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"trash purge":                 {[]string{"trash", "purge", "t1"}, "--confirm"},
		"trash restore without id":    {[]string{"trash", "restore"}, "trash id"},
		"move migration":              {[]string{"migrations", "create", "--bucket", "b", "--source", "a", "--target", "c", "--mode", "move"}, "--confirm"},
		"migration without target":    {[]string{"migrations", "create", "--bucket", "b", "--source", "a"}, "--target"},
		"inventory without provider":  {[]string{"inventory", "create", "--bucket", "b"}, "--provider"},
		"repair without bucket":       {[]string{"repairs", "create"}, "--bucket"},
		"object repair without key":   {[]string{"objects", "repair", "--bucket", "b"}, "--key"},
		"credential without name":     {[]string{"credentials", "create"}, "--name"},
		"credential bad expiry":       {[]string{"credentials", "create", "--name", "n", "--expires-at", "tomorrow"}, "RFC3339"},
		"credential no change":        {[]string{"credentials", "update", "c1"}, "nothing to change"},
		"credential unknown":          {[]string{"credentials", "update", "ghost", "--name", "n"}, "not found"},
		"credential rotate":           {[]string{"credentials", "rotate", "c1"}, "--yes"},
		"credential delete":           {[]string{"credentials", "delete", "c1"}, "--yes"},
		"credential delete unknown":   {[]string{"credentials", "delete", "ghost", "--yes"}, "not found"},
		"hook delete":                 {[]string{"hooks", "delete", "h1"}, "--yes"},
		"hook delete unknown":         {[]string{"hooks", "delete", "ghost", "--yes"}, "not found"},
		"hook create existing":        {[]string{"hooks", "create", "--id", "h1", "--url", "https://x.invalid"}, "already exists"},
		"hook create without url":     {[]string{"hooks", "create", "--id", "h2"}, "--url"},
		"hook edit unknown":           {[]string{"hooks", "edit", "ghost", "--url", "https://x.invalid"}, "not found"},
		"lifecycle run":               {[]string{"lifecycle", "run"}, "--yes"},
		"placement without size":      {[]string{"placement", "plan"}, "--size"},
		"plugin delete":               {[]string{"plugins", "delete", "w1"}, "--yes"},
		"plugin delete unknown":       {[]string{"plugins", "delete", "ghost", "--yes"}, "not found"},
		"delete version":              {with([]string{"objects", "delete-version"}, with(object, "--version-id", "v1")...), "--confirm"},
		"delete version bypass alone": {with([]string{"objects", "delete-version"}, with(object, "--version-id", "v1", "--bypass-governance")...), "--confirm"},
		"delete version without id":   {with([]string{"objects", "delete-version"}, with(object, "--confirm", confirmPhrase)...), "--version-id"},
		"retention bypass alone":      {with([]string{"objects", "set-retention"}, with(object, "--mode", "GOVERNANCE", "--retain-until", "2030-01-02T03:04:05Z", "--bypass-governance")...), "--confirm"},
		"retention bad mode":          {with([]string{"objects", "set-retention"}, with(object, "--mode", "x", "--retain-until", "2030-01-02T03:04:05Z")...), "GOVERNANCE or COMPLIANCE"},
		"retention bad date":          {with([]string{"objects", "set-retention"}, with(object, "--mode", "GOVERNANCE", "--retain-until", "soon")...), "RFC3339"},
		"legal hold release":          {with([]string{"objects", "set-legal-hold"}, with(object, "--status", "off")...), "--yes"},
		"legal hold bad status":       {with([]string{"objects", "set-legal-hold"}, object...), "--status"},
		"multipart abort":             {[]string{"multipart", "abort", "--bucket", "images", "--key", "k", "--upload-id", "u"}, "--confirm"},
		"multipart abort without id":  {[]string{"multipart", "abort", "--bucket", "images", "--key", "k", "--confirm", confirmPhrase}, "--upload-id"},
		"lifecycle weaken by set":     {[]string{"buckets", "lifecycle", "set", "images", "--file", shorter}, "lifecycle rule \"tmp\""},
		"lifecycle remove":            {[]string{"buckets", "lifecycle", "remove", "images", "--id", "tmp"}, "--yes"},
		"lifecycle remove unknown":    {[]string{"buckets", "lifecycle", "remove", "images", "--id", "ghost", "--yes"}, "not found"},
		"lifecycle clear":             {[]string{"buckets", "lifecycle", "clear", "images"}, "lifecycle rule \"tmp\""},
		"lifecycle add duplicate":     {[]string{"buckets", "lifecycle", "add", "images", "--id", "tmp", "--expire-after-days", "1"}, "already exists"},
		"lifecycle file without list": {[]string{"buckets", "lifecycle", "set", "images", "--file", notRules}, "list of rules"},
		"unknown trash command":       {[]string{"trash", "empty"}, "unknown trash command"},
		"unknown embeddings command":  {[]string{"embeddings", "drop"}, "unknown embeddings command"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeAdmin(t, resourceRoutes())
			requireFailure(t, runCLI(t, "", tt.args...), tt.want)
			if len(fake.mutations()) != 0 {
				t.Fatalf("unexpected mutations: %+v", fake.mutations())
			}
		})
	}
}

func TestHookHeadersAreSecrets(t *testing.T) {
	const token = "hook-token-sentinel"
	for name, fromEnv := range map[string]bool{"stdin": false, "env": true} {
		t.Run(name, func(t *testing.T) {
			routes := resourceRoutes()
			// A server error that quotes the header must not reach the terminal.
			routes["POST /admin/api/hooks"] = fakeResponse{400, `{"detail":"bad header Bearer ` + token + `"}`}
			fake := newFakeAdmin(t, routes)
			stdin, flag := "Authorization: Bearer "+token+"\nX-Env: prod\n", "--secret-stdin"
			if fromEnv {
				t.Setenv("BUCKETMUX_HOOK_HEADERS", stdin)
				stdin, flag = "", "--secret-env"
			}
			result := runCLI(t, stdin, "hooks", "create", "--id", "h2", "--url", "https://hooks.invalid/b", flag)
			requireFailure(t, result, "400")
			if strings.Contains(result.stderr+result.stdout, token) {
				t.Fatalf("the header secret was echoed: %s", result.stderr)
			}
			var body struct {
				Headers map[string]string `json:"headers"`
			}
			if err := json.Unmarshal(fake.mutations()[0].Body, &body); err != nil || body.Headers["Authorization"] != "Bearer "+token || body.Headers["X-Env"] != "prod" {
				t.Fatalf("body=%s err=%v", fake.mutations()[0].Body, err)
			}
		})
	}
	t.Run("a header without a colon is refused without echo", func(t *testing.T) {
		fake := newFakeAdmin(t, resourceRoutes())
		result := runCLI(t, token+"\n", "hooks", "edit", "h1", "--secret-stdin")
		requireFailure(t, result, "Name: value")
		if strings.Contains(result.stderr+result.stdout, token) || len(fake.mutations()) != 0 {
			t.Fatalf("stderr=%q mutations=%+v", result.stderr, fake.mutations())
		}
	})
	t.Run("headers are not accepted as a flag", func(t *testing.T) {
		newFakeAdmin(t, resourceRoutes())
		result := runCLI(t, "", "hooks", "edit", "h1", "--header", "Authorization: "+token)
		requireFailure(t, result, "not defined")
		if strings.Contains(result.stderr, token) {
			t.Fatalf("echoed: %s", result.stderr)
		}
	})
}

func TestAdminListTables(t *testing.T) {
	for name, tt := range map[string]struct {
		args     []string
		route    string
		response string
		wants    []string
	}{
		"trash":       {[]string{"trash", "list", "--table"}, "/admin/api/trash", `[{"id":"t1","object":{"Bucket":"images","Key":"a","Size":3},"deleted_at":"2026-01-01T00:00:00Z"}]`, []string{"ID", "t1", "images", "a", "3"}},
		"versions":    {[]string{"objects", "versions", "--bucket", "images", "--table"}, "/admin/api/object-versions", `{"versions":[{"key":"a","version_id":"v1","is_latest":true,"is_delete_marker":false,"size":9007199254740993}],"next_key_marker":"a"}`, []string{"VERSION_ID", "v1", "true", "9007199254740993", "next --key-marker: a"}},
		"multipart":   {[]string{"multipart", "list", "--bucket", "images", "--table"}, "/admin/api/multipart-uploads", `{"uploads":[{"upload_id":"u1","key":"a"}],"next_key_marker":"a","next_upload_id_marker":"u1"}`, []string{"UPLOAD_ID", "u1", "next --key-marker: a --upload-id-marker: u1"}},
		"credentials": {[]string{"credentials", "list", "--table"}, "/admin/api/access-credentials", existingCredentials, []string{"ROLE", "c1", "read-only"}},
		"hooks":       {[]string{"hooks", "list", "--table"}, "/admin/api/hooks", existingHooks, []string{"URL", "h1", "object.created"}},
		"migrations":  {[]string{"migrations", "--table"}, "/admin/api/migrations", `[{"id":"m1","status":"pending"}]`, []string{"STATUS", "m1", "pending"}},
		"usage":       {[]string{"usage", "--table"}, "/admin/api/usage", `[{"ProviderAccountID":"p1","Bucket":"images","ObjectCount":2,"Bytes":10}]`, []string{"OBJECTS", "p1", "10"}},
		"empty":       {[]string{"alerts", "--table"}, "/admin/api/alerts", `null`, []string{"SEVERITY"}},
	} {
		t.Run(name, func(t *testing.T) {
			newFakeAdmin(t, map[string]fakeResponse{"GET " + tt.route: {200, tt.response}})
			result := runCLI(t, "", tt.args...)
			requireOK(t, result)
			for _, want := range tt.wants {
				if !strings.Contains(result.stdout, want) {
					t.Errorf("table misses %q:\n%s", want, result.stdout)
				}
			}
		})
	}
}
