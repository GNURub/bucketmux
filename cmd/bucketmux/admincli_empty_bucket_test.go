package main

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/httpserver"
)

// newRealCLI serves the real admin handler over a temp index and local provider.
func newRealCLI(t *testing.T) (*app.Service, func(stdin string, args ...string) string) {
	t.Helper()
	dataDir := t.TempDir()
	svc, err := app.NewService(t.Context(), config.Config{
		Server: config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "cli.db"), MultipartStagingDir: filepath.Join(dataDir, "multipart"), MasterKey: "test-master-key", MaxAdminBodyBytes: 1 << 20, MaxUploadBytes: 1 << 20, MaxMultipartPartBytes: 1 << 20},
		S3:     config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"},
		Admin:  config.AdminConfig{Enabled: true, Username: "admin", Password: testAdminPassword},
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
	run := func(stdin string, args ...string) string {
		t.Helper()
		result := runCLI(t, stdin, args...)
		if result.code != 0 {
			t.Fatalf("%v: exit=%d stderr=%q", args, result.code, result.stderr)
		}
		return result.stdout
	}
	run("", "providers", "add", "--id", "local", "--kind", "local", "--bucket", "remote", "--capacity-bytes", "1048576", "--setting", "path="+filepath.Join(dataDir, "objects"), "--enabled")
	return svc, run
}

func decodeOutput[T any](t *testing.T, output string) T {
	t.Helper()
	var value T
	if err := json.Unmarshal([]byte(output), &value); err != nil {
		t.Fatalf("output=%s err=%v", output, err)
	}
	return value
}

// emptyBucket removes everything a bucket holds with CLI commands only.
func emptyBucket(t *testing.T, run func(string, ...string) string, bucket string, extra ...string) {
	t.Helper()
	uploads := decodeOutput[struct {
		Uploads []struct {
			UploadID string `json:"upload_id"`
			Key      string `json:"key"`
		} `json:"uploads"`
	}](t, run("", "multipart", "list", "--bucket", bucket))
	for _, upload := range uploads.Uploads {
		run("", "multipart", "abort", "--bucket", bucket, "--key", upload.Key, "--upload-id", upload.UploadID, "--confirm", confirmPhrase)
	}
	// Deleting versions may restore an older one or move a "null" version to the
	// trash, so list again until nothing is left.
	for round := 0; ; round++ {
		versions := decodeOutput[struct {
			Versions []struct {
				Key       string `json:"key"`
				VersionID string `json:"version_id"`
			} `json:"versions"`
		}](t, run("", "objects", "versions", "--bucket", bucket))
		if len(versions.Versions) == 0 {
			break
		}
		if round > 5 {
			t.Fatalf("versions remain: %+v", versions)
		}
		for _, version := range versions.Versions {
			args := []string{"objects", "delete-version", "--bucket", bucket, "--key", version.Key, "--version-id", version.VersionID, "--confirm", confirmPhrase}
			run("", append(args, extra...)...)
		}
	}
	for round := 0; ; round++ {
		trash := decodeOutput[[]struct {
			ID string `json:"id"`
		}](t, run("", "trash", "list", "--bucket", bucket, "--limit", "2"))
		if len(trash) == 0 {
			return
		}
		if round > 10 {
			t.Fatalf("trash remains: %+v", trash)
		}
		for _, entry := range trash {
			run("", "trash", "purge", entry.ID, "--confirm", "Purge permanently")
		}
	}
}

func TestAdminCLIEmptiesAndDeletesAProtectedBucket(t *testing.T) {
	svc, run := newRealCLI(t)
	upload := func(bucket, key, content string) {
		run("", "objects", "upload", "--bucket", bucket, "--file", writeTestFile(t, "payload", content), "--key", key)
	}

	// Trash entries, restorable and not, come from deletes without versioning.
	run("", "buckets", "create", "docs", "--trash", "--trash-retention-days", "7")
	for _, key := range []string{"t/1", "t/2", "t/3", "t/restored"} {
		upload("docs", key, "trashed "+key)
		run("", "objects", "delete", "--bucket", "docs", "--key", key, "--confirm", confirmPhrase)
	}
	upload("docs", "unversioned", "written before versioning")
	run("", "buckets", "edit", "docs", "--versioning")
	trash := decodeOutput[[]struct {
		ID     string               `json:"id"`
		Object struct{ Key string } `json:"object"`
	}](t, run("", "trash", "list", "--bucket", "docs"))
	for _, entry := range trash {
		if entry.Object.Key == "t/restored" {
			run("", "trash", "restore", entry.ID)
		}
	}
	// Several versions, a delete marker and an upload in progress.
	upload("docs", "v.txt", "one")
	upload("docs", "v.txt", "two")
	upload("docs", "gone.txt", "deleted")
	run("", "objects", "delete", "--bucket", "docs", "--key", "gone.txt", "--confirm", confirmPhrase)
	if _, err := svc.CreateMultipartUpload(t.Context(), "docs", "big.bin", ""); err != nil {
		t.Fatal(err)
	}
	if listed := run("", "objects", "versions", "--bucket", "docs", "--table"); !strings.Contains(listed, "gone.txt") || !strings.Contains(listed, "true") {
		t.Fatalf("versions table=%s", listed)
	}
	requireFailure(t, runCLI(t, "", "buckets", "delete", "docs", "--yes"), "not empty")

	emptyBucket(t, run, "docs")
	run("", "buckets", "delete", "docs", "--yes")
	if _, err := svc.Store.GetBucket(t.Context(), "docs"); err == nil {
		t.Fatal("bucket still exists")
	}
	if err := svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}

	// Object lock: legal hold and retention keep the bucket from being emptied.
	run("", "buckets", "create", "vault", "--object-lock")
	upload("vault", "held", "legal")
	upload("vault", "governed", "governance")
	later := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	run("", "objects", "set-legal-hold", "--bucket", "vault", "--key", "held", "--status", "on")
	run("", "objects", "set-retention", "--bucket", "vault", "--key", "governed", "--mode", "GOVERNANCE", "--retain-until", later)
	if got := run("", "objects", "legal-hold", "--bucket", "vault", "--key", "held"); !strings.Contains(got, `"held": true`) {
		t.Fatalf("legal hold=%s", got)
	}
	if got := run("", "objects", "retention", "--bucket", "vault", "--key", "governed"); !strings.Contains(got, "GOVERNANCE") {
		t.Fatalf("retention=%s", got)
	}
	versions := decodeOutput[struct {
		Versions []struct {
			Key       string `json:"key"`
			VersionID string `json:"version_id"`
		} `json:"versions"`
	}](t, run("", "objects", "versions", "--bucket", "vault"))
	for _, version := range versions.Versions {
		args := []string{"objects", "delete-version", "--bucket", "vault", "--key", version.Key, "--version-id", version.VersionID, "--confirm", confirmPhrase}
		requireFailure(t, runCLI(t, "", args...), "object-locked")
		if version.Key == "held" {
			requireFailure(t, runCLI(t, "", append(args, "--bypass-governance")...), "object-locked")
		}
	}
	requireFailure(t, runCLI(t, "", "buckets", "delete", "vault", "--yes"), "not empty")
	run("", "objects", "set-legal-hold", "--bucket", "vault", "--key", "held", "--status", "off", "--yes")
	emptyBucket(t, run, "vault", "--bypass-governance")
	run("", "buckets", "delete", "vault", "--yes")
	if got := run("", "audit", "--limit", "200"); !strings.Contains(got, "governance bypass") || !strings.Contains(got, "multipart.aborted") || !strings.Contains(got, "object.legal_hold_set") {
		t.Fatalf("audit=%s", got)
	}
}

// Every new command is run against the real handler: the fake server of the other
// tests only encodes assumptions about it.
func TestAdminCLIResourcesAgainstRealServer(t *testing.T) {
	svc, run := newRealCLI(t)
	contains := func(output string, wants ...string) {
		t.Helper()
		for _, want := range wants {
			if !strings.Contains(output, want) {
				t.Fatalf("output misses %q: %s", want, output)
			}
		}
	}
	run("", "buckets", "create", "images")
	run("", "objects", "upload", "--bucket", "images", "--file", writeTestFile(t, "a", "content"), "--key", "a.txt")

	contains(run("", "buckets", "lifecycle", "add", "images", "--id", "tmp", "--prefix", "tmp/", "--expire-after-days", "3", "--yes"), `"tmp"`)
	contains(run("", "buckets", "lifecycle", "set", "images", "--file", writeTestFile(t, "rules.yaml", "- {id: tmp, prefix: tmp/, expire_after_days: 3, enabled: true}\n- {id: bin, purge_trash_after_days: 4, enabled: true}\n"), "--yes"), `"bin"`)
	requireFailure(t, runCLI(t, "", "buckets", "lifecycle", "set", "images", "--file", writeTestFile(t, "typo.yaml", "- {id: tmp, prefix: tmp/, expire_after_days: 3, enabled: true}\n- {id: bin, purge_trash_after_days: 4, enabled: true}\n- {id: x, expire_days: 1}\n")), "unknown field")
	contains(run("", "buckets", "lifecycle", "get", "images", "--table"), "tmp", "bin")
	run("", "buckets", "lifecycle", "remove", "images", "--id", "bin", "--yes")
	run("", "buckets", "lifecycle", "clear", "images", "--yes")
	contains(run("", "lifecycle", "run", "--yes"), "expired_objects")

	created := decodeOutput[app.CreatedAccessCredential](t, run("", "credentials", "create", "--name", "ci", "--bucket-pattern", "images"))
	if created.SecretKey == "" {
		t.Fatal("create did not return the secret")
	}
	run("", "credentials", "update", created.Credential.ID, "--role", "read-only")
	rotated := decodeOutput[app.CreatedAccessCredential](t, run("", "credentials", "rotate", created.Credential.ID, "--yes"))
	if rotated.SecretKey == "" || rotated.SecretKey == created.SecretKey {
		t.Fatal("rotate did not return a new secret")
	}
	listed := run("", "credentials", "list")
	contains(listed, `"read-only"`, `"images"`)
	if strings.Contains(listed, rotated.SecretKey) {
		t.Fatal("list exposes the secret")
	}
	run("", "credentials", "delete", created.Credential.ID, "--yes")

	run("Authorization: Bearer hook-real-sentinel\n", "hooks", "create", "--id", "h1", "--url", "https://hooks.invalid/a", "--secret-stdin")
	run("", "hooks", "edit", "h1", "--name", "renamed")
	hooks := run("", "hooks", "list")
	contains(hooks, "renamed", "Authorization")
	if strings.Contains(hooks, "hook-real-sentinel") {
		t.Fatal("hook header exposed")
	}
	run("", "hooks", "deliveries", "--table")
	run("", "hooks", "delete", "h1", "--yes")

	contains(run("", "objects", "presign", "--bucket", "images", "--key", "a.txt", "--expires", "60"), "X-Amz-Signature")
	contains(run("", "objects", "repair", "--bucket", "images", "--key", "a.txt"), "{")
	contains(run("", "repairs", "create", "--bucket", "images"), `"id"`)
	contains(run("", "repairs", "--table"), "images")
	contains(run("", "inventory", "create", "--provider", "local", "--bucket", "images"), `"id"`)
	contains(run("", "inventory", "list", "--table"), "import")
	run("", "providers", "add", "--id", "second", "--kind", "local", "--bucket", "remote2", "--setting", "path="+t.TempDir(), "--enabled")
	contains(run("", "migrations", "create", "--bucket", "images", "--source", "local", "--target", "second"), `"copy"`)
	contains(run("", "migrations", "list", "--table"), "second")
	contains(run("", "placement", "plan", "--size", "10", "--bucket", "images"), "providers")
	contains(run("", "usage", "--table"), "images")
	run("", "alerts", "--table")
	run("", "plugins", "list", "--table")
	run("", "plugins", "jobs", "--table")
	run("", "embeddings", "capabilities")
	run("", "embeddings", "list", "--bucket", "images", "--key", "a.txt")
	requireFailure(t, runCLI(t, "", "plugins", "validate", writeTestFile(t, "p.yaml", "id: p\nname: p\n")), "wasm-plugin-invalid")
	requireFailure(t, runCLI(t, "", "embeddings", "search", writeTestFile(t, "q.yaml", "values: []\n")), "invalid-embedding-query")
	// The local provider cannot discover buckets; the command still reaches it.
	if result := runCLI(t, "", "providers", "discover", "local"); result.code != 0 && !strings.Contains(result.stderr, "bucket-discovery-failed") {
		t.Fatalf("discover: %+v", result)
	}
	contains(run("", "openapi"), "/admin/api/object-versions")
	if _, err := svc.Store.GetBucket(t.Context(), "images"); err != nil {
		t.Fatal(err)
	}
}
