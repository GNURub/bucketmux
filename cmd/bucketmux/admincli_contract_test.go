package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/httpserver"
)

// The fake-server tests encode assumptions about the admin API. This one runs
// the CLI against the real handler (in process, temp SQLite, local provider).
func TestAdminCLIAgainstRealServer(t *testing.T) {
	dataDir := t.TempDir()
	svc, err := app.NewService(t.Context(), config.Config{
		Server: config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "cli.db"), MasterKey: "test-master-key", MaxAdminBodyBytes: 1 << 20, MaxUploadBytes: 1 << 20, MaxMultipartPartBytes: 1 << 20},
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
		requireOK(t, result)
		return result.stdout
	}
	contains := func(output string, wants ...string) {
		t.Helper()
		for _, want := range wants {
			if !strings.Contains(output, want) {
				t.Fatalf("output missing %q: %s", want, output)
			}
		}
	}

	run(providerSecretSentinel, "providers", "add", "--id", "local", "--kind", "local", "--bucket", "remote", "--capacity-bytes", "1048576", "--setting", "path="+filepath.Join(dataDir, "objects"), "--enabled", "--secret-stdin")
	stored, err := svc.Store.GetProvider(t.Context(), "local")
	if err != nil || stored.SecretEncrypted == "" {
		t.Fatalf("provider not stored with an encrypted secret: %v", err)
	}
	run("", "providers", "edit", "local", "--name", "Renamed")
	edited, err := svc.Store.GetProvider(t.Context(), "local")
	if err != nil || edited.Name != "Renamed" || edited.SecretEncrypted != stored.SecretEncrypted || edited.Settings["path"] != stored.Settings["path"] || !edited.Enabled || edited.CapacityBytes != 1048576 {
		t.Fatalf("edit did not preserve the record (err=%v name=%q enabled=%v)", err, edited.Name, edited.Enabled)
	}
	listed := run("", "providers", "list")
	contains(listed, `"Renamed"`)
	if strings.Contains(listed, providerSecretSentinel) || strings.Contains(listed, stored.SecretEncrypted) {
		t.Fatal("provider secret exposed by list")
	}
	contains(run("", "providers", "test", "local"), "healthy")
	contains(run("", "providers", "reconcile", "local"), `"provider_account_id": "local"`)
	contains(run("", "providers", "abandon-cleanups", "local", "--yes"), `"abandoned_cleanups": 0`, `"orphaned_blobs": []`)
	contains(run("", "status"), "provider_health", "provider_quotas")
	contains(run("", "health", "--table"), "local")
	contains(run("", "quotas", "--table"), "local")

	run("", "buckets", "create", "images", "--trash-retention-days", "7")
	run("", "buckets", "edit", "images", "--versioning")
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil || !bucket.VersioningEnabled || bucket.TrashRetentionDays != 7 {
		t.Fatalf("bucket=%+v err=%v", bucket, err)
	}
	contains(run("", "buckets", "list", "--table"), "images")
	requireFailure(t, runCLI(t, "", "objects", "list", "--bucket", "imagez"), "not found")
	if _, err := svc.Store.GetBucket(t.Context(), "imagez"); err == nil {
		t.Fatal("listing a mistyped bucket must not create it")
	}

	source := writeTestFile(t, "hello.txt", "hello from the cli")
	run("", "objects", "upload", "--bucket", "images", "--file", source, "--key", "dir/a b.txt")
	var listing objectListing
	if err := json.Unmarshal([]byte(run("", "objects", "list", "--bucket", "images", "--prefix", "dir/")), &listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Objects) != 1 || listing.Objects[0].Key != "dir/a b.txt" || listing.Objects[0].Size != 18 {
		t.Fatalf("listing=%+v", listing)
	}
	destination := filepath.Join(t.TempDir(), "downloaded.txt")
	run("", "objects", "download", "--bucket", "images", "--key", "dir/a b.txt", "--out", destination)
	if data, err := os.ReadFile(destination); err != nil || string(data) != "hello from the cli" {
		t.Fatalf("downloaded=%q err=%v", data, err)
	}

	deleteArgs := []string{"objects", "delete", "--bucket", "images", "--key", "dir/a b.txt", "--confirm"}
	requireFailure(t, runCLI(t, "", append(deleteArgs, "wrong phrase")...), "invalid-confirmation")
	run("", append(deleteArgs, confirmPhrase)...)
	if _, err := svc.Store.GetObject(t.Context(), "images", "dir/a b.txt"); err == nil {
		t.Fatal("object still indexed")
	}

	// The deleted object is retained as a version, which still needs the
	// provider.
	requireFailure(t, runCLI(t, "", "providers", "delete", "local", "--yes"), "409")
	versions, err := svc.Store.ListObjectVersions(t.Context(), "images", "", 100)
	if err != nil || len(versions) == 0 {
		t.Fatalf("versions=%v err=%v", versions, err)
	}
	for _, version := range versions {
		if _, err := svc.DeleteObjectWithOptions(t.Context(), version.Bucket, version.Key, app.DeleteObjectOptions{VersionID: version.VersionID}); err != nil {
			t.Fatal(err)
		}
	}
	run("", "providers", "delete", "local", "--yes")
	if _, err := svc.Store.GetProvider(t.Context(), "local"); err == nil {
		t.Fatal("provider still stored")
	}
	for _, resource := range []string{"hooks", "inventory", "repairs", "credentials", "trash", "cost", "openapi"} {
		run("", resource)
	}
}
