package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// openUpgradeFixture restores a database and local blobs that the release before
// generated blob keys (commit 9127a8c) produced through its own service API:
// plain objects, two keys sharing one file, versions, trash entries (one sharing
// its file with a live object), a replica and a mapped inventory import.
func openUpgradeFixture(t *testing.T) (*Service, string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "upgrade-fixture.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Statements []string          `json:"statements"`
		Files      map[string]string `json:"files"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	for name, content := range fixture.Files {
		path := filepath.Join(dataDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("turso", filepath.Join(dataDir, "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range fixture.Statements {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatalf("restore fixture %.80q: %v", statement, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Server: config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "store.db"), MasterKey: "blob-master"},
		S3:     config.S3Config{AccessKey: "ak", SecretKey: "sk"},
	}
	// Opening twice proves that the schema upgrade is idempotent.
	first, err := NewService(context.Background(), cfg)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(context.Background(), cfg)
	if err != nil {
		t.Fatalf("reopen after upgrade: %v", err)
	}
	svc.cancelWorkers()
	svc.workerWG.Wait()
	t.Cleanup(func() { _ = svc.Close() })
	return svc, dataDir
}

func versionContent(t *testing.T, svc *Service, bucket, key, versionID string) string {
	t.Helper()
	body, _, err := svc.GetObjectVersion(t.Context(), bucket, key, versionID)
	if err != nil {
		t.Fatalf("GetObjectVersion(%s/%s@%s) error = %v", bucket, key, versionID, err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func legacyFileExists(dataDir, name string) bool {
	_, err := os.Stat(filepath.Join(dataDir, "providers", filepath.FromSlash(name)))
	return err == nil
}

func TestUpgradeKeepsLegacyDataReadableAndDeletable(t *testing.T) {
	svc, dataDir := openUpgradeFixture(t)
	ctx := t.Context()
	drain := func() {
		t.Helper()
		if err := svc.RunDueBlobCleanups(ctx, time.Now().Add(2*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if jobs := pendingCleanups(t, svc); len(jobs) != 0 {
			t.Fatalf("cleanups remain: %+v", jobs)
		}
	}
	assertContent(t, svc, "plain", "docs/a.txt", "legacy-plain")
	assertContent(t, svc, "plain", "dup", "dup-second")
	assertContent(t, svc, "versioned", "v.txt", "legacy-version-two")
	assertContent(t, svc, "trashed", "r.txt", "legacy-live-r")
	assertContent(t, svc, "replicated", "rep.txt", "legacy-replicated")
	// Older releases could not read a mapped local import at all.
	assertContent(t, svc, "catalog", "old/report.txt", "legacy-imported")

	// Legacy replicas stay usable for failover.
	removed := filepath.Join(dataDir, "providers", "primary", "replicated", "rep.txt")
	if err := os.Remove(removed); err != nil {
		t.Fatal(err)
	}
	assertContent(t, svc, "replicated", "rep.txt", "legacy-replicated")
	if result, err := svc.RepairObject(ctx, "replicated", "rep.txt"); err != nil || !result.Repaired {
		t.Fatalf("repair legacy object: %+v %v", result, err)
	}
	assertContent(t, svc, "replicated", "rep.txt", "legacy-replicated")
	if err := svc.DeleteObject(ctx, "replicated", "rep.txt"); err != nil {
		t.Fatal(err)
	}
	drain()
	if legacyFileExists(dataDir, "replica/replicated/rep.txt") {
		t.Error("legacy replica blob was not reclaimed")
	}

	// Keys that already shared a file must not lose it through each other.
	if err := svc.DeleteObject(ctx, "plain", "dup"); err != nil {
		t.Fatal(err)
	}
	drain()
	assertContent(t, svc, "plain", "dup/", "dup-second")
	if err := svc.DeleteObject(ctx, "plain", "dup/"); err != nil {
		t.Fatal(err)
	}
	drain()
	if legacyFileExists(dataDir, "primary/plain/dup") {
		t.Error("shared legacy blob was not reclaimed with its last reference")
	}

	// Overwriting writes a new blob and reclaims the legacy one.
	putString(t, svc, "plain", "docs/a.txt", "rewritten")
	drain()
	assertContent(t, svc, "plain", "docs/a.txt", "rewritten")
	if legacyFileExists(dataDir, "primary/plain/docs/a.txt") {
		t.Error("overwritten legacy blob was not reclaimed")
	}

	// Versions survive and can be deleted one by one.
	versions, err := svc.Store.ListObjectVersions(ctx, "versioned", "v.txt", 10)
	if err != nil || len(versions) != 2 {
		t.Fatalf("versions=%+v err=%v", versions, err)
	}
	var contents []string
	for _, version := range versions {
		contents = append(contents, versionContent(t, svc, "versioned", "v.txt", version.VersionID))
	}
	if !slices.Equal(contents, []string{"legacy-version-two", "legacy-version-one"}) {
		t.Fatalf("version contents = %q", contents)
	}
	if _, err := svc.DeleteObjectWithOptions(ctx, "versioned", "v.txt", DeleteObjectOptions{VersionID: versions[0].VersionID}); err != nil {
		t.Fatal(err)
	}
	drain()
	assertContent(t, svc, "versioned", "v.txt", "legacy-version-one")
	if _, err := svc.DeleteObjectWithOptions(ctx, "versioned", "v.txt", DeleteObjectOptions{VersionID: versions[1].VersionID}); err != nil {
		t.Fatal(err)
	}
	drain()
	if _, err := svc.Store.GetObject(ctx, "versioned", "v.txt"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("current after deleting every version: %v", err)
	}

	// Trash restores and purges, without touching a live object that an older
	// release had stored in the same file.
	trash, err := svc.Store.ListTrashObjects(ctx, 10)
	if err != nil || len(trash) != 2 {
		t.Fatalf("trash=%+v err=%v", trash, err)
	}
	for _, entry := range trash {
		if entry.Object.Key == "r.txt" {
			if err := svc.PurgeTrashObject(ctx, entry.ID); err != nil {
				t.Fatal(err)
			}
			drain()
			assertContent(t, svc, "trashed", "r.txt", "legacy-live-r")
			continue
		}
		if _, err := svc.RestoreTrashObject(ctx, entry.ID); err != nil {
			t.Fatal(err)
		}
		drain()
		assertContent(t, svc, "trashed", "t.txt", "legacy-trashed")
		if _, err := svc.DeleteObjectWithOptions(ctx, "trashed", "t.txt", DeleteObjectOptions{Permanent: true}); err != nil {
			t.Fatal(err)
		}
		drain()
		if legacyFileExists(dataDir, "primary/trashed/t.txt") {
			t.Error("legacy trash blob was not reclaimed")
		}
	}

	if err := svc.DeleteObject(ctx, "catalog", "old/report.txt"); err != nil {
		t.Fatal(err)
	}
	drain()
	if legacyFileExists(dataDir, "primary/archive/old/report.txt") {
		t.Error("deleted imported blob was not reclaimed")
	}
}

func TestUpgradeInventoryNeverRepointsOrDuplicatesLegacyRows(t *testing.T) {
	svc, _ := openUpgradeFixture(t)
	before := mustObject(t, svc, "versioned", "v.txt")
	account, err := svc.Store.GetProvider(t.Context(), "primary")
	if err != nil {
		t.Fatal(err)
	}
	for _, remote := range []string{"plain", "versioned", "trashed", "replicated", "archive"} {
		for _, bucket := range []string{remote, "other"} {
			job, err := svc.CreateInventoryJob(t.Context(), CreateInventoryJobInput{ProviderAccountID: "primary", Bucket: bucket, RemoteBucket: remote, Mode: domain.InventoryModeImport})
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.RunInventoryJob(t.Context(), job.ID); err != nil {
				t.Fatal(err)
			}
			job, err = svc.Store.GetInventoryJob(t.Context(), job.ID)
			if err != nil || job.ImportedObjects != 0 {
				t.Errorf("import %s into %s = %+v err=%v", remote, bucket, job, err)
			}
		}
	}
	if after := mustObject(t, svc, "versioned", "v.txt"); !sameLocation(before, after) {
		t.Errorf("managed row was repointed: %+v", after)
	}
	reconciled, err := svc.Store.GetProvider(t.Context(), "primary")
	if err != nil || reconciled.UsedBytes != account.UsedBytes {
		t.Errorf("used_bytes changed from %d to %d err=%v", account.UsedBytes, reconciled.UsedBytes, err)
	}
}
