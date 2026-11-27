package app

import (
	"errors"
	"github.com/gnurub/bucketmux/internal/store/storetest"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestMoveMigrationNeverDestroysANewerGeneration(t *testing.T) {
	svc, cleanup := newMigrationTestService(t)
	defer cleanup()
	mustPutMigrationObject(t, svc, "k.txt", "old")
	stale, err := svc.Store.GetObject(t.Context(), "images", "k.txt")
	if err != nil {
		t.Fatal(err)
	}
	mustPutMigrationObject(t, svc, "k.txt", "newer")
	if err := svc.migrateObjectToProvider(t.Context(), stale, "local-target", domain.MigrationModeMove); err == nil {
		t.Error("migrating a replaced generation must fail")
	}
	if got := readCurrent(t, svc, "k.txt"); got != "newer" {
		t.Fatalf("current=%q, want newer", got)
	}
}

func TestPreservingTheNullVersionKeepsItsLatestLockState(t *testing.T) {
	svc, cleanup := newMigrationTestService(t)
	defer cleanup()
	mustPutMigrationObject(t, svc, "n.txt", "null-version")
	current, err := svc.Store.GetObject(t.Context(), "images", "n.txt")
	if err != nil {
		t.Fatal(err)
	}
	row := current
	row.VersionID = "null"
	storetest.AddVersion(t, svc.Store, row)
	// The hold was placed after the version row was recorded.
	if err := svc.Store.RewriteObjectAttributes(t.Context(), "images", "n.txt", "", func(current, _ *domain.ObjectRecord) error {
		current.LegalHold = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true}); err != nil {
		t.Fatal(err)
	}
	mustPutMigrationObject(t, svc, "n.txt", "next")
	if _, err := svc.DeleteObjectWithOptions(t.Context(), "images", "n.txt", DeleteObjectOptions{VersionID: "null"}); !errors.Is(err, ErrObjectLocked) {
		t.Fatalf("deleting the held null version: err=%v, want ErrObjectLocked", err)
	}
}

// A copy written to a provider must not land on a blob that a version there
// still references.
func TestMigrationDoesNotOverwriteVersionBlobsOnTheTarget(t *testing.T) {
	svc, cleanup := newMigrationTestService(t)
	defer cleanup()
	mustPutMigrationObject(t, svc, "w.txt", "first")
	record, err := svc.Store.GetObject(t.Context(), "images", "w.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Place a version on the target at the default location.
	target, err := svc.Store.GetProvider(t.Context(), "local-target")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := svc.putOnProvider(t.Context(), target, domain.PutObjectInput{Bucket: "images", Key: "w.txt"}, strings.NewReader("target-version"))
	if err != nil {
		t.Fatal(err)
	}
	version := record
	version.VersionID, version.ProviderAccountID, version.RemoteBucket, version.RemoteKey = "v-kept", "local-target", stored.RemoteBucket, stored.RemoteKey
	storetest.AddVersion(t, svc.Store, version)
	if err := svc.migrateObjectToProvider(t.Context(), record, "local-target", domain.MigrationModeCopy); err != nil {
		t.Fatal(err)
	}
	body, _, err := svc.GetObjectVersion(t.Context(), "images", "w.txt", "v-kept")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	if content, _ := io.ReadAll(body); string(content) != "target-version" {
		t.Fatalf("version blob=%q, want target-version", content)
	}
}

func TestCompletionRejectsStagedPartsThatChanged(t *testing.T) {
	svc, cleanup := newMigrationTestService(t)
	defer cleanup()
	upload, err := svc.CreateMultipartUpload(t.Context(), "images", "p.txt", "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	part, err := svc.UploadPart(t.Context(), "images", "p.txt", upload.UploadID, 1, strings.NewReader("listed"))
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFile(part.Path, "swapped"); err != nil {
		t.Fatal(err)
	}
	_, err = svc.CompleteMultipartUpload(t.Context(), "images", "p.txt", upload.UploadID, []CompletedPart{{PartNumber: 1, ETag: part.ETag}}, domain.WriteCondition{}, CompletionChecks{})
	if !errors.Is(err, ErrInvalidPart) {
		t.Fatalf("err=%v, want ErrInvalidPart", err)
	}
}

func writeFile(path, content string) error { return os.WriteFile(path, []byte(content), 0o600) }
