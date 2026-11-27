package app

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

const testUploadTTL = time.Hour

func newExpiryService(t *testing.T) *Service {
	t.Helper()
	svc, _ := newBlobTestService(t, nil)
	svc.Config.Server.MultipartUploadTTLHours = 1
	svc.MinMultipartPartBytes = 1
	return svc
}

func startUpload(t *testing.T, svc *Service, key string) domain.MultipartUpload {
	t.Helper()
	upload, err := svc.CreateMultipartUpload(t.Context(), "images", key, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	return upload
}

func stagePart(t *testing.T, svc *Service, upload domain.MultipartUpload, number int, content string) (domain.MultipartPart, error) {
	t.Helper()
	return svc.UploadPart(t.Context(), upload.Bucket, upload.Key, upload.UploadID, number, strings.NewReader(content))
}

// expireIdleSince removes the uploads that had no activity after instant.
func expireIdleSince(t *testing.T, svc *Service, instant time.Time) {
	t.Helper()
	if err := svc.RunMultipartExpiry(t.Context(), instant.Add(testUploadTTL)); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestAbandonedMultipartUploadsExpire(t *testing.T) {
	svc := newExpiryService(t)
	abandoned, active := startUpload(t, svc, "abandoned"), startUpload(t, svc, "active")
	part, err := stagePart(t, svc, abandoned, 1, "old")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	idleSince := time.Now().UTC()
	time.Sleep(2 * time.Millisecond)
	// A part uploaded later keeps an upload that was started long ago.
	kept, err := stagePart(t, svc, active, 1, "new")
	if err != nil {
		t.Fatal(err)
	}
	expireIdleSince(t, svc, idleSince)
	if _, err := svc.ListMultipartParts(t.Context(), "images", "abandoned", abandoned.UploadID); !errors.Is(err, ErrNoSuchUpload) {
		t.Errorf("abandoned upload: %v, want ErrNoSuchUpload", err)
	}
	if exists(filepath.Dir(part.Path)) {
		t.Error("the staged parts of the abandoned upload remain")
	}
	if parts, err := svc.ListMultipartParts(t.Context(), "images", "active", active.UploadID); err != nil || len(parts) != 1 || !exists(kept.Path) {
		t.Errorf("active upload: parts=%v err=%v", parts, err)
	}
	// The bucket is no longer held by the abandoned upload.
	if err := svc.AbortMultipartUpload(t.Context(), "images", "active", active.UploadID); err != nil {
		t.Fatal(err)
	}
}

func TestMultipartExpiryCanBeDisabled(t *testing.T) {
	svc := newExpiryService(t)
	svc.Config.Server.MultipartUploadTTLHours = -1
	upload := startUpload(t, svc, "kept")
	if err := svc.RunMultipartExpiry(t.Context(), time.Now().Add(10_000*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ListMultipartParts(t.Context(), "images", "kept", upload.UploadID); err != nil {
		t.Fatal(err)
	}
}

// A part that takes longer than the expiry to arrive is not abandoned.
func TestAPartStillArrivingKeepsItsUpload(t *testing.T) {
	svc := newExpiryService(t)
	svc.multipartTouchEvery = 5 * time.Millisecond
	upload := startUpload(t, svc, "slow")
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := svc.UploadPart(t.Context(), "images", "slow", upload.UploadID, 1, reader)
		done <- err
	}()
	if _, err := writer.Write([]byte("first ")); err != nil {
		t.Fatal(err)
	}
	idleSince := time.Now().UTC()
	deadline := time.Now().Add(5 * time.Second)
	for {
		stored, err := svc.Store.GetMultipartUpload(t.Context(), upload.UploadID)
		if err != nil {
			t.Fatal(err)
		}
		if stored.UpdatedAt.After(idleSince) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the upload in progress was never renewed")
		}
		time.Sleep(time.Millisecond)
	}
	expireIdleSince(t, svc, idleSince)
	if _, err := writer.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("UploadPart error = %v", err)
	}
}

// With staging that replicas do not share, one instance expires an upload whose
// files another holds.
func TestStagingDirectoriesWithoutAnUploadAreRemovedAfterTheExpiry(t *testing.T) {
	svc := newExpiryService(t)
	staging := svc.Config.Server.MultipartStagingDir
	orphan, fresh, foreign := filepath.Join(staging, strings.Repeat("a", 32)), filepath.Join(staging, strings.Repeat("b", 32)), filepath.Join(staging, "not-an-upload")
	live := startUpload(t, svc, "live")
	part, err := stagePart(t, svc, live, 1, "x")
	if err != nil {
		t.Fatal(err)
	}
	for _, directory := range []string{orphan, fresh, foreign} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-2 * testUploadTTL)
	for _, directory := range []string{orphan, foreign, filepath.Dir(part.Path)} {
		if err := os.Chtimes(directory, old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.RunMultipartExpiry(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if exists(orphan) || !exists(fresh) || !exists(foreign) || !exists(part.Path) {
		t.Fatalf("orphan=%v fresh=%v foreign=%v live=%v", exists(orphan), exists(fresh), exists(foreign), exists(part.Path))
	}
}

func TestStagedBytesOfAnUploadAreBounded(t *testing.T) {
	svc := newExpiryService(t)
	svc.Config.Server.MaxUploadBytes = 10
	svc.Config.Server.MaxMultipartPartBytes = 10
	upload := startUpload(t, svc, "bounded")
	first, err := stagePart(t, svc, upload, 1, "123456")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stagePart(t, svc, upload, 2, "12345"); !errors.Is(err, ErrUploadTooLarge) {
		t.Fatalf("part over the bound: %v, want ErrUploadTooLarge", err)
	}
	if _, err := stagePart(t, svc, upload, 2, "1234"); err != nil {
		t.Fatalf("part up to the bound: %v", err)
	}
	// Replacing a part counts only its new size, and a refused replacement
	// leaves the previous content.
	if _, err := stagePart(t, svc, upload, 1, "1234567"); !errors.Is(err, ErrUploadTooLarge) {
		t.Fatalf("replacement over the bound: %v", err)
	}
	if content, err := os.ReadFile(first.Path); err != nil || string(content) != "123456" {
		t.Fatalf("content=%q err=%v", content, err)
	}
	if _, err := stagePart(t, svc, upload, 1, "abcdef"); err != nil {
		t.Fatalf("replacement within the bound: %v", err)
	}
}
