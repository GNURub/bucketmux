package app

import (
	"errors"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// A handler reads a bucket, changes a setting and saves it. A delete that
// happens in between must win.
func TestSavingABucketThatWasDeletedDoesNotRecreateIt(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "doomed"}); err != nil {
		t.Fatal(err)
	}
	read, err := svc.Store.GetBucket(t.Context(), "doomed")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteBucket(t.Context(), "doomed"); err != nil {
		t.Fatal(err)
	}
	read.VersioningEnabled = true
	if err := svc.SaveBucket(t.Context(), read); !errors.Is(err, store.ErrNoSuchBucket) {
		t.Errorf("SaveBucket error = %v, want ErrNoSuchBucket", err)
	}
	if _, err := svc.Store.GetBucket(t.Context(), "doomed"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the deleted bucket exists again: %v", err)
	}
	// Saving settings that were not read from the store still creates it.
	if err := svc.SaveBucket(t.Context(), domain.Bucket{Name: "doomed"}); err != nil {
		t.Fatal(err)
	}
}
