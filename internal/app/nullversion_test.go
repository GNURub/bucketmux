package app

import (
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// Another instance may write a version between the moment a "null" version is
// recognised and the moment it is deleted. That version must survive.
func TestDeletingTheNullVersionNeverTouchesANewerVersion(t *testing.T) {
	versioned := true
	svc, _ := newBlobTestService(t, nil, config.BucketConfig{Name: "images", VersioningEnabled: &versioned})
	written, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "k"}, strings.NewReader("newer"))
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.deleteNullVersion(t.Context(), bucket, "k", DeleteObjectOptions{VersionID: "null"}); err != nil {
		t.Fatal(err)
	}
	current, err := svc.Store.GetObject(t.Context(), "images", "k")
	if err != nil || current.Generation != written.Generation {
		t.Fatalf("current=%+v err=%v", current, err)
	}
}
