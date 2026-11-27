// Package storetest builds index fixtures for the tests of other packages. It
// uses only the conditional writes that production code uses. No production
// package imports it.
package storetest

import (
	"errors"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// IndexObject makes record the current object of its key, creating the bucket
// when needed. Attributes are replaced by those of record.
func IndexObject(t testing.TB, s *store.Store, record domain.ObjectRecord) {
	t.Helper()
	ensureBucket(t, s, record.Bucket)
	record.UpdatedAt = time.Time{}
	change := store.ObjectChange{Bucket: record.Bucket, Key: record.Key, Next: &record}
	current, err := s.GetObject(t.Context(), record.Bucket, record.Key)
	switch {
	case err == nil:
		if err := s.HydrateObjectAttributes(t.Context(), &current); err != nil {
			t.Fatal(err)
		}
		change.Current = &current
	case !errors.Is(err, store.ErrNotFound):
		t.Fatal(err)
	}
	apply(t, s, change)
}

// AddVersion stores a version row of a key.
func AddVersion(t testing.TB, s *store.Store, version domain.ObjectRecord) {
	t.Helper()
	ensureBucket(t, s, version.Bucket)
	apply(t, s, store.ObjectChange{Bucket: version.Bucket, Key: version.Key, AddVersions: []domain.ObjectRecord{version}})
}

// AddTrash stores a trash entry.
func AddTrash(t testing.TB, s *store.Store, trash domain.TrashRecord) {
	t.Helper()
	ensureBucket(t, s, trash.Object.Bucket)
	apply(t, s, store.ObjectChange{Bucket: trash.Object.Bucket, Key: trash.Object.Key, AddTrash: &trash})
}

func ensureBucket(t testing.TB, s *store.Store, name string) {
	t.Helper()
	if _, err := s.CreateBucket(t.Context(), domain.Bucket{Name: name}); err != nil {
		t.Fatal(err)
	}
}

func apply(t testing.TB, s *store.Store, change store.ObjectChange) {
	t.Helper()
	if _, err := s.ApplyObjectChange(t.Context(), change); err != nil {
		t.Fatal(err)
	}
}
