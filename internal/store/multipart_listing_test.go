package store

import (
	"slices"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestMultipartUploadsAreListedInBoundedPages(t *testing.T) {
	s := newBindingStore(t)
	base := time.Date(2026, 1, 1, 10, 0, 5, 0, time.UTC)
	add := func(id, key string, offset time.Duration) {
		t.Helper()
		if err := s.CreateMultipartUpload(t.Context(), domain.MultipartUpload{UploadID: id, Bucket: "b", Key: key, CreatedAt: base.Add(offset)}); err != nil {
			t.Fatal(err)
		}
	}
	// RFC3339Nano drops trailing zeros, so these do not sort as plain text. The
	// ids sort against the order of creation.
	add("u7", "k", 0)
	add("u6", "k", 100*time.Millisecond)
	add("u5", "k", 120*time.Millisecond)
	add("u4", "k", 123*time.Millisecond)
	add("u2", "k", time.Second)
	add("u3", "k", time.Second)
	add("u1", "a/1", time.Hour)
	add("u0", "a/2", 0)
	add("u9", "z", 0)
	want := []string{"u1", "u0", "u7", "u6", "u5", "u4", "u2", "u3", "u9"}

	for _, limit := range []int{1, 2, 4, 20} {
		var got []string
		after := MultipartUploadCursor{}
		for range 20 {
			page, err := s.ListMultipartUploads(t.Context(), "b", "", after, limit)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) > limit {
				t.Fatalf("limit %d returned %d uploads", limit, len(page))
			}
			if len(page) == 0 {
				break
			}
			for _, upload := range page {
				got = append(got, upload.UploadID)
			}
			last := page[len(page)-1]
			after = MultipartUploadCursor{Key: last.Key, UploadID: last.UploadID}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("limit %d: %v, want %v", limit, got, want)
		}
	}
	ids := func(prefix string, after MultipartUploadCursor) []string {
		t.Helper()
		page, err := s.ListMultipartUploads(t.Context(), "b", prefix, after, 20)
		if err != nil {
			t.Fatal(err)
		}
		var result []string
		for _, upload := range page {
			result = append(result, upload.UploadID)
		}
		return result
	}
	for name, tt := range map[string]struct {
		got, want []string
	}{
		"prefix":                  {ids("a/", MultipartUploadCursor{}), []string{"u1", "u0"}},
		"after a key":             {ids("", MultipartUploadCursor{Key: "k"}), []string{"u9"}},
		"past a common prefix":    {ids("", MultipartUploadCursor{PastPrefix: "a/"}), want[2:]},
		"a vanished marker":       {ids("k", MultipartUploadCursor{Key: "k", UploadID: "gone"}), want[2:8]},
		"a marker of another key": {ids("", MultipartUploadCursor{Key: "k", UploadID: "u9"}), want[2:]},
	} {
		if !slices.Equal(tt.got, tt.want) {
			t.Errorf("%s: %v, want %v", name, tt.got, tt.want)
		}
	}
}
