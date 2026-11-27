package provider

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestLocalInventoryPaginationReturnsEveryKeyOnce(t *testing.T) {
	base := t.TempDir()
	adapter := NewLocalAdapter(base)
	account := domain.ProviderAccount{ID: "local-a", Bucket: "images", Settings: map[string]string{"path": base}}
	// A directory walk visits "a/" before "a.txt", but "a.txt" sorts first.
	want := []string{"a!", "a-b/c", "a.txt", "a/b", "a/c.txt", "a/d/e", "a0", "b", "ba/z", "z/y/x"}
	for _, key := range want {
		path := filepath.Join(base, "images", filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, limit := range []int{1, 2, 3, 100} {
		for _, prefix := range []string{"", "a", "a/", "ba/", "nothing"} {
			var got []string
			token := ""
			for range 50 {
				page, err := adapter.ListObjects(t.Context(), account, "images", prefix, token, limit)
				if err != nil {
					t.Fatal(err)
				}
				for _, object := range page.Objects {
					got = append(got, object.Key)
					if object.Size != int64(len(object.Key)) {
						t.Fatalf("size of %q = %d", object.Key, object.Size)
					}
				}
				if len(page.Objects) > limit {
					t.Fatalf("page of %d exceeds limit %d", len(page.Objects), limit)
				}
				if token = page.NextContinuationToken; token == "" {
					break
				}
			}
			expected := slices.DeleteFunc(slices.Clone(want), func(key string) bool { return len(key) < len(prefix) || key[:len(prefix)] != prefix })
			if !slices.Equal(got, expected) {
				t.Errorf("limit %d prefix %q = %v, want %v", limit, prefix, got, expected)
			}
		}
	}
}
