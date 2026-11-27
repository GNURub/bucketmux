package provider

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// A provider mounted at the root of a filesystem has directories, such as
// lost+found, that the service may not read.
func TestLocalUsageSkipsOnlyUnreadableReservedDirectories(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	tests := []struct {
		name, unreadable string
		wantErr          bool
	}{
		{name: "lost+found", unreadable: "lost+found"},
		{name: "hidden snapshot directory", unreadable: ".snapshot"},
		{name: "managed namespace", unreadable: "bucketmux-data/bucketmux-blobs", wantErr: true},
		{name: "logical bucket of an older release", unreadable: "images", wantErr: true},
		{name: "reserved name inside a bucket", unreadable: "images/lost+found", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			for _, file := range []string{"bucketmux-data/bucketmux-blobs/v1/a", "images/b"} {
				path := filepath.Join(root, file)
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("12345"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			closed := filepath.Join(root, tt.unreadable)
			if err := os.MkdirAll(closed, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(closed, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(closed, 0o755) })
			used, err := NewLocalAdapter(t.TempDir()).UsedBytes(t.Context(), domain.ProviderAccount{ID: "local", Settings: map[string]string{"path": root}})
			if tt.wantErr {
				if err == nil {
					t.Fatalf("used=%d, want an error rather than an under-count", used)
				}
				return
			}
			if err != nil || used != 10 {
				t.Fatalf("used=%d err=%v, want 10", used, err)
			}
		})
	}
}
