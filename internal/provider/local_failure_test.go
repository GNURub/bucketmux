package provider

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// Storage that cannot be written is a provider failure, so that the service
// pauses the account and writes elsewhere.
func TestLocalAdapterReportsUnwritableStorageAsUnavailable(t *testing.T) {
	baseDir := t.TempDir()
	root := filepath.Join(baseDir, "disk")
	if err := os.WriteFile(root, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	adapter := NewLocalAdapter(baseDir)
	account := domain.ProviderAccount{ID: "local-a", Bucket: "images", Settings: map[string]string{"path": root}}
	input := domain.PutObjectInput{Bucket: "images", Key: "one.txt"}
	spool, err := os.CreateTemp(baseDir, "spool-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = spool.Close() })
	_, putErr := adapter.Put(context.Background(), account, input, strings.NewReader("x"))
	_, preparedErr := adapter.PutPrepared(context.Background(), account, input, PreparedUpload{File: spool})
	for name, err := range map[string]error{"put": putErr, "prepared put": preparedErr} {
		if kind, _, ok := Failure(err); !ok || kind != FailureUnavailable {
			t.Errorf("%s: kind = %q, classified = %v, err = %v", name, kind, ok, err)
		}
	}
}

// A body that fails to arrive says nothing about the storage.
func TestLocalAdapterDoesNotBlameStorageForAFailingBody(t *testing.T) {
	adapter := NewLocalAdapter(t.TempDir())
	account := domain.ProviderAccount{ID: "local-a", Bucket: "images"}
	_, err := adapter.Put(context.Background(), account, domain.PutObjectInput{Bucket: "images", Key: "one.txt"}, failingBody{})
	if kind, _, ok := Failure(err); err == nil || ok {
		t.Fatalf("kind = %q, classified = %v, err = %v", kind, ok, err)
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) {
	return 0, &os.PathError{Op: "read", Path: "client-spool", Err: os.ErrPermission}
}
