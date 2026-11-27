package provider

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestNewBlobKeysAreUniqueSafeAndNamespaced(t *testing.T) {
	for _, bucket := range []string{"images", "Images", "my.bucket", "..", "a/b", " ", "ünïcode", strings.Repeat("b", 300)} {
		first, err := NewBlobKey(bucket)
		if err != nil {
			t.Fatal(err)
		}
		second, _ := NewBlobKey(bucket)
		if first == second || !IsGeneratedBlobKey(first) || !IsInternalBlobKey(first) || !strings.HasPrefix(first, BlobKeyNamespace(bucket)) {
			t.Errorf("bucket %q: keys %q %q", bucket, first, second)
		}
		if len(first) > 255 {
			t.Errorf("bucket %q: key has %d characters", bucket, len(first))
		}
	}
	// Buckets that sanitise to the same text keep separate namespaces.
	if BlobKeyNamespace("my.bucket") == BlobKeyNamespace("my-bucket") {
		t.Error("namespaces collide")
	}
}

func TestInternalBlobKeyDetection(t *testing.T) {
	for key, want := range map[string]bool{
		"bucketmux-blobs/v1/x/y": true, "bucketmux-blobs//v1": true, ".bucketmux/versions/1/v.txt": true,
		"dir/.bucketmux-upload-1.tmp": true, ".bucketmux-healthcheck": true,
		"photos/bucketmux-blobs/a": false, "bucketmux-blobs-report.txt": false, ".bucketmux-upload-notes.txt": false, "a": false,
	} {
		if got := IsInternalBlobKey(key); got != want {
			t.Errorf("IsInternalBlobKey(%q) = %v", key, got)
		}
	}
}

func TestObjectURLsNeverEscapeTheRemoteBucket(t *testing.T) {
	account := domain.ProviderAccount{ID: "p", Endpoint: "https://store.example/base", AccessKey: "acct"}
	for name, build := range map[string]func(domain.ProviderAccount, string, string) (string, error){"s3": objectURL, "azure": azureBlobURL} {
		for _, key := range []string{"../other/x", "a/../../x", "..", ".", ""} {
			if got, err := build(account, "bucket", key); err == nil {
				t.Errorf("%s accepted key %q as %q", name, key, got)
			}
		}
		for _, bucket := range []string{"..", "../x"} {
			if got, err := build(account, bucket, "k"); err == nil {
				t.Errorf("%s accepted bucket %q as %q", name, bucket, got)
			}
		}
		// Keys that older releases stored keep resolving as they did.
		for key, want := range map[string]string{"a//b": "/bucket/a/b", "a/../b": "/bucket/b", "/lead": "/bucket/lead", "..hidden": "/bucket/..hidden"} {
			got, err := build(account, "bucket", key)
			if err != nil || !strings.HasSuffix(got, want) {
				t.Errorf("%s %q = %q, %v", name, key, got, err)
			}
		}
	}
}

func TestLocalAdapterResolvesGeneratedAndLegacyRecords(t *testing.T) {
	root := t.TempDir()
	adapter := NewLocalAdapter(root)
	account := domain.ProviderAccount{ID: "p", Bucket: "storage", Settings: map[string]string{"path": root}}
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(record domain.ObjectRecord) string {
		t.Helper()
		body, _, err := adapter.Get(t.Context(), account, record)
		if err != nil {
			return "error"
		}
		defer func() { _ = body.Close() }()
		data, _ := io.ReadAll(body)
		return string(data)
	}
	key, err := NewBlobKey("images")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Bucket: "images", Key: "k", RemoteKey: key}, strings.NewReader("new"))
	if err != nil || stored.RemoteBucket != "storage" {
		t.Fatalf("Put() = %+v, %v", stored, err)
	}
	// The persisted remote bucket, not the logical or configured one, decides.
	moved := account
	moved.Bucket = "reconfigured"
	account = moved
	if got := read(domain.ObjectRecord{Bucket: "images", RemoteBucket: "storage", RemoteKey: key}); got != "new" {
		t.Errorf("generated record = %q", got)
	}
	write("images/legacy", "upload")
	write("storage/legacy", "another bucket's object")
	if got := read(domain.ObjectRecord{Bucket: "images", RemoteBucket: "storage", RemoteKey: "legacy", ChecksumSHA256: "x"}); got != "upload" {
		t.Errorf("legacy upload = %q", got)
	}
	// A lost legacy upload must not resolve to a file in another directory.
	missing := domain.ObjectRecord{Bucket: "videos", RemoteBucket: "storage", RemoteKey: "legacy", ChecksumSHA256: "x"}
	if got := read(missing); got != "error" {
		t.Errorf("lost legacy upload resolved to %q", got)
	}
	if err := adapter.Delete(t.Context(), account, missing); err != nil || read(domain.ObjectRecord{Bucket: "storage", RemoteBucket: "storage", RemoteKey: "legacy"}) != "another bucket's object" {
		t.Errorf("deleting a lost upload touched another object: %v", err)
	}
	write("archive/imported", "external")
	if got := read(domain.ObjectRecord{Bucket: "catalog", RemoteBucket: "archive", RemoteKey: "imported"}); got != "external" {
		t.Errorf("mapped import = %q", got)
	}
}
