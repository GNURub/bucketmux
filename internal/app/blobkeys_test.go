package app

import (
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

func newBlobTestService(t *testing.T, providers []config.ProviderConfig, buckets ...config.BucketConfig) (*Service, string) {
	t.Helper()
	dataDir := t.TempDir()
	if providers == nil {
		providers = []config.ProviderConfig{localProviderConfig("local", 1)}
	}
	if buckets == nil {
		buckets = []config.BucketConfig{{Name: "images"}, {Name: "videos"}}
	}
	svc, err := NewService(context.Background(), config.Config{
		Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "store.db"), MasterKey: "blob-master"},
		S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
		Buckets:   buckets,
		Providers: providers,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Workers are stopped so that tests drive background work deterministically.
	svc.cancelWorkers()
	svc.workerWG.Wait()
	t.Cleanup(func() { _ = svc.Close() })
	return svc, dataDir
}

func localProviderConfig(id string, priority int) config.ProviderConfig {
	// A relative path is resolved under the data directory.
	return config.ProviderConfig{ID: id, Name: id, Kind: string(domain.ProviderKindLocal), Bucket: "storage", CapacityBytes: 1 << 30, Priority: priority, Enabled: new(true), Settings: map[string]string{"path": "providers/" + id}}
}

func putString(t *testing.T, svc *Service, bucket, key, content string) domain.ObjectRecord {
	t.Helper()
	object, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: bucket, Key: key, Size: int64(len(content)), ContentType: "text/plain"}, strings.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject(%s/%q) error = %v", bucket, key, err)
	}
	return object
}

func assertContent(t *testing.T, svc *Service, bucket, key, want string) {
	t.Helper()
	body, _, err := svc.GetObject(t.Context(), bucket, key)
	if err != nil {
		t.Errorf("GetObject(%s/%q) error = %v", bucket, key, err)
		return
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	if err != nil || string(data) != want {
		t.Errorf("GetObject(%s/%q) = %q err=%v, want %q", bucket, key, data, err, want)
	}
}

// providerFiles returns the content of every file stored below the local
// provider id.
func providerFiles(t *testing.T, dataDir, id string) []string {
	t.Helper()
	var contents []string
	err := filepath.WalkDir(filepath.Join(dataDir, "providers", id), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, readErr := os.ReadFile(path)
		contents = append(contents, string(data))
		return readErr
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return contents
}

func usedBytes(t *testing.T, svc *Service, id string) int64 {
	t.Helper()
	account, err := svc.Store.GetProvider(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if account.ReservedBytes != 0 {
		t.Errorf("provider %s reserved_bytes = %d, want 0", id, account.ReservedBytes)
	}
	return account.UsedBytes
}

func TestDistinctKeysNeverSharePhysicalBlobs(t *testing.T) {
	for _, tt := range []struct {
		name string
		keys []string
	}{
		{name: "trailing slash", keys: []string{"a", "a/"}},
		{name: "backslash", keys: []string{"a/b", `a\b`}},
		{name: "trailing space", keys: []string{"a", "a "}},
		{name: "double slash", keys: []string{"a/b", "a//b"}},
		{name: "file then directory", keys: []string{"a", "a/child"}},
		{name: "directory then file", keys: []string{"a/child", "a"}},
		{name: "long segment", keys: []string{strings.Repeat("x", 300), strings.Repeat("x", 300) + "y"}},
		{name: "dot segments", keys: []string{"b", "a/../b", "../b", "./b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, nil)
			for i, key := range tt.keys {
				content := "content-" + strings.Repeat("!", i+1)
				if _, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: key, ContentType: "text/plain"}, strings.NewReader(content)); err != nil {
					t.Fatalf("PutObject(%q) error = %v", key, err)
				}
			}
			for i, key := range tt.keys {
				assertContent(t, svc, "images", key, "content-"+strings.Repeat("!", i+1))
			}
			// Deleting one key must not touch the others.
			if err := svc.DeleteObject(t.Context(), "images", tt.keys[0]); err != nil {
				t.Fatalf("DeleteObject(%q) error = %v", tt.keys[0], err)
			}
			for i, key := range tt.keys[1:] {
				assertContent(t, svc, "images", key, "content-"+strings.Repeat("!", i+2))
			}
		})
	}
}
