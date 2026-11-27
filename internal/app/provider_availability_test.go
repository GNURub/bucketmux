package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	placement "github.com/gnurub/bucketmux/internal/router"
)

// A 403 may concern one object only, so it must not disable a provider until
// somebody runs a health check.
func TestRejectedCredentialsDoNotDisableAProviderForever(t *testing.T) {
	dataDir := t.TempDir()
	kind := domain.ProviderKind("test-forbidden")
	svc, err := NewService(context.Background(), config.Config{
		Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "forbidden.db"), MasterKey: "test-master-key"},
		S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
		Buckets:   []config.BucketConfig{{Name: "images"}},
		Providers: []config.ProviderConfig{{ID: "only", Name: "Only", Kind: string(kind), Bucket: "images", CapacityBytes: 100, Enabled: new(true)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	adapter := &failoverAdapter{failure: &provider.Error{Op: "put", Kind: provider.FailureCredentials, StatusCode: 403, Err: fmt.Errorf("AccessDenied")}}
	svc.Providers = provider.NewRegistry(provider.Entry(kind, adapter))
	put := func(key string) error {
		_, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: key, Size: 1}, strings.NewReader("x"))
		return err
	}
	if err := put("denied"); err == nil {
		t.Fatal("expected the write to fail")
	}
	account, err := svc.Store.GetProvider(t.Context(), "only")
	if err != nil {
		t.Fatal(err)
	}
	if wait := time.Until(account.UnavailableUntil); account.AvailabilityStatus != string(provider.FailureCredentials) || wait <= 0 || wait > 15*time.Minute {
		t.Fatalf("status = %q, unavailable for %s", account.AvailabilityStatus, wait)
	}
	adapter.failure = nil
	if err := put("during"); !errors.Is(err, placement.ErrNoProviderAvailable) {
		t.Fatalf("during the pause: %v", err)
	}
	if err := svc.Store.MarkProviderUnavailable(t.Context(), "only", string(provider.FailureCredentials), "denied", time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := put("after"); err != nil {
		t.Fatalf("after the pause: %v", err)
	}
}

// Releases before generated keys stored local uploads below the logical bucket,
// and generated keys live below the remote bucket directory.
func TestLocalQuotaReconciliationCountsEveryBucketDirectory(t *testing.T) {
	for name, remoteBucket := range map[string]string{"configured remote bucket": "remote", "no remote bucket": ""} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			root := filepath.Join(dataDir, "disk")
			svc, err := NewService(context.Background(), config.Config{
				Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "usage.db"), MasterKey: "test-master-key"},
				S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
				Buckets:   []config.BucketConfig{{Name: "images"}},
				Providers: []config.ProviderConfig{{ID: "disk", Name: "Disk", Kind: string(domain.ProviderKindLocal), Bucket: remoteBucket, Enabled: new(true), Settings: map[string]string{"path": root}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = svc.Close() })
			if _, err := svc.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "new", Size: 5}, strings.NewReader("12345")); err != nil {
				t.Fatal(err)
			}
			for path, content := range map[string]string{
				"images/legacy.txt":                   "abc",
				"documents/nested/old":                "defg",
				"images/.bucketmux-upload-123456.tmp": "in progress",
			} {
				full := filepath.Join(root, filepath.FromSlash(path))
				if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			quota, err := svc.ReconcileProviderQuota(t.Context(), "disk")
			if err != nil {
				t.Fatal(err)
			}
			account, err := svc.Store.GetProvider(t.Context(), "disk")
			if err != nil {
				t.Fatal(err)
			}
			if account.UsedBytes != 12 {
				t.Fatalf("used = %d, want 12 (quota %+v)", account.UsedBytes, quota)
			}
		})
	}
}

func TestProviderSettingsAreValidated(t *testing.T) {
	for name, tt := range map[string]struct {
		kind     domain.ProviderKind
		settings map[string]string
		ok       bool
	}{
		"multipart":               {domain.ProviderKindS3Compat, map[string]string{"multipart_threshold_bytes": "104857600", "multipart_part_size_bytes": "5242880", "request_timeout_seconds": "30", "stall_timeout_seconds": "60"}, true},
		"part too small":          {domain.ProviderKindS3Compat, map[string]string{"multipart_part_size_bytes": "1048576"}, false},
		"threshold not a number":  {domain.ProviderKindAzureBlob, map[string]string{"multipart_threshold_bytes": "big"}, false},
		"negative timeout":        {domain.ProviderKindS3Compat, map[string]string{"request_timeout_seconds": "-1"}, false},
		"vercel access":           {domain.ProviderKindVercelBlob, map[string]string{"access": "public"}, true},
		"vercel invalid access":   {domain.ProviderKindVercelBlob, map[string]string{"access": "pubic"}, false},
		"cloudinary delivery":     {domain.ProviderKindCloudinary, map[string]string{"delivery_type": "authenticated"}, true},
		"cloudinary bad delivery": {domain.ProviderKindCloudinary, map[string]string{"delivery_type": "secret"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateProviderSettings(tt.kind, tt.settings); (err == nil) != tt.ok {
				t.Errorf("error = %v, want ok=%v", err, tt.ok)
			}
		})
	}
}
