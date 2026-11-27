package app

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

func readCurrent(t *testing.T, svc *Service, key string) string {
	t.Helper()
	body, _, err := svc.GetObject(t.Context(), "images", key)
	if err != nil {
		t.Fatalf("GetObject(%s) error = %v", key, err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestMoveMigrationKeepsBlobsReferencedByVersions(t *testing.T) {
	svc, cleanup := newMigrationTestService(t)
	defer cleanup()
	bucket, err := svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	bucket.VersioningEnabled = true
	if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	mustPutMigrationObject(t, svc, "locked.txt", "versioned")
	object, err := svc.Store.GetObject(t.Context(), "images", "locked.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Store.HydrateObjectAttributes(t.Context(), &object); err != nil {
		t.Fatal(err)
	}
	if err := svc.migrateObjectToProvider(t.Context(), object, "local-target", domain.MigrationModeMove); err != nil {
		t.Fatal(err)
	}
	body, _, err := svc.GetObjectVersion(t.Context(), "images", "locked.txt", object.VersionID)
	if err != nil {
		t.Fatalf("version blob was destroyed by the move: %v", err)
	}
	_ = body.Close()
	if got := readCurrent(t, svc, "locked.txt"); got != "versioned" {
		t.Fatalf("current=%q", got)
	}
}

// barrierAdapter makes two writers reach the provider before either commits,
// which forces both to pass any check made before the upload.
type barrierAdapter struct {
	provider.Adapter
	arrived *sync.WaitGroup
}

func (a barrierAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	stored, err := a.Adapter.Put(ctx, account, input, body)
	a.arrived.Done()
	a.arrived.Wait()
	return stored, err
}

// Two Service values over one database model two instances: they do not share
// in-process locks, so only the index commit can serialize them.
func TestConditionalWritesAreAtomicAcrossInstances(t *testing.T) {
	for _, name := range []string{"if-none-match", "if-match"} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			first, err := NewService(context.Background(), config.Config{
				Server:    config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "switcher.db"), MasterKey: "test-master-key"},
				S3:        config.S3Config{AccessKey: "ak", SecretKey: "sk"},
				Buckets:   []config.BucketConfig{{Name: "images"}},
				Providers: []config.ProviderConfig{{ID: "local", Name: "Local", Kind: string(domain.ProviderKindLocal), Bucket: "images", CapacityBytes: 1 << 20, Priority: 1, Enabled: new(true)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = first.Close() })
			condition := domain.WriteCondition{IfAbsent: true}
			if name == "if-match" {
				seed, err := first.PutObject(t.Context(), domain.PutObjectInput{Bucket: "images", Key: "cas.txt"}, strings.NewReader("seed"))
				if err != nil {
					t.Fatal(err)
				}
				condition = domain.WriteCondition{IfMatch: seed.ClientETag()}
			}
			arrived := &sync.WaitGroup{}
			arrived.Add(2)
			registry := provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(barrierAdapter{Adapter: provider.NewLocalAdapter(dataDir), arrived: arrived})))
			first.Providers = registry
			second := &Service{Store: first.Store, Secrets: first.Secrets, Providers: registry, Router: first.Router, Config: first.Config}
			errs := make([]error, 2)
			var wait sync.WaitGroup
			for i, svc := range []*Service{first, second} {
				wait.Go(func() {
					_, errs[i] = svc.PutObject(context.Background(), domain.PutObjectInput{Bucket: "images", Key: "cas.txt", Condition: condition}, strings.NewReader("writer-"+strconv.Itoa(i)))
				})
			}
			wait.Wait()
			winner := -1
			for i, err := range errs {
				switch {
				case err == nil:
					if winner >= 0 {
						t.Fatal("both writers succeeded")
					}
					winner = i
				case !errors.Is(err, ErrPreconditionFailed):
					t.Fatalf("writer %d error = %v", i, err)
				}
			}
			if winner < 0 {
				t.Fatalf("no winner: %v", errs)
			}
			first.Providers = provider.NewRegistry(provider.Entry(domain.ProviderKindLocal, provider.Adapter(provider.NewLocalAdapter(dataDir))))
			if got := readCurrent(t, first, "cas.txt"); got != "writer-"+strconv.Itoa(winner) {
				t.Fatalf("current=%q, winner=%d", got, winner)
			}
		})
	}
}

func TestBootstrapKeepsObjectLockConsistent(t *testing.T) {
	dataDir := t.TempDir()
	cfg := config.Config{
		Server: config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "switcher.db"), MasterKey: "test-master-key"},
		S3:     config.S3Config{AccessKey: "ak", SecretKey: "sk"},
	}
	svc, err := NewService(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []domain.Bucket{{Name: "persisted-inconsistent", ObjectLockEnabled: true}, {Name: "locked", ObjectLockEnabled: true, VersioningEnabled: true}} {
		if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Buckets = []config.BucketConfig{
		{Name: "new-lock", ObjectLockEnabled: new(true), VersioningEnabled: new(false)},
		{Name: "locked", ObjectLockEnabled: new(false), VersioningEnabled: new(false)},
	}
	restarted, err := NewService(context.Background(), cfg)
	if err != nil {
		t.Fatalf("restart must not be refused: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	for _, name := range []string{"new-lock", "locked"} {
		bucket, err := restarted.Store.GetBucket(t.Context(), name)
		if err != nil || !bucket.ObjectLockEnabled || !bucket.VersioningEnabled {
			t.Fatalf("%s = %+v err=%v", name, bucket, err)
		}
	}
}
