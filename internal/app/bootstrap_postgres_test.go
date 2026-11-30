package app

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
)

// Instances that start together must all come up, whether or not the
// configuration file changes a bucket.
func TestPostgresConcurrentBootstrapIntegration(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" || dsn == "" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 and POSTGRES_DSN to run")
	}
	const instances, rounds = 32, 5
	prefix := fmt.Sprintf("boot-%d-", time.Now().UnixNano())
	// Each round of a changed configuration sets another retention.
	configuration := func(retention int) config.Config {
		versioning := true
		cfg := config.Config{
			Server: config.ServerConfig{Addr: ":0", DataDir: t.TempDir(), MasterKey: "blob-master"},
			S3:     config.S3Config{AccessKey: "ak", SecretKey: "sk"},
			Store:  config.StoreConfig{Kind: "postgres", Postgres: config.PostgresStoreConfig{DSN: dsn, MaxOpenConns: 2, MaxIdleConns: 2}},
		}
		for i := range 3 {
			cfg.Buckets = append(cfg.Buckets, config.BucketConfig{Name: fmt.Sprintf("%s%d", prefix, i), VersioningEnabled: &versioning, TrashRetentionDays: &retention})
		}
		return cfg
	}
	services := make([]*Service, instances)
	for i := range services {
		svc, err := NewService(t.Context(), configuration(1))
		if err != nil {
			t.Fatal(err)
		}
		svc.cancelWorkers()
		svc.workerWG.Wait()
		t.Cleanup(func() { _ = svc.Close() })
		services[i] = svc
	}
	bootstrapAll := func(t *testing.T, cfg config.Config) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		start := make(chan struct{})
		errs := make(chan error, instances)
		var running sync.WaitGroup
		for _, svc := range services {
			running.Go(func() {
				<-start
				errs <- svc.Bootstrap(ctx, cfg)
			})
		}
		began := time.Now()
		close(start)
		running.Wait()
		close(errs)
		failures := 0
		var last error
		for err := range errs {
			if err != nil {
				failures++
				last = err
			}
		}
		t.Logf("%d of %d Bootstraps failed after %s", failures, instances, time.Since(began).Round(time.Millisecond))
		if failures > 0 {
			t.Errorf("%d of %d Bootstraps failed, for example: %v", failures, instances, last)
		}
	}

	t.Run("unchanged", func(t *testing.T) {
		before := storedBucket(t, services[0], prefix+"0").UpdatedAt
		for range rounds {
			bootstrapAll(t, configuration(1))
		}
		if after := storedBucket(t, services[0], prefix+"0").UpdatedAt; !after.Equal(before) {
			t.Errorf("updated_at moved from %s to %s", before, after)
		}
	})
	t.Run("changed", func(t *testing.T) {
		for round := range rounds {
			bootstrapAll(t, configuration(round+2))
			for i := range 3 {
				if got := storedBucket(t, services[0], fmt.Sprintf("%s%d", prefix, i)).TrashRetentionDays; got != round+2 {
					t.Errorf("retention = %d, want %d", got, round+2)
				}
			}
		}
	})
}
