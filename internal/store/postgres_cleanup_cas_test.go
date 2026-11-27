package store

import (
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestPostgresProviderCleanupsAndBucketCASIntegration(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" || dsn == "" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 and POSTGRES_DSN to run")
	}
	s := freshPostgres(t, dsn)()
	ctx := t.Context()
	now := time.Now().UTC()
	for i, job := range []domain.BlobCleanup{
		{ID: "a1", ProviderAccountID: "a", Size: 3}, {ID: "a2", ProviderAccountID: "a", Size: 4},
		{ID: "b1", ProviderAccountID: "b", Size: 5},
	} {
		job.NextAttemptAt = now.Add(time.Duration(i-10) * time.Minute)
		if err := s.ScheduleBlobCleanup(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	providers, err := s.ListDueBlobCleanupProviders(ctx, now)
	slices.Sort(providers)
	if err != nil || !slices.Equal(providers, []string{"a", "b"}) {
		t.Fatalf("providers=%v err=%v", providers, err)
	}
	// The older cleanups of "a" must not hide those of "b" behind the limit.
	due, err := s.ListDueBlobCleanups(ctx, "b", now, 1)
	if err != nil || len(due) != 1 || due[0].ID != "b1" {
		t.Fatalf("due=%+v err=%v", due, err)
	}
	if size, err := s.ReclaimableBlobBytes(ctx, "a"); err != nil || size != 7 {
		t.Fatalf("reclaimable=%d err=%v", size, err)
	}
	if size, err := s.ReclaimableBlobBytes(ctx, "none"); err != nil || size != 0 {
		t.Fatalf("reclaimable=%d err=%v", size, err)
	}

	if _, err := s.CreateBucket(ctx, domain.Bucket{Name: "cas"}); err != nil {
		t.Fatal(err)
	}
	stale, err := s.GetBucket(ctx, "cas")
	if err != nil {
		t.Fatal(err)
	}
	rules, stored, err := s.BucketLifecycleRules(ctx, "cas")
	if err != nil || len(rules) != 0 {
		t.Fatalf("rules=%v err=%v", rules, err)
	}
	next := []domain.LifecycleRule{{ID: "r", ExpireAfterDays: 1}}
	if ok, err := s.UpdateBucketLifecycleRules(ctx, "cas", next, stored); err != nil || !ok {
		t.Fatalf("update=%v err=%v", ok, err)
	}
	if ok, err := s.UpdateBucketLifecycleRules(ctx, "cas", nil, stored); err != nil || ok {
		t.Fatalf("stale rules update=%v err=%v", ok, err)
	}
	stale.VersioningEnabled = true
	if ok, err := s.UpdateBucket(ctx, stale); err != nil || ok {
		t.Fatalf("stale bucket update=%v err=%v", ok, err)
	}
	fresh, err := s.GetBucket(ctx, "cas")
	if err != nil {
		t.Fatal(err)
	}
	fresh.VersioningEnabled = true
	if ok, err := s.UpdateBucket(ctx, fresh); err != nil || !ok {
		t.Fatalf("fresh bucket update=%v err=%v", ok, err)
	}
	if got, err := s.GetBucket(ctx, "cas"); err != nil || !got.VersioningEnabled || !slices.Equal(got.LifecycleRules, next) {
		t.Fatalf("bucket=%+v err=%v", got, err)
	}
	if _, _, err := s.BucketLifecycleRules(ctx, "ghost"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("error=%v", err)
	}
	if records, err := s.ListBucketTrashObjects(ctx, "cas", "pre/", 10); err != nil || len(records) != 0 {
		t.Fatalf("trash=%v err=%v", records, err)
	}
}
