package app

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/store"
)

// fullBucketConfig sets every bucket setting a configuration file can.
func fullBucketConfig() config.BucketConfig {
	enabled, mode, days, trashDays := true, "governance", 3, 0
	return config.BucketConfig{
		Name: "images", VersioningEnabled: &enabled, TrashEnabled: &enabled, TrashRetentionDays: &trashDays,
		ObjectLockEnabled: &enabled, DefaultRetentionMode: &mode, DefaultRetentionDays: &days,
		LifecycleRules: []config.LifecycleRuleConfig{{ID: "tmp", Prefix: "tmp/", ExpireAfterDays: 1, Enabled: true}},
		Placement:      placementConfig(pairedPlacement()),
	}
}

// touchBucket writes the stored settings again, as another instance would, which
// moves updated_at and makes a conditional write of an earlier read fail.
func touchBucket(t *testing.T, svc *Service, name string) {
	t.Helper()
	if written, err := svc.Store.UpdateBucket(t.Context(), storedBucket(t, svc, name)); err != nil || !written {
		t.Fatal(written, err)
	}
}

// Instances that start together read the same settings. Writing them again when
// nothing changes makes each of them invalidate what the others read.
func TestBootstrapDoesNotWriteAnUnchangedBucket(t *testing.T) {
	for _, tt := range []struct {
		name   string
		bucket config.BucketConfig
	}{
		{name: "name only", bucket: config.BucketConfig{Name: "images"}},
		{name: "every setting", bucket: fullBucketConfig()},
		{name: "empty lists", bucket: config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{}, LifecycleRules: []config.LifecycleRuleConfig{}}},
		{name: "legacy targets", bucket: config.BucketConfig{Name: "images", ReplicationProviderIDs: []string{"c", "d"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := newBlobTestService(t, placementProviders(), tt.bucket)
			before := storedBucket(t, svc, "images")
			writes := 0
			svc.onBucketRead = func() { writes++ }
			if err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{tt.bucket}}); err != nil {
				t.Fatal(err)
			}
			if after := storedBucket(t, svc, "images"); !after.UpdatedAt.Equal(before.UpdatedAt) {
				t.Fatalf("updated_at moved from %s to %s", before.UpdatedAt, after.UpdatedAt)
			}
			if writes != 0 {
				t.Fatalf("Bootstrap tried %d writes", writes)
			}
		})
	}
}

// A real change must survive losing more often than a request would retry.
func TestBootstrapOutlastsAWriterThatKeepsWinningForAWhile(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	const losses = 3 * maxCommitAttempts
	reads := 0
	svc.onBucketRead = func() {
		if reads++; reads <= losses {
			touchBucket(t, svc, "images")
		}
	}
	var waited []int
	svc.bootstrapRetryDelay = func(attempt int) time.Duration {
		waited = append(waited, attempt)
		return 0
	}
	versioning := true
	if err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{{Name: "images", VersioningEnabled: &versioning}}}); err != nil {
		t.Fatal(err)
	}
	if !storedBucket(t, svc, "images").VersioningEnabled {
		t.Fatal("the change was lost")
	}
	if len(waited) != losses || waited[0] != 1 || waited[len(waited)-1] != losses {
		t.Fatalf("waits = %v, want one per lost write", waited)
	}
}

// Another instance that applies the same file ends the contention: there is
// nothing left to write.
func TestBootstrapStopsWhenAnotherInstanceAppliedTheSameChange(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	writes := 0
	svc.onBucketRead = func() {
		writes++
		bucket := storedBucket(t, svc, "images")
		bucket.VersioningEnabled = true
		if written, err := svc.Store.UpdateBucket(t.Context(), bucket); err != nil || !written {
			t.Fatal(written, err)
		}
	}
	svc.bootstrapRetryDelay = func(int) time.Duration { return 0 }
	versioning := true
	if err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{{Name: "images", VersioningEnabled: &versioning}}}); err != nil {
		t.Fatal(err)
	}
	if writes != 1 {
		t.Fatalf("Bootstrap tried %d writes, want only the lost one", writes)
	}
}

func TestBootstrapGivesUpOnABucketThatNeverStopsChanging(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	reads := 0
	svc.onBucketRead = func() {
		reads++
		touchBucket(t, svc, "images")
	}
	svc.bootstrapRetryDelay = func(int) time.Duration { return 0 }
	versioning := true
	err := svc.Bootstrap(t.Context(), config.Config{Buckets: []config.BucketConfig{{Name: "images", VersioningEnabled: &versioning}}})
	if !errors.Is(err, store.ErrBucketChanged) || !strings.Contains(err.Error(), "kept changing") {
		t.Fatalf("err = %v", err)
	}
	if reads != maxBootstrapAttempts {
		t.Fatalf("writes = %d, want %d", reads, maxBootstrapAttempts)
	}
}

func TestBootstrapStopsWaitingWhenItsContextEnds(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	svc.onBucketRead = func() { touchBucket(t, svc, "images") }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits := 0
	// The wait would take an hour: only the cancellation can end it.
	svc.bootstrapRetryDelay = func(int) time.Duration {
		waits++
		cancel()
		return time.Hour
	}
	versioning := true
	err := svc.Bootstrap(ctx, config.Config{Buckets: []config.BucketConfig{{Name: "images", VersioningEnabled: &versioning}}})
	if !errors.Is(err, context.Canceled) || waits != 1 {
		t.Fatalf("err = %v after %d waits, want context.Canceled after 1", err, waits)
	}
}

func TestBootstrapRetryDelayIsJitteredAndBounded(t *testing.T) {
	seen := map[time.Duration]bool{}
	for attempt := 1; attempt <= maxBootstrapAttempts; attempt++ {
		for range 20 {
			delay := bootstrapBackoff(attempt)
			if delay <= 0 || delay > maxBootstrapRetryDelay {
				t.Fatalf("delay of attempt %d = %s", attempt, delay)
			}
			if attempt == 1 && delay > firstBootstrapRetryDelay {
				t.Fatalf("first delay = %s", delay)
			}
			seen[delay] = true
		}
	}
	if len(seen) < 100 {
		t.Fatalf("only %d distinct delays", len(seen))
	}
}
