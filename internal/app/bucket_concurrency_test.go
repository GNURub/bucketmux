package app

import (
	"errors"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

func storedBucket(t *testing.T, svc *Service, name string) domain.Bucket {
	t.Helper()
	bucket, err := svc.Store.GetBucket(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// otherReplica shares the database and no in-process lock.
func otherReplica(svc *Service) *Service {
	return &Service{Store: svc.Store, Secrets: svc.Secrets, Providers: svc.Providers, Router: svc.Router, Config: svc.Config}
}

var expireTmp = domain.LifecycleRule{ID: "tmp", Prefix: "tmp/", ExpireAfterDays: 3, Enabled: true}

func TestSavingAStaleBucketDoesNotRevertAConcurrentChange(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	stale := storedBucket(t, svc, "images")
	if _, err := otherReplica(svc).SetBucketLifecycleRules(t.Context(), "images", []domain.LifecycleRule{expireTmp}); err != nil {
		t.Fatal(err)
	}
	stale.VersioningEnabled = true
	if err := svc.SaveBucket(t.Context(), stale); !errors.Is(err, store.ErrBucketChanged) {
		t.Fatalf("SaveBucket(stale) error = %v, want ErrBucketChanged", err)
	}
	if got := storedBucket(t, svc, "images"); !slices.Equal(got.LifecycleRules, []domain.LifecycleRule{expireTmp}) || got.VersioningEnabled {
		t.Fatalf("bucket = %+v", got)
	}
}

func TestModifyBucketAppliesItsChangeOnTopOfAConcurrentOne(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	calls := 0
	err := svc.ModifyBucket(t.Context(), "images", func(bucket *domain.Bucket) {
		if calls++; calls == 1 {
			if _, err := otherReplica(svc).SetBucketLifecycleRules(t.Context(), "images", []domain.LifecycleRule{expireTmp}); err != nil {
				t.Fatal(err)
			}
		}
		bucket.VersioningEnabled = true
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := storedBucket(t, svc, "images"); !got.VersioningEnabled || !slices.Equal(got.LifecycleRules, []domain.LifecycleRule{expireTmp}) || calls != 2 {
		t.Fatalf("calls = %d bucket = %+v", calls, got)
	}
}

func TestReplacingLifecycleRulesRefusesAStaleExpectation(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	if _, err := otherReplica(svc).SetBucketLifecycleRules(t.Context(), "images", []domain.LifecycleRule{expireTmp}); err != nil {
		t.Fatal(err)
	}
	mine := []domain.LifecycleRule{{ID: "mine", ExpireAfterDays: 9, Enabled: true}}
	if _, err := svc.ReplaceBucketLifecycleRules(t.Context(), "images", nil, mine); !errors.Is(err, store.ErrBucketChanged) {
		t.Fatalf("ReplaceBucketLifecycleRules() error = %v, want ErrBucketChanged", err)
	}
	both := []domain.LifecycleRule{expireTmp, mine[0]}
	bucket, err := svc.ReplaceBucketLifecycleRules(t.Context(), "images", []domain.LifecycleRule{expireTmp}, both)
	if err != nil || !slices.Equal(bucket.LifecycleRules, both) || !slices.Equal(storedBucket(t, svc, "images").LifecycleRules, both) {
		t.Fatalf("ReplaceBucketLifecycleRules() = %+v, %v", bucket, err)
	}
}

func TestEveryBucketWritePathValidatesNewLifecycleRules(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	for name, rules := range map[string][]domain.LifecycleRule{
		"duplicate id": {expireTmp, expireTmp},
		"no period":    {{ID: "idle", Enabled: true}},
		"no id":        {{ExpireAfterDays: 1}},
	} {
		saved := storedBucket(t, svc, "images")
		saved.LifecycleRules = rules
		if err := svc.SaveBucket(t.Context(), saved); !errors.Is(err, ErrInvalidBucketState) {
			t.Errorf("%s: SaveBucket() error = %v", name, err)
		}
		if _, err := svc.CreateBucket(t.Context(), domain.Bucket{Name: "fresh", LifecycleRules: rules}); !errors.Is(err, ErrInvalidBucketState) {
			t.Errorf("%s: CreateBucket() error = %v", name, err)
		}
		if _, err := svc.SetBucketLifecycleRules(t.Context(), "images", rules); !errors.Is(err, ErrInvalidBucketState) {
			t.Errorf("%s: SetBucketLifecycleRules() error = %v", name, err)
		}
	}
}

// Rules that older releases stored must neither block other settings nor the
// repair of one rule at a time.
func TestStoredLegacyRulesDoNotBlockLaterChanges(t *testing.T) {
	svc, _ := newBlobTestService(t, nil)
	legacy := []domain.LifecycleRule{{ID: "idle", Enabled: true}, expireTmp, expireTmp}
	bucket := storedBucket(t, svc, "images")
	bucket.LifecycleRules = legacy
	if err := svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	edited := storedBucket(t, svc, "images")
	edited.VersioningEnabled = true
	if err := svc.SaveBucket(t.Context(), edited); err != nil {
		t.Fatalf("SaveBucket() of a legacy bucket error = %v", err)
	}
	if _, err := svc.SetBucketLifecycleRules(t.Context(), "images", legacy[:2]); err != nil {
		t.Fatalf("removing one legacy rule error = %v", err)
	}
}
