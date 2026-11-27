package app

import (
	"errors"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// A period beyond the retention limit overflows time.Duration, which turns an
// expiry cutoff into a future date: everything would expire at once.
func TestSaveBucketRefusesOverflowingPeriods(t *testing.T) {
	for name, bucket := range map[string]domain.Bucket{
		"expiry":          {Name: "periods", LifecycleRules: []domain.LifecycleRule{{ID: "r", ExpireAfterDays: 200000, Enabled: true}}},
		"trash purge":     {Name: "periods", LifecycleRules: []domain.LifecycleRule{{ID: "r", PurgeTrashAfterDays: 200000, Enabled: true}}},
		"trash retention": {Name: "periods", TrashEnabled: true, TrashRetentionDays: 200000},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newDeleteService(t)
			if err := svc.SaveBucket(t.Context(), bucket); !errors.Is(err, ErrInvalidBucketState) {
				t.Fatalf("err=%v, want ErrInvalidBucketState", err)
			}
		})
	}
}

func TestSetBucketLifecycleRules(t *testing.T) {
	svc := newDeleteService(t)
	before := domain.Bucket{Name: "life", VersioningEnabled: true, TrashEnabled: true, TrashRetentionDays: 9}
	if err := svc.SaveBucket(t.Context(), before); err != nil {
		t.Fatal(err)
	}

	for name, rules := range map[string][]domain.LifecycleRule{
		"no id":         {{ExpireAfterDays: 1, Enabled: true}},
		"duplicate id":  {{ID: "a", ExpireAfterDays: 1}, {ID: "a", ExpireAfterDays: 2}},
		"no action":     {{ID: "a", Enabled: true}},
		"negative days": {{ID: "a", ExpireAfterDays: -1, PurgeTrashAfterDays: 3}},
		"too many days": {{ID: "a", ExpireAfterDays: domain.MaxRetentionDays + 1}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := svc.SetBucketLifecycleRules(t.Context(), "life", rules); !errors.Is(err, ErrInvalidBucketState) {
				t.Fatalf("err=%v, want ErrInvalidBucketState", err)
			}
		})
	}

	rules := []domain.LifecycleRule{{ID: "tmp", Prefix: "tmp/", ExpireAfterDays: 3, Enabled: true}}
	if _, err := svc.SetBucketLifecycleRules(t.Context(), "life", rules); err != nil {
		t.Fatal(err)
	}
	stored, err := svc.Store.GetBucket(t.Context(), "life")
	if err != nil || len(stored.LifecycleRules) != 1 || stored.LifecycleRules[0] != rules[0] || !stored.VersioningEnabled || !stored.TrashEnabled || stored.TrashRetentionDays != 9 {
		t.Fatalf("stored=%+v err=%v", stored, err)
	}
	if _, err := svc.SetBucketLifecycleRules(t.Context(), "life", nil); err != nil {
		t.Fatal(err)
	}
	if stored, err = svc.Store.GetBucket(t.Context(), "life"); err != nil || len(stored.LifecycleRules) != 0 {
		t.Fatalf("stored=%+v err=%v", stored, err)
	}

	if _, err := svc.SetBucketLifecycleRules(t.Context(), "ghost", rules); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("err=%v, want ErrNoSuchBucket", err)
	}
	if _, err := svc.Store.GetBucket(t.Context(), "ghost"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("configuring lifecycle rules must not create a bucket: %v", err)
	}
}
