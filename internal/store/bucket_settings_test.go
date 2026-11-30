package store

import (
	"reflect"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// Bootstrap skips the write of settings that SameBucketSettings calls the same,
// so a field it overlooks would never be applied. Every field of domain.Bucket
// must be listed here, or the test fails.
func TestSameBucketSettingsSeesEverySetting(t *testing.T) {
	base := func() domain.Bucket {
		return domain.Bucket{
			Name: "images", ReplicationEnabled: true, ReplicationProviderIDs: []string{"c"},
			TrashRetentionDays: 7, DefaultRetentionMode: "GOVERNANCE", DefaultRetentionDays: 1,
			LifecycleRules: []domain.LifecycleRule{{ID: "tmp", Prefix: "tmp/", ExpireAfterDays: 1, PurgeTrashAfterDays: 1, Enabled: true}},
			Placement: &domain.BucketPlacement{
				Strategy: domain.PlacementStrategyRendezvous,
				Shards:   []domain.PlacementShard{{Provider: "a", Weight: 1}},
				Replicas: []domain.PlacementReplicaRule{{From: []string{"a"}, To: []string{"c"}}},
			},
		}
	}
	changes := map[string][]func(*domain.Bucket){
		"Name":                   {func(b *domain.Bucket) { b.Name = "other" }},
		"ReplicationEnabled":     {func(b *domain.Bucket) { b.ReplicationEnabled = false }},
		"ReplicationProviderIDs": {func(b *domain.Bucket) { b.ReplicationProviderIDs = []string{"d"} }, func(b *domain.Bucket) { b.ReplicationProviderIDs = nil }},
		"VersioningEnabled":      {func(b *domain.Bucket) { b.VersioningEnabled = true }},
		"TrashEnabled":           {func(b *domain.Bucket) { b.TrashEnabled = true }},
		"TrashRetentionDays":     {func(b *domain.Bucket) { b.TrashRetentionDays = 8 }},
		"ObjectLockEnabled":      {func(b *domain.Bucket) { b.ObjectLockEnabled = true }},
		"DefaultRetentionMode":   {func(b *domain.Bucket) { b.DefaultRetentionMode = "COMPLIANCE" }},
		"DefaultRetentionDays":   {func(b *domain.Bucket) { b.DefaultRetentionDays = 2 }},
		"LifecycleRules": {
			func(b *domain.Bucket) { b.LifecycleRules[0].ID = "other" },
			func(b *domain.Bucket) { b.LifecycleRules[0].Prefix = "other/" },
			func(b *domain.Bucket) { b.LifecycleRules[0].ExpireAfterDays = 2 },
			func(b *domain.Bucket) { b.LifecycleRules[0].PurgeTrashAfterDays = 2 },
			func(b *domain.Bucket) { b.LifecycleRules[0].Enabled = false },
			func(b *domain.Bucket) { b.LifecycleRules = nil },
		},
		"Placement": {
			func(b *domain.Bucket) { b.Placement.Strategy = domain.PlacementStrategyPriority },
			func(b *domain.Bucket) { b.Placement.Shards[0].Provider = "b" },
			func(b *domain.Bucket) { b.Placement.Shards[0].Weight = 2 },
			func(b *domain.Bucket) { b.Placement.Replicas[0].From = nil },
			func(b *domain.Bucket) { b.Placement.Replicas[0].To = []string{"d"} },
			func(b *domain.Bucket) { b.Placement.Replicas = nil },
			func(b *domain.Bucket) { b.Placement = nil },
		},
		"CreatedAt": nil,
		"UpdatedAt": nil,
	}
	for field := range reflect.TypeFor[domain.Bucket]().Fields() {
		if _, listed := changes[field.Name]; !listed {
			t.Errorf("field %s is not covered: make sure SameBucketSettings compares it", field.Name)
		}
	}
	same := func(a, b domain.Bucket) bool {
		t.Helper()
		got, err := SameBucketSettings(a, b)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	for field, mutations := range changes {
		for i, change := range mutations {
			changed := base()
			change(&changed)
			if same(base(), changed) {
				t.Errorf("change %d of %s was not seen", i, field)
			}
		}
	}

	timed := base()
	timed.CreatedAt, timed.UpdatedAt = time.Unix(1, 0), time.Unix(2, 0)
	if !same(base(), timed) {
		t.Error("times are not settings")
	}
	if !same(domain.Bucket{Name: "images"}, domain.Bucket{Name: "images", ReplicationProviderIDs: []string{}, LifecycleRules: []domain.LifecycleRule{}}) {
		t.Error("empty and missing lists differ")
	}
	// An unset trash retention is stored as the default.
	if !same(domain.Bucket{Name: "images"}, domain.Bucket{Name: "images", TrashRetentionDays: domain.DefaultTrashRetentionDays}) {
		t.Error("an unset trash retention differs from the default that is stored")
	}
}
