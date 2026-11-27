package store

import (
	"errors"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestNoRowIsAddedToAMissingBucket(t *testing.T) {
	s := newBindingStore(t)
	ctx := t.Context()
	tests := []struct {
		name  string
		write func(bucket string) error
		count string
	}{
		{name: "migration job", count: "migration_jobs", write: func(bucket string) error {
			return s.CreateMigrationJob(ctx, domain.MigrationJob{ID: "m-" + bucket, Bucket: bucket, SourceProviderID: "p", TargetProviderID: "q", Mode: domain.MigrationModeCopy})
		}},
		{name: "repair job", count: "repair_jobs", write: func(bucket string) error {
			return s.CreateRepairJob(ctx, domain.RepairJob{ID: "r-" + bucket, Bucket: bucket})
		}},
		{name: "inventory job", count: "inventory_jobs", write: func(bucket string) error {
			return s.CreateInventoryJob(ctx, domain.InventoryJob{ID: "i-" + bucket, Bucket: bucket, ProviderAccountID: "p", RemoteBucket: "b", Mode: domain.InventoryModeImport})
		}},
		{name: "notifications", count: "bucket_notifications", write: func(bucket string) error {
			return s.ReplaceBucketNotifications(ctx, bucket, []domain.BucketNotification{{ID: "n-" + bucket, HookID: "h", Event: "object.created"}})
		}},
	}
	if err := s.UpsertHook(ctx, domain.Hook{ID: "h", Name: "h", Kind: domain.HookKindHTTP, URL: "https://example.invalid", Method: "POST"}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.write("gone"); !errors.Is(err, ErrNoSuchBucket) {
				t.Errorf("write into a missing bucket = %v, want ErrNoSuchBucket", err)
			}
			var rows int
			if err := s.queryRow(ctx, `SELECT COUNT(*) FROM `+tt.count+` WHERE bucket = ?`, "gone").Scan(&rows); err != nil || rows != 0 {
				t.Errorf("rows=%d err=%v, want none", rows, err)
			}
			if err := tt.write("b"); err != nil {
				t.Fatalf("write into an existing bucket: %v", err)
			}
		})
	}
}
