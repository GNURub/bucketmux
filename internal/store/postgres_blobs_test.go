package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// TestPostgresLargeByteValuesAndBlobChanges also covers upgraded databases:
// point POSTGRES_DSN at a database created by an older release.
func TestPostgresLargeByteValuesAndBlobChanges(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("POSTGRES_DSN is required")
	}
	cfg := config.PostgresStoreConfig{DSN: dsn, MaxOpenConns: 10, MaxIdleConns: 5}
	first, err := OpenPostgres(cfg)
	if err != nil {
		t.Fatalf("OpenPostgres() error = %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// The second open proves that the upgrade is idempotent.
	s, err := OpenPostgres(cfg)
	if err != nil {
		t.Fatalf("reopen error = %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	for _, entry := range byteColumns {
		for _, column := range entry.columns {
			var dataType string
			if err := s.queryRow(ctx, `SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ? AND column_name = ?`, entry.table, column).Scan(&dataType); err != nil || dataType != "bigint" {
				t.Errorf("%s.%s type=%q err=%v, want bigint", entry.table, column, dataType, err)
			}
		}
	}

	const large = int64(5) << 30
	suffix := fmt.Sprintf("%d", time.Now().UTC().UnixNano())
	providerID, bucket := "pg-large-"+suffix, "pg-large-bucket-"+suffix
	if err := s.UpsertProvider(ctx, domain.ProviderAccount{ID: providerID, Name: providerID, Kind: domain.ProviderKindS3Compat, Bucket: "remote", CapacityBytes: 100 * large, Enabled: true}); err != nil {
		t.Fatalf("UpsertProvider() error = %v", err)
	}
	if _, err := s.CreateBucket(ctx, domain.Bucket{Name: bucket}); err != nil {
		t.Fatal(err)
	}
	reservation := domain.ProviderReservation{ID: "res-" + suffix, ProviderAccountID: providerID, Bytes: large}
	if ok, err := s.ReserveProviderCapacity(ctx, reservation, 0, 50*large, "2026-01"); err != nil || !ok {
		t.Fatalf("ReserveProviderCapacity() = %v, %v", ok, err)
	}
	intent := "intent-" + suffix
	if err := s.CreateBlobIntent(ctx, domain.BlobCleanup{ID: intent, ProviderAccountID: providerID, Bucket: bucket, Key: "big", RemoteBucket: "remote", RemoteKey: "bucketmux-blobs/v1/x/" + suffix, NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitProviderReservationForBlob(ctx, reservation.ID, large, intent); err != nil {
		t.Fatalf("CommitProviderReservationForBlob() error = %v", err)
	}
	object := domain.ObjectRecord{Bucket: bucket, Key: "big", ProviderAccountID: providerID, RemoteBucket: "remote", RemoteKey: "bucketmux-blobs/v1/x/" + suffix, Size: large, Generation: "g1", VersionID: "v1", ReplicaStatus: "pending"}
	if _, err := s.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: "big", Next: &object, AddVersions: []domain.ObjectRecord{object}, ReplicaTargets: []string{"other"}, IntentID: intent}); err != nil {
		t.Fatalf("ApplyObjectChange(create) error = %v", err)
	}
	stored, err := s.GetObject(ctx, bucket, "big")
	if err != nil || stored.Size != large || stored.Generation != "g1" {
		t.Fatalf("GetObject() = %+v, %v", stored, err)
	}
	stale := stored
	stale.Generation = "stale"
	if _, err := s.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: "big", Current: &stale}); !errors.Is(err, ErrGenerationConflict) {
		t.Fatalf("stale change error = %v", err)
	}
	trash := domain.TrashRecord{ID: "trash-" + suffix, Object: stored, DeletedAt: time.Now(), PurgeAfter: time.Now()}
	cleanups, err := s.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: "big", Current: &stored, AddTrash: &trash})
	if err != nil || len(cleanups) != 1 {
		t.Fatalf("ApplyObjectChange(trash) = %v, %v", cleanups, err)
	}
	if page, err := s.ListTrashObjectsDue(ctx, time.Now().Add(time.Hour), domain.TrashRecord{}, 1000); err != nil || len(page) == 0 {
		t.Fatalf("ListTrashObjectsDue() = %d, %v", len(page), err)
	}
	references, err := s.BlobReferences(ctx, []string{stored.RemoteKey}, suffix)
	if err != nil || len(references) != 2 {
		t.Fatalf("BlobReferences() = %+v, %v", references, err)
	}
	job, err := s.GetBlobCleanup(ctx, cleanups[0])
	if err != nil || job.Size != large {
		t.Fatalf("GetBlobCleanup() = %+v, %v", job, err)
	}
	claimed, ok, err := s.ClaimBlobCleanup(ctx, job, time.Now().Add(time.Minute))
	if err != nil || !ok {
		t.Fatalf("ClaimBlobCleanup() = %v, %v", ok, err)
	}
	if err := s.CompleteBlobCleanup(ctx, claimed, true); err != nil {
		t.Fatalf("CompleteBlobCleanup() error = %v", err)
	}
	account, err := s.GetProvider(ctx, providerID)
	if err != nil || account.UsedBytes != 0 || account.CapacityBytes != 100*large || account.MonthlyUploadedBytes != large {
		t.Fatalf("account = %+v, %v", account, err)
	}
	if err := s.AddProviderUsage(ctx, providerID, large); err != nil {
		t.Fatalf("AddProviderUsage() error = %v", err)
	}
	if err := s.SetProviderRemoteQuota(ctx, providerID, 10*large, 3*large, "test", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertObjectReplica(ctx, domain.ObjectReplica{Bucket: bucket, Key: "big", ProviderAccountID: providerID, Size: large, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RemoveObjectReplica(ctx, bucket, "big", providerID); err != nil {
		t.Fatal(err)
	}
	again := stored
	if err := s.PutObject(ctx, again); err != nil {
		t.Fatal(err)
	}
	usage, err := s.ListProviderBucketUsage(ctx)
	if err != nil {
		t.Fatalf("ListProviderBucketUsage() error = %v", err)
	}
	found := false
	for _, row := range usage {
		found = found || row.Bucket == bucket && row.Bytes == large
	}
	if !found {
		t.Errorf("usage does not report %d bytes: %+v", large, usage)
	}
}
