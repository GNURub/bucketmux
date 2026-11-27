package app

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// Whatever the interleaving, no object, version or upload may outlive its
// bucket.
func TestDeleteBucketNeverOrphansConcurrentWrites(t *testing.T) {
	svc := newDeleteService(t)
	for round := range 30 {
		name := "race-" + strconv.Itoa(round)
		if _, err := svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: name}); err != nil {
			t.Fatal(err)
		}
		var wait sync.WaitGroup
		var putErr, deleteErr error
		wait.Go(func() {
			_, putErr = svc.PutObject(context.Background(), domain.PutObjectInput{Bucket: name, Key: "k"}, strings.NewReader("x"))
		})
		wait.Go(func() { deleteErr = svc.DeleteBucket(context.Background(), name) })
		wait.Wait()
		if deleteErr != nil && !errors.Is(deleteErr, store.ErrBucketNotEmpty) {
			t.Fatalf("delete: %v", deleteErr)
		}
		if putErr != nil && !errors.Is(putErr, store.ErrNoSuchBucket) {
			t.Fatalf("put: %v", putErr)
		}
		_, bucketErr := svc.Store.GetBucket(t.Context(), name)
		_, objectErr := svc.Store.GetObject(t.Context(), name, "k")
		if objectErr == nil && bucketErr != nil {
			t.Fatalf("round %d: the object survived its bucket (put=%v delete=%v)", round, putErr, deleteErr)
		}
		if putErr == nil && objectErr != nil {
			t.Fatalf("round %d: an acknowledged write was lost: %v", round, objectErr)
		}
	}
}

// An instance that read the bucket before another one deleted it must not index
// anything into it.
func TestIndexWritesRequireTheBucket(t *testing.T) {
	svc := newDeleteService(t)
	if _, err := svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: "gone"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteBucket(t.Context(), "gone"); err != nil {
		t.Fatal(err)
	}
	record := domain.ObjectRecord{Bucket: "gone", Key: "k", ProviderAccountID: "local", Generation: "g"}
	for name, change := range map[string]store.ObjectChange{
		"object":        {Bucket: "gone", Key: "k", Next: &record},
		"delete marker": {Bucket: "gone", Key: "k", AddVersions: []domain.ObjectRecord{{Bucket: "gone", Key: "k", VersionID: "v", IsDeleteMarker: true}}},
		"trash":         {Bucket: "gone", Key: "k", AddTrash: &domain.TrashRecord{ID: "t", Object: record}},
	} {
		if _, err := svc.Store.ApplyObjectChange(t.Context(), change); !errors.Is(err, store.ErrNoSuchBucket) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if err := svc.Store.CreateMultipartUpload(t.Context(), domain.MultipartUpload{UploadID: "u", Bucket: "gone", Key: "k"}); !errors.Is(err, store.ErrNoSuchBucket) {
		t.Fatalf("upload: %v", err)
	}
	if imported, err := svc.Store.ImportObject(t.Context(), record, record.CreatedAt); imported || !errors.Is(err, store.ErrNoSuchBucket) {
		t.Fatalf("import: %v %v", imported, err)
	}
}

func TestDeleteBucketWaitsForPendingJobs(t *testing.T) {
	svc := newDeleteService(t)
	if _, err := svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: "busy"}); err != nil {
		t.Fatal(err)
	}
	job := domain.RepairJob{ID: "repair-1", Bucket: "busy", Status: domain.RepairStatusPending}
	if err := svc.Store.CreateRepairJob(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	if err := svc.Store.DeleteBucket(t.Context(), "busy"); !errors.Is(err, store.ErrBucketNotEmpty) {
		t.Fatalf("pending job: %v", err)
	}
	job.Status = domain.RepairStatusCompleted
	if err := svc.Store.UpdateRepairJob(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	if err := svc.Store.DeleteBucket(t.Context(), "busy"); err != nil {
		t.Fatalf("finished job: %v", err)
	}
}

func newDeleteService(t *testing.T) *Service {
	t.Helper()
	svc, _ := newBlobTestService(t, nil)
	return svc
}
