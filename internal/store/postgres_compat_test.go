package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// Listing order matters only on a database whose collation is not "C": point
// POSTGRES_DSN at one, for example an ICU "en-US" database.
func TestPostgresListingOrderAndBucketDeletion(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	cfg := config.PostgresStoreConfig{DSN: os.Getenv("POSTGRES_DSN"), MaxOpenConns: 10, MaxIdleConns: 5}
	open := func() *Store {
		s, err := OpenPostgres(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	first, second := open(), open()
	ctx := context.Background()
	suffix := fmt.Sprint(time.Now().UnixNano())
	providerID, bucket := "pg-compat-"+suffix, "pg-list-"+suffix
	if err := first.UpsertProvider(ctx, domain.ProviderAccount{ID: providerID, Name: "p", Kind: domain.ProviderKindLocal, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateBucket(ctx, domain.Bucket{Name: bucket}); err != nil {
		t.Fatal(err)
	}
	record := func(bucket, key string) domain.ObjectRecord {
		return domain.ObjectRecord{Bucket: bucket, Key: key, ProviderAccountID: providerID, RemoteKey: "r", S3ETag: `"e"`, Headers: map[string]string{"Cache-Control": "no-cache"}, Generation: "g", ReplicaStatus: "none"}
	}
	keys := []string{"a/1", "a-b", "a/2", "B", "a_1", `a\1`, "ab", "á", "a b/x", "a%1"}
	for _, key := range keys {
		next := record(bucket, key)
		if _, err := first.ApplyObjectChange(ctx, ObjectChange{Bucket: bucket, Key: key, Next: &next, AddVersions: []domain.ObjectRecord{{Bucket: bucket, Key: key, VersionID: "v", ProviderAccountID: providerID}}}); err != nil {
			t.Fatal(err)
		}
	}
	want := slices.Clone(keys)
	slices.Sort(want)
	var got []string
	cursor := ""
	for {
		page, err := first.ListObjectsAfter(ctx, bucket, "", cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, object := range page {
			got, cursor = append(got, object.Key), object.Key
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("object order=%q, want %q", got, want)
	}
	if listed, err := first.ListObjectsAfter(ctx, bucket, `a\`, "", 10); err != nil || len(listed) != 1 || listed[0].Key != `a\1` || listed[0].S3ETag != `"e"` || listed[0].Headers["Cache-Control"] != "no-cache" {
		t.Errorf("backslash prefix=%+v err=%v", listed, err)
	}
	groups, err := first.VersionsByKey(ctx, bucket, "", "", false, 100)
	var versionKeys []string
	for _, group := range groups {
		versionKeys = append(versionKeys, group[0].Key)
	}
	if err != nil || !slices.Equal(versionKeys, want) {
		t.Errorf("version order=%q err=%v", versionKeys, err)
	}
	if err := second.CreateMultipartUpload(ctx, domain.MultipartUpload{UploadID: "up-" + suffix, Bucket: bucket, Key: "a/1", Headers: map[string]string{"Expires": "x"}}); err != nil {
		t.Fatal(err)
	}
	if upload, err := first.GetMultipartUpload(ctx, "up-"+suffix); err != nil || upload.Headers["Expires"] != "x" {
		t.Errorf("upload=%+v err=%v", upload, err)
	}
	if uploads, err := first.ListMultipartUploads(ctx, bucket, "a/", MultipartUploadCursor{}, 10); err != nil || len(uploads) != 1 {
		t.Errorf("uploads=%+v err=%v", uploads, err)
	}
	if err := second.DeleteBucket(ctx, bucket); !errors.Is(err, ErrBucketNotEmpty) {
		t.Errorf("delete non-empty: %v", err)
	}

	// Another instance deletes the bucket while a write commits.
	deleted, written := 0, 0
	for round := range 150 {
		name := fmt.Sprintf("pg-race-%s-%d", suffix, round)
		if _, err := first.CreateBucket(ctx, domain.Bucket{Name: name}); err != nil {
			t.Fatal(err)
		}
		next := record(name, "k")
		change := ObjectChange{Bucket: name, Key: "k", Next: &next}
		if round%3 == 1 {
			change = ObjectChange{Bucket: name, Key: "k", AddVersions: []domain.ObjectRecord{{Bucket: name, Key: "k", VersionID: "m", IsDeleteMarker: true}}}
		}
		var wait sync.WaitGroup
		var writeErr, deleteErr error
		wait.Go(func() {
			if round%3 == 2 {
				writeErr = first.CreateMultipartUpload(ctx, domain.MultipartUpload{UploadID: name, Bucket: name, Key: "k"})
				return
			}
			_, writeErr = first.ApplyObjectChange(ctx, change)
		})
		wait.Go(func() {
			time.Sleep(time.Duration(round%7) * 200 * time.Microsecond)
			deleteErr = second.DeleteBucket(ctx, name)
		})
		wait.Wait()
		switch {
		case writeErr == nil && errors.Is(deleteErr, ErrBucketNotEmpty):
			written++
		case errors.Is(writeErr, ErrNoSuchBucket) && deleteErr == nil:
			deleted++
		default:
			t.Fatalf("round %d: write=%v delete=%v", round, writeErr, deleteErr)
		}
	}
	t.Logf("writer won %d rounds, deleter %d", written, deleted)
}
