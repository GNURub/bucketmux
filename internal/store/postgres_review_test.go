package store

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

// freshPostgres creates a database that is dropped after the test and returns a
// function that opens it.
func freshPostgres(t *testing.T, dsn string) func() *Store {
	t.Helper()
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("bm_review_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE " + name + " WITH (FORCE)")
		_ = admin.Close()
	})
	target, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	target.Path = "/" + name
	return func() *Store {
		t.Helper()
		s, err := OpenPostgres(config.PostgresStoreConfig{DSN: target.String(), MaxOpenConns: 8, MaxIdleConns: 4})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
}

func TestPostgresReviewFixesIntegration(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" || dsn == "" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 and POSTGRES_DSN to run")
	}
	local := openBindingDatabase
	openBindingDatabase = func(t *testing.T) *Store { return freshPostgres(t, dsn)() }
	t.Cleanup(func() { openBindingDatabase = local })

	t.Run("attribute binding", TestAttributesOfAnOverwrittenBlobAreIgnored)
	t.Run("client ETag across moves", TestMovingContentKeepsTheClientETag)
	t.Run("bucket writers", TestNoRowIsAddedToAMissingBucket)
	t.Run("multipart listing", TestMultipartUploadsAreListedInBoundedPages)
	t.Run("relocation copies", TestRelocationRecordsOnlyTheMissingCopies)

	t.Run("bucket updates", func(t *testing.T) {
		s := newBindingStore(t)
		if updated, err := s.UpdateBucket(t.Context(), domain.Bucket{Name: "gone"}); err != nil || updated {
			t.Fatalf("missing bucket: updated=%v err=%v", updated, err)
		}
		locked := domain.Bucket{Name: "b", VersioningEnabled: true, ObjectLockEnabled: true, DefaultRetentionMode: "GOVERNANCE", DefaultRetentionDays: 2}
		if updated, err := s.UpdateBucket(t.Context(), locked); err != nil || !updated {
			t.Fatalf("lock: updated=%v err=%v", updated, err)
		}
		if updated, err := s.UpdateBucket(t.Context(), domain.Bucket{Name: "b"}); err != nil || updated {
			t.Fatalf("a stale writer disabled the lock: updated=%v err=%v", updated, err)
		}
		if stored, err := s.GetBucket(t.Context(), "b"); err != nil || !stored.ObjectLockEnabled || stored.DefaultRetentionDays != 2 {
			t.Fatalf("stored=%+v err=%v", stored, err)
		}
	})

	t.Run("staging bound and expiry across instances", func(t *testing.T) {
		open := freshPostgres(t, dsn)
		first, second := open(), open()
		if err := first.UpsertBucket(t.Context(), domain.Bucket{Name: "b"}); err != nil {
			t.Fatal(err)
		}
		for round := range 20 {
			id := fmt.Sprintf("upload-%d", round)
			if err := first.CreateMultipartUpload(t.Context(), domain.MultipartUpload{UploadID: id, Bucket: "b", Key: "k"}); err != nil {
				t.Fatal(err)
			}
			var wait sync.WaitGroup
			results := make([]error, 2)
			for i, s := range []*Store{first, second} {
				wait.Go(func() {
					results[i] = s.UpsertMultipartPart(t.Context(), domain.MultipartPart{UploadID: id, PartNumber: i + 1, Path: "p", Size: 6, ETag: "e"}, 10)
				})
			}
			wait.Wait()
			if (results[0] == nil) == (results[1] == nil) || !errors.Is(errors.Join(results...), ErrMultipartTooLarge) {
				t.Fatalf("round %d: %v", round, results)
			}
			if staged, err := second.StagedMultipartBytes(t.Context(), id, 0); err != nil || staged != 6 {
				t.Fatalf("staged=%d err=%v", staged, err)
			}
			if expired, err := second.ExpireMultipartUpload(t.Context(), id, time.Now().Add(-time.Hour)); err != nil || expired {
				t.Fatalf("an active upload expired: %v %v", expired, err)
			}
			cutoff := time.Now().Add(time.Hour)
			ids, err := first.ListMultipartUploadsIdleSince(t.Context(), cutoff, 10)
			if err != nil || len(ids) != 1 {
				t.Fatalf("idle=%v err=%v", ids, err)
			}
			if expired, err := first.ExpireMultipartUpload(t.Context(), id, cutoff); err != nil || !expired {
				t.Fatalf("expire: %v %v", expired, err)
			}
			if err := second.UpsertMultipartPart(t.Context(), domain.MultipartPart{UploadID: id, PartNumber: 3, Path: "p", Size: 1, ETag: "e"}, 10); !errors.Is(err, ErrNotFound) {
				t.Fatalf("part of an expired upload: %v", err)
			}
		}
	})

	t.Run("vercel access upgrade runs once", func(t *testing.T) {
		open := freshPostgres(t, dsn)
		s := open()
		if _, err := s.exec(t.Context(), `DELETE FROM schema_upgrades`); err != nil {
			t.Fatal(err)
		}
		add := func(id string) {
			if err := s.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindVercelBlob, Bucket: "b", Settings: map[string]string{}}); err != nil {
				t.Fatal(err)
			}
		}
		add("legacy")
		var wait sync.WaitGroup
		for range 3 {
			wait.Go(func() { open() })
		}
		wait.Wait()
		add("newer")
		open()
		for id, want := range map[string]string{"legacy": "public", "newer": ""} {
			if account, err := s.GetProvider(t.Context(), id); err != nil || account.Settings["access"] != want {
				t.Fatalf("%s: access=%q err=%v, want %q", id, account.Settings["access"], err, want)
			}
		}
	})
}
