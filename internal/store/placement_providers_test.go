package store

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

func seedProviders(t *testing.T, s *Store, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := s.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "remote", Enabled: true, Settings: map[string]string{}}); err != nil {
			t.Fatal(err)
		}
	}
}

// A placement is validated before it is written. A provider deleted in between
// must not end up named by it: DeleteProvider only sees stored placements.
func TestWritingAPlacementRefusesAProviderDeletedSinceItWasValidated(t *testing.T) {
	writes := map[string]func(*testing.T, *Store) error{
		"update placement": func(t *testing.T, s *Store) error {
			previous, err := s.BucketPlacement(t.Context(), "existing")
			if err != nil {
				t.Fatal(err)
			}
			_, err = s.UpdateBucketPlacement(t.Context(), "existing", testPlacement(), []string{"c"}, previous)
			return err
		},
		"update bucket": func(t *testing.T, s *Store) error {
			bucket, err := s.GetBucket(t.Context(), "existing")
			if err != nil {
				t.Fatal(err)
			}
			bucket.Placement, bucket.ReplicationProviderIDs = testPlacement(), []string{"c"}
			_, err = s.UpdateBucket(t.Context(), bucket)
			return err
		},
		"create bucket": func(t *testing.T, s *Store) error {
			_, err := s.CreateBucket(t.Context(), domain.Bucket{Name: "fresh", Placement: testPlacement(), ReplicationProviderIDs: []string{"c"}})
			return err
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			s := openWorkerTestStore(t)
			seedProviders(t, s, "a", "b", "c")
			if _, err := s.CreateBucket(t.Context(), domain.Bucket{Name: "existing"}); err != nil {
				t.Fatal(err)
			}
			if err := s.DeleteProvider(t.Context(), "c"); err != nil {
				t.Fatal(err)
			}
			if err := write(t, s); !errors.Is(err, ErrPlacementProviderMissing) {
				t.Fatalf("err = %v, want ErrPlacementProviderMissing", err)
			}
			for _, bucket := range []string{"existing", "fresh"} {
				stored, err := s.GetBucket(t.Context(), bucket)
				if err == nil && stored.Placement != nil {
					t.Fatalf("bucket %s stored %+v", bucket, stored.Placement)
				}
				if bucket == "fresh" && !errors.Is(err, ErrNotFound) {
					t.Fatalf("bucket %s was created: %v", bucket, err)
				}
			}
		})
	}
}

// A placement that already names a missing provider (an older release could
// leave one) must stay writable, or the service could not start or repair it.
func TestAStoredPlacementWithAMissingProviderStaysWritable(t *testing.T) {
	s := openWorkerTestStore(t)
	seedProviders(t, s, "a", "b", "c")
	if _, err := s.CreateBucket(t.Context(), domain.Bucket{Name: "images", Placement: testPlacement(), ReplicationProviderIDs: []string{"c"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.exec(t.Context(), `DELETE FROM provider_accounts WHERE id = 'c'`); err != nil {
		t.Fatal(err)
	}
	bucket, err := s.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	bucket.VersioningEnabled = true
	if written, err := s.UpdateBucket(t.Context(), bucket); err != nil || !written {
		t.Fatalf("written = %v, err = %v", written, err)
	}
}

// An object commit holds its bucket row and then takes the provider row of its
// reservation. A placement write must take them in that order too.
func TestPostgresPlacementWriteLocksTheBucketBeforeItsProviders(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_POSTGRES_INTEGRATION") != "1" {
		t.Skip("set BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 to run")
	}
	s, err := OpenPostgres(config.PostgresStoreConfig{DSN: os.Getenv("POSTGRES_DSN"), MaxOpenConns: 5, MaxIdleConns: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	suffix := time.Now().Format("150405.000000000")
	bucket, ids := "lock-order-"+suffix, []string{"lo-a-" + suffix, "lo-b-" + suffix}
	seedProviders(t, s, ids...)
	if _, err := s.CreateBucket(t.Context(), domain.Bucket{Name: bucket}); err != nil {
		t.Fatal(err)
	}
	previous, err := s.BucketPlacement(t.Context(), bucket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	commit, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = commit.Rollback() }()
	if _, err := commit.ExecContext(ctx, `SELECT name FROM buckets WHERE name = $1 FOR SHARE`, bucket); err != nil {
		t.Fatal(err)
	}
	placement := &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: ids[0], Weight: 1}, {Provider: ids[1], Weight: 1}}}
	saved := make(chan error, 1)
	go func() {
		_, err := s.UpdateBucketPlacement(ctx, bucket, placement, []string{}, previous)
		saved <- err
	}()
	// Only a session waiting for a lock shows that the write reached it.
	for waiting := 0; waiting == 0; {
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := commit.ExecContext(ctx, `UPDATE provider_accounts SET updated_at = updated_at WHERE id = $1`, ids[0]); err != nil {
		t.Fatalf("object commit: %v", err)
	}
	if err := commit.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-saved; err != nil && !errors.Is(err, ErrPlacementProviderMissing) {
		t.Fatalf("placement write: %v", err)
	}
}

// A write that no longer applies reports so, even when what it would store names
// a provider deleted since: its caller reads again and retries.
func TestAStaleBucketWriteIsReportedAsNotAppliedAfterAProviderDeletion(t *testing.T) {
	s := openWorkerTestStore(t)
	seedProviders(t, s, "a", "b", "c")
	named := domain.Bucket{Name: "images", Placement: testPlacement(), ReplicationProviderIDs: []string{"c"}}
	if _, err := s.CreateBucket(t.Context(), named); err != nil {
		t.Fatal(err)
	}
	stale, err := s.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	previous, err := s.BucketPlacement(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	if written, err := s.UpdateBucketPlacement(t.Context(), "images", nil, []string{}, previous); err != nil || !written {
		t.Fatalf("remove placement: %v, %v", written, err)
	}
	if err := s.DeleteProvider(t.Context(), "c"); err != nil {
		t.Fatal(err)
	}
	gone := stale
	gone.Name = "deleted"
	for name, write := range map[string]func() (bool, error){
		"stale update": func() (bool, error) { return s.UpdateBucket(t.Context(), stale) },
		"stale placement update": func() (bool, error) {
			return s.UpdateBucketPlacement(t.Context(), "images", testPlacement(), []string{"c"}, previous)
		},
		"create over an existing":    func() (bool, error) { return s.CreateBucket(t.Context(), named) },
		"update of a missing bucket": func() (bool, error) { return s.UpdateBucket(t.Context(), gone) },
	} {
		if written, err := write(); err != nil || written {
			t.Errorf("%s: written = %v, err = %v; want not applied without error", name, written, err)
		}
	}
}
