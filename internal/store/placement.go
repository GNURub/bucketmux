package store

// The placement of a bucket is stored as JSON in buckets.placement_json, empty
// for none.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func encodePlacement(placement *domain.BucketPlacement) (string, error) {
	if placement == nil {
		return "", nil
	}
	encoded, err := json.Marshal(placement)
	if err != nil {
		return "", fmt.Errorf("encode bucket placement: %w", err)
	}
	return string(encoded), nil
}

// decodePlacement reads a stored placement. An unreadable one is an error:
// taking it for none would let the next save drop it. Unlike the APIs, it
// ignores unknown fields, so that a bucket stays usable after a downgrade.
func decodePlacement(stored string) (*domain.BucketPlacement, error) {
	if stored == "" {
		return nil, nil
	}
	type lenient domain.BucketPlacement
	placement := &lenient{}
	if err := json.Unmarshal([]byte(stored), placement); err != nil {
		return nil, fmt.Errorf("decode bucket placement: %w", err)
	}
	return (*domain.BucketPlacement)(placement), nil
}

// ErrPlacementChanged reports an index change whose copies were decided on a
// placement that is no longer stored, so nothing was written.
var ErrPlacementChanged = errors.New("bucket placement changed since the copies were decided")

// PlacementGuard makes an index change apply only while the placement of its
// bucket is still Expected, nil for none.
type PlacementGuard struct {
	Expected *domain.BucketPlacement
}

// guardPlacement reads the placement of a bucket inside tx and compares it with
// guard. It reports ErrNotFound for a missing bucket. The shared row lock keeps
// PostgreSQL from changing the placement until tx ends, and makes it read what a
// change it waited for committed; SQLite has a single writer.
func (s *Store) guardPlacement(ctx context.Context, tx *sql.Tx, bucket string, guard PlacementGuard) error {
	query := `SELECT placement_json FROM buckets WHERE name = ?`
	if s.dialect == dialectPostgres {
		query += ` FOR SHARE`
	}
	var encoded string
	err := tx.QueryRowContext(ctx, s.rebind(query), bucket).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	stored, err := decodePlacement(encoded)
	if err != nil {
		return fmt.Errorf("bucket %s: %w", bucket, err)
	}
	if !stored.Equal(guard.Expected) {
		return fmt.Errorf("%w: %s", ErrPlacementChanged, bucket)
	}
	return nil
}

// requireNoPlacementUse fails with ErrProviderInUse while the placement of a
// bucket names the provider, as a shard or as a replica target.
func (s *Store) requireNoPlacementUse(ctx context.Context, tx *sql.Tx, providerID string) error {
	rows, err := tx.QueryContext(ctx, s.rebind(`SELECT name, placement_json FROM buckets WHERE placement_json <> '' ORDER BY name ASC`))
	if err != nil {
		return err
	}
	var names []string
	for rows.Next() {
		var name, encoded string
		if err := rows.Scan(&name, &encoded); err != nil {
			_ = rows.Close()
			return err
		}
		placement, err := decodePlacement(encoded)
		if err != nil {
			_ = rows.Close()
			return fmt.Errorf("bucket %s: %w", name, err)
		}
		if slices.Contains(placementProviders(placement), providerID) {
			names = append(names, strconv.Quote(name))
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(names) > 0 {
		return fmt.Errorf("%w: the placement of bucket(s) %s names it; change or remove that placement first", ErrProviderInUse, strings.Join(names, ", "))
	}
	return nil
}

// ErrPlacementProviderMissing reports a bucket write that would start to name a
// provider that does not exist, so nothing was written.
var ErrPlacementProviderMissing = errors.New("a provider of the bucket placement does not exist")

// writeBucketPlacement is execOne for a write that stores placement on a bucket.
// The providers it newly names must still exist when it commits, because
// DeleteProvider only sees the placements already stored. Those the bucket
// already names are not checked, so that a stored placement stays writable.
func (s *Store) writeBucketPlacement(ctx context.Context, bucket string, placement *domain.BucketPlacement, query string, args ...any) (bool, error) {
	if placement == nil {
		return s.execOne(ctx, query, args...)
	}
	var written bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		written = false
		// The bucket row is locked before the provider rows, in the order of an
		// object commit, which would otherwise deadlock with this write.
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE buckets SET updated_at = updated_at WHERE name = ?`), bucket); err != nil {
			return err
		}
		var encoded string
		err := tx.QueryRowContext(ctx, s.rebind(`SELECT placement_json FROM buckets WHERE name = ?`), bucket).Scan(&encoded)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		stored, err := decodePlacement(encoded)
		if err != nil {
			return fmt.Errorf("bucket %s: %w", bucket, err)
		}
		result, err := tx.ExecContext(ctx, s.rebind(query), args...)
		if err != nil {
			return err
		}
		// A write that does not apply names nothing: its caller reads again.
		if rows, err := result.RowsAffected(); err != nil || rows != 1 {
			return err
		}
		for _, id := range placementProviders(placement) {
			if slices.Contains(placementProviders(stored), id) {
				continue
			}
			// The row lock serialises with DeleteProvider.
			locked, err := tx.ExecContext(ctx, s.rebind(`UPDATE provider_accounts SET updated_at = updated_at WHERE id = ?`), id)
			if err != nil {
				return err
			}
			if rows, err := locked.RowsAffected(); err != nil {
				return err
			} else if rows == 0 {
				return fmt.Errorf("%w: %s", ErrPlacementProviderMissing, strconv.Quote(id))
			}
		}
		written = true
		return nil
	})
	return written && err == nil, err
}

// placementProviders lists every provider placement names, in a stable order so
// that concurrent writers lock them alike.
func placementProviders(placement *domain.BucketPlacement) []string {
	if placement == nil {
		return nil
	}
	ids := append(placement.ShardIDs(), placement.ReplicaProviders()...)
	slices.Sort(ids)
	return slices.Compact(ids)
}

// StoredPlacement is the placement of a bucket and its replication targets, as
// read for UpdateBucketPlacement to compare.
type StoredPlacement struct {
	Placement              *domain.BucketPlacement
	ReplicationProviderIDs []string

	placementJSON, targetsJSON string
}

// BucketPlacement returns the placement and replication targets of a bucket.
func (s *Store) BucketPlacement(ctx context.Context, name string) (StoredPlacement, error) {
	var out StoredPlacement
	err := s.queryRow(ctx, `SELECT placement_json, replication_provider_ids_json FROM buckets WHERE name = ?`, name).Scan(&out.placementJSON, &out.targetsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return StoredPlacement{}, ErrNotFound
	}
	if err != nil {
		return StoredPlacement{}, err
	}
	if out.Placement, err = decodePlacement(out.placementJSON); err != nil {
		return StoredPlacement{}, err
	}
	_ = json.Unmarshal([]byte(out.targetsJSON), &out.ReplicationProviderIDs)
	return out, nil
}

// UpdateBucketPlacement writes only the placement of a bucket and the
// replication targets that go with it, and only while both are still those of
// previous. A nil placement removes it. It reports whether it wrote.
func (s *Store) UpdateBucketPlacement(ctx context.Context, name string, placement *domain.BucketPlacement, targets []string, previous StoredPlacement) (bool, error) {
	encoded, err := encodePlacement(placement)
	if err != nil {
		return false, err
	}
	encodedTargets, err := json.Marshal(targets)
	if err != nil {
		return false, fmt.Errorf("encode bucket replication providers: %w", err)
	}
	return s.writeBucketPlacement(ctx, name, placement, `UPDATE buckets SET placement_json = ?, replication_provider_ids_json = ?, replication_enabled = ?, updated_at = ? WHERE name = ? AND placement_json = ? AND replication_provider_ids_json = ?`,
		encoded, string(encodedTargets), boolToInt(len(targets) > 0), time.Now().UTC().Format(time.RFC3339Nano), name, previous.placementJSON, previous.targetsJSON)
}
