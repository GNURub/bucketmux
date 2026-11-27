package store

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

// VersionsByKey returns every version of the next keys keys that start with
// prefix and follow after, or also after itself when inclusive. Keys keep the
// order of the database; the versions of a key are newest first, in a stable
// order. A key is never returned in part.
func (s *Store) VersionsByKey(ctx context.Context, bucket, prefix, after string, inclusive bool, keys int) ([][]domain.ObjectRecord, error) {
	key := s.keyColumn()
	comparison := key + ` > ?`
	if inclusive {
		comparison = key + ` >= ?`
	}
	// One statement picks the keys and reads their versions. Between two, a
	// concurrent delete of the picked keys would look like the end of the
	// listing.
	versions, err := s.query(ctx, objectVersionSelect+` WHERE bucket = ? AND key IN (SELECT key FROM object_versions WHERE bucket = ? AND substr(key, 1, length(?)) = ? AND `+comparison+` GROUP BY key ORDER BY `+key+` ASC LIMIT ?) ORDER BY `+key+` ASC`, bucket, bucket, prefix, prefix, after, keys)
	if err != nil {
		return nil, err
	}
	defer func() { _ = versions.Close() }()
	var groups [][]domain.ObjectRecord
	for versions.Next() {
		version, err := scanObjectVersion(versions)
		if err != nil {
			return nil, err
		}
		if last := len(groups) - 1; last >= 0 && groups[last][0].Key == version.Key {
			groups[last] = append(groups[last], version)
			continue
		}
		groups = append(groups, []domain.ObjectRecord{version})
	}
	if err := versions.Err(); err != nil {
		return nil, err
	}
	// Stored timestamps do not sort as text, so they are compared as times.
	for _, group := range groups {
		slices.SortFunc(group, func(a, b domain.ObjectRecord) int {
			return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), strings.Compare(b.VersionID, a.VersionID))
		})
	}
	nulls, err := s.nullVersions(ctx, bucket, prefix, after, comparison, keys)
	if err != nil {
		return nil, err
	}
	return mergeNullVersions(groups, nulls, keys), nil
}

// nullVersions returns, as version "null", the next keys current objects that
// were written without a version.
func (s *Store) nullVersions(ctx context.Context, bucket, prefix, after, comparison string, keys int) ([]domain.ObjectRecord, error) {
	rows, err := s.query(ctx, objectSelect+` WHERE bucket = ? AND substr(key, 1, length(?)) = ? AND `+comparison+` AND NOT EXISTS (SELECT 1 FROM object_attributes a WHERE a.bucket = objects.bucket AND a.key = objects.key AND a.version_id <> '') ORDER BY `+s.keyColumn()+` ASC LIMIT ?`, bucket, prefix, prefix, after, keys)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var objects []domain.ObjectRecord
	for rows.Next() {
		object, err := scanObject(rows)
		if err != nil {
			return nil, err
		}
		object.VersionID, object.CreatedAt = "null", object.LastModified()
		objects = append(objects, object)
	}
	return objects, rows.Err()
}

// mergeNullVersions puts each current unversioned object first among the
// versions of its key. It is the "null" version, so a "null" row that older
// releases left behind is shadowed: listing both would repeat the marker and
// paging would never end. Both inputs hold the first keys of their own set, so the
// first keys of the union are complete.
func mergeNullVersions(groups [][]domain.ObjectRecord, nulls []domain.ObjectRecord, keys int) [][]domain.ObjectRecord {
	merged := make([][]domain.ObjectRecord, 0, len(groups)+len(nulls))
	for len(merged) < keys && (len(groups) > 0 || len(nulls) > 0) {
		switch {
		case len(nulls) == 0 || len(groups) > 0 && groups[0][0].Key < nulls[0].Key:
			merged, groups = append(merged, groups[0]), groups[1:]
		case len(groups) == 0 || nulls[0].Key < groups[0][0].Key:
			merged, nulls = append(merged, nulls[:1:1]), nulls[1:]
		default:
			stored := slices.DeleteFunc(groups[0], func(version domain.ObjectRecord) bool { return version.VersionID == "null" })
			merged = append(merged, append(nulls[:1:1], stored...))
			groups, nulls = groups[1:], nulls[1:]
		}
	}
	return merged
}
