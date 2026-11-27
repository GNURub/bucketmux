package store

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// openBindingDatabase opens an empty database. The gated PostgreSQL test
// replaces it to run the same behaviour there.
var openBindingDatabase = func(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func newBindingStore(t *testing.T) *Store {
	t.Helper()
	s := openBindingDatabase(t)
	for _, id := range []string{"p", "q"} {
		if err := s.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: domain.ProviderKindLocal, Bucket: "b", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.UpsertBucket(t.Context(), domain.Bucket{Name: "b"}); err != nil {
		t.Fatal(err)
	}
	return s
}

func indexObject(t *testing.T, s *Store, object domain.ObjectRecord) {
	t.Helper()
	if _, err := s.ApplyObjectChange(t.Context(), ObjectChange{Bucket: object.Bucket, Key: object.Key, Next: &object}); err != nil {
		t.Fatal(err)
	}
}

func relocate(t *testing.T, s *Store, move Relocation) {
	t.Helper()
	move.IntentID = "intent-" + move.To.RemoteKey
	if err := s.CreateBlobIntent(t.Context(), domain.BlobCleanup{ID: move.IntentID, ProviderAccountID: move.To.ProviderAccountID, Bucket: move.To.Bucket, Key: move.To.Key, RemoteBucket: move.To.RemoteBucket, RemoteKey: move.To.RemoteKey, NextAttemptAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RelocateObject(t.Context(), move); err != nil {
		t.Fatal(err)
	}
}

// previousReleaseUpsert is the statement of the release before client ETags and
// stored headers existed. It leaves the newer columns alone.
const previousReleaseUpsert = `
INSERT INTO objects (bucket, key, provider_account_id, remote_bucket, remote_key, size, content_type, etag, checksum_sha256, replica_status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(bucket, key) DO UPDATE SET provider_account_id=excluded.provider_account_id, remote_bucket=excluded.remote_bucket, remote_key=excluded.remote_key, size=excluded.size, content_type=excluded.content_type, etag=excluded.etag, checksum_sha256=excluded.checksum_sha256, replica_status=excluded.replica_status, updated_at=excluded.updated_at`

func readEverywhere(t *testing.T, s *Store, key string) []domain.ObjectRecord {
	t.Helper()
	one, err := s.GetObject(t.Context(), "b", key)
	if err != nil {
		t.Fatal(err)
	}
	joined, _, err := s.GetObjectWithProvider(t.Context(), "b", key)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := s.ListObjects(t.Context(), "b", key, 10)
	if err != nil || len(listed) != 1 {
		t.Fatalf("listed=%v err=%v", listed, err)
	}
	return []domain.ObjectRecord{one, joined, listed[0]}
}

func TestAttributesOfAnOverwrittenBlobAreIgnored(t *testing.T) {
	base := domain.ObjectRecord{Bucket: "b", Key: "k", ProviderAccountID: "p", RemoteBucket: "b", RemoteKey: "bucketmux-blobs/v1/one", Size: 3, ETag: `"old"`, ChecksumSHA256: "sum-old", S3ETag: `"client-old"`, Headers: map[string]string{"Content-Disposition": "attachment"}}
	tests := []struct {
		name, remoteKey, etag, checksum string
		size                            int
	}{
		{name: "another blob", remoteKey: "b/k", etag: `"new"`, checksum: "sum-new", size: 4},
		{name: "the same location rewritten", remoteKey: base.RemoteKey, etag: `"new"`, checksum: "sum-new", size: 3},
		{name: "only the checksum tells", remoteKey: base.RemoteKey, etag: base.ETag, checksum: "sum-new", size: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newBindingStore(t)
			indexObject(t, s, base)
			for _, record := range readEverywhere(t, s, "k") {
				if record.S3ETag != `"client-old"` || record.Headers["Content-Disposition"] != "attachment" {
					t.Fatalf("attributes of the written blob = %+v", record)
				}
			}
			now := time.Now().UTC().Format(time.RFC3339Nano)
			if _, err := s.exec(t.Context(), previousReleaseUpsert, "b", "k", "p", "b", tt.remoteKey, tt.size, "text/plain", tt.etag, tt.checksum, "none", now, now); err != nil {
				t.Fatal(err)
			}
			for _, record := range readEverywhere(t, s, "k") {
				if record.ClientETag() != tt.etag || len(record.Headers) != 0 {
					t.Fatalf("stale attributes served: etag=%s headers=%v", record.ClientETag(), record.Headers)
				}
			}
		})
	}
}

func TestMovingContentKeepsTheClientETag(t *testing.T) {
	const delivery = "https://res.cloudinary.com/demo/raw/upload/v1/secret-id"
	tests := []struct {
		name   string
		object domain.ObjectRecord
	}{
		{name: "with stored attributes", object: domain.ObjectRecord{ETag: `"provider"`, S3ETag: `"client"`, Headers: map[string]string{"Cache-Control": "no-cache"}}},
		{name: "legacy provider ETag", object: domain.ObjectRecord{ETag: `"provider"`}},
		{name: "legacy delivery URL", object: domain.ObjectRecord{ETag: delivery}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newBindingStore(t)
			object := tt.object
			object.Bucket, object.Key, object.ProviderAccountID, object.RemoteBucket, object.RemoteKey, object.Size, object.ChecksumSHA256 = "b", "k", "p", "b", "one", 3, "sum"
			want := object.ClientETag()
			version := object
			version.VersionID = "v-1"
			if _, err := s.ApplyObjectChange(t.Context(), ObjectChange{Bucket: "b", Key: "k", Next: &object, AddVersions: []domain.ObjectRecord{version}}); err != nil {
				t.Fatal(err)
			}
			from, err := s.GetObject(t.Context(), "b", "k")
			if err != nil {
				t.Fatal(err)
			}
			to := from
			to.ProviderAccountID, to.RemoteKey, to.ETag = "q", "two", `"moved"`
			relocate(t, s, Relocation{From: from, To: to, RepointVersions: true})
			moved := readEverywhere(t, s, "k")
			row, err := s.GetObjectVersion(t.Context(), "b", "k", "v-1")
			if err != nil {
				t.Fatal(err)
			}
			for _, record := range append(moved, row) {
				if record.ClientETag() != want || strings.Contains(record.ClientETag(), "cloudinary") || record.Headers["Cache-Control"] != tt.object.Headers["Cache-Control"] {
					t.Fatalf("client attributes after the move = %q %v, want %q", record.ClientETag(), record.Headers, want)
				}
			}
		})
	}
}
