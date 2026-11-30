package store

import (
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// A move or repair under a bucket placement owes the copies of the new primary.
// They are recorded in the relocation transaction, and copies that exist are
// left as they are.
func TestRelocationRecordsOnlyTheMissingCopies(t *testing.T) {
	s := newBindingStore(t)
	from := domain.ObjectRecord{Bucket: "b", Key: "k", ProviderAccountID: "p", RemoteBucket: "b", RemoteKey: "old", Size: 3, ETag: "e", ChecksumSHA256: "sum", Generation: "g1"}
	indexObject(t, s, from)
	existing := domain.ObjectReplica{Bucket: "b", Key: "k", ProviderAccountID: "done", Generation: "g1", RemoteBucket: "r", RemoteKey: "copy", Size: 3, Status: "succeeded", Attempts: 2}
	if err := s.UpsertObjectReplica(t.Context(), existing); err != nil {
		t.Fatal(err)
	}
	to := from
	to.ProviderAccountID, to.RemoteKey = "q", "new"
	relocate(t, s, Relocation{From: from, To: to, ReplicaTargets: []string{"done", "owed"}})

	replicas, err := s.ListObjectReplicas(t.Context(), "b", "k")
	if err != nil || len(replicas) != 2 {
		t.Fatalf("replicas = %+v, %v", replicas, err)
	}
	if kept := replicas[0]; kept.ProviderAccountID != "done" || kept.Status != "succeeded" || kept.RemoteKey != "copy" || kept.Attempts != 2 {
		t.Fatalf("existing copy = %+v", kept)
	}
	if owed := replicas[1]; owed.ProviderAccountID != "owed" || owed.Status != "pending" || owed.Generation != "g1" || owed.RemoteKey != "" || owed.Size != 3 || owed.ChecksumSHA256 != "sum" {
		t.Fatalf("owed copy = %+v", owed)
	}
	claimed, ok, err := s.ClaimNextObjectReplica(t.Context())
	if err != nil || !ok || claimed.ProviderAccountID != "owed" {
		t.Fatalf("claim = %+v, %t, %v", claimed, ok, err)
	}
}
