package store

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestAttributeWritesAreBoundToTheirGeneration(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := t.Context()
	if err := s.UpsertProvider(ctx, domain.ProviderAccount{ID: "p", Name: "p", Kind: domain.ProviderKindLocal, Bucket: "b", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	current := domain.ObjectRecord{Bucket: "b", Key: "k", ProviderAccountID: "p", RemoteBucket: "b", RemoteKey: "r", Generation: "new"}
	if err := s.PutObject(ctx, current); err != nil {
		t.Fatal(err)
	}
	stale := current
	stale.Generation, stale.VersionID, stale.Metadata = "old", "v-old", map[string]string{"stale": "yes"}
	if err := s.PutCurrentObjectAttributes(ctx, stale); !errors.Is(err, ErrGenerationConflict) {
		t.Fatalf("stale write error = %v", err)
	}
	read := current
	if err := s.HydrateObjectAttributes(ctx, &read); err != nil || len(read.Metadata) != 0 || read.VersionID != "" {
		t.Fatalf("attributes = %+v err=%v", read, err)
	}
	current.Metadata = map[string]string{"fresh": "yes"}
	if err := s.PutCurrentObjectAttributes(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := s.HydrateObjectAttributes(ctx, &read); err != nil || read.Metadata["fresh"] != "yes" {
		t.Fatalf("attributes = %+v err=%v", read, err)
	}
}
