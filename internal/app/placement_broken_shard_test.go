package app

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/gnurub/bucketmux/internal/config"
)

// A local shard whose disk stops taking writes must not fail the uploads that
// the other shard can take.
func TestUploadsMoveToTheOtherShardWhenALocalShardCannotBeWritten(t *testing.T) {
	svc, dataDir := newBlobTestService(t, placementProviders(), config.BucketConfig{Name: "images", Placement: placementConfig(pairedPlacement())})
	// A file where the directory of shard a belongs fails every write to it,
	// also for root.
	broken := filepath.Join(dataDir, "providers", "a")
	if err := os.RemoveAll(broken); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(broken), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(broken, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Enough keys for rendezvous to prefer the broken shard for some of them.
	for i := range 20 {
		key := fmt.Sprintf("key-%d", i)
		if object := putString(t, svc, "images", key, key); object.ProviderAccountID != "b" {
			t.Fatalf("%s stored on %q, want b", key, object.ProviderAccountID)
		}
	}
}
