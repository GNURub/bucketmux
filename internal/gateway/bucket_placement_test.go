package gateway

import (
	"net/http"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// The S3 bucket subresources change one setting of the record; the placement and
// its targets stay, even when it names providers that no longer exist.
func TestBucketSubresourceWritesKeepThePlacement(t *testing.T) {
	handler := newSafetyHandler(t)
	placement := &domain.BucketPlacement{Strategy: domain.PlacementStrategyRendezvous, Shards: []domain.PlacementShard{{Provider: "gone-shard", Weight: 2}}, Replicas: []domain.PlacementReplicaRule{{To: []string{"gone-target"}}}}
	if err := handler.svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "placed", Placement: placement, ReplicationEnabled: true, ReplicationProviderIDs: []string{"gone-target"}}); err != nil {
		t.Fatal(err)
	}
	for _, request := range []struct{ target, body string }{
		{"/placed?versioning", `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`},
		{"/placed?object-lock", `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>`},
	} {
		expectStatus(t, serve(handler, http.MethodPut, request.target, request.body), http.StatusOK, "")
		got, err := handler.svc.Store.GetBucket(t.Context(), "placed")
		if err != nil {
			t.Fatal(err)
		}
		if !got.VersioningEnabled || !got.Placement.Equal(placement) || !slices.Equal(got.ReplicationProviderIDs, []string{"gone-target"}) {
			t.Fatalf("%s: %+v", request.target, got)
		}
	}
}
