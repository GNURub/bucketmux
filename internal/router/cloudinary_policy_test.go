package router

import (
	"errors"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// The Cloudinary adapter uploads in one request, which Cloudinary limits to
// 100 MB.
func TestChooseKeepsLargeObjectsOffCloudinary(t *testing.T) {
	for name, tt := range map[string]struct {
		size     int64
		settings map[string]string
		eligible bool
	}{
		"small":             {size: 100_000_000, eligible: true},
		"above the limit":   {size: 100_000_001},
		"raised explicitly": {size: 100_000_001, settings: map[string]string{"max_object_size_bytes": "200000000"}, eligible: true},
		"lowered":           {size: 11, settings: map[string]string{"max_object_size_bytes": "10"}},
	} {
		t.Run(name, func(t *testing.T) {
			router := NewPlacementRouter(fakeProviderStore{providers: []domain.ProviderAccount{{ID: "cld", Kind: domain.ProviderKindCloudinary, Enabled: true, Settings: tt.settings}}})
			_, err := router.Choose(t.Context(), domain.PutObjectInput{Size: tt.size}, nil)
			if tt.eligible != (err == nil) || err != nil && !errors.Is(err, ErrNoProviderAvailable) {
				t.Fatalf("Choose() error = %v", err)
			}
		})
	}
}
