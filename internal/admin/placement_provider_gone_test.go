package admin

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gnurub/bucketmux/internal/store"
)

// The provider was deleted while the placement was being saved: the caller has
// to read the providers again, which is not a server failure.
func TestAProviderDeletedDuringAPlacementSaveIsAConflict(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeProtectionError(recorder, fmt.Errorf("save: %w", store.ErrPlacementProviderMissing))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body)
	}
}
