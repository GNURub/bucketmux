package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A placement must never name a provider that was deleted through the API.
func TestDeletingAProviderOfAPlacementConflicts(t *testing.T) {
	api := newPlacementAPI(t)
	api.call(http.MethodPut, placementPath, map[string]any{"placement": pairedBody()}, http.StatusOK)
	for _, id := range []string{"a", "c"} {
		problem := api.call(http.MethodDelete, "/admin/api/providers/"+id, nil, http.StatusConflict)
		text := stringsOf([]any{problem["type"], problem["title"], problem["detail"]})
		if joined := strings.Join(text, " "); !strings.Contains(joined, "provider-in-use") || !strings.Contains(joined, `placement of bucket(s) "placed"`) {
			t.Fatalf("problem = %v", problem)
		}
		api.call(http.MethodPost, "/admin/api/providers/"+id+"/cleanups/abandon", map[string]any{"confirm": "Abandon cleanups permanently"}, http.StatusOK)
		api.call(http.MethodDelete, "/admin/api/providers/"+id, nil, http.StatusConflict)

		request := httptest.NewRequest(http.MethodPost, "/admin/providers/"+id+"/delete", nil)
		request.SetBasicAuth("admin", "change-me")
		recorder := httptest.NewRecorder()
		api.handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusConflict || !strings.Contains(recorder.Body.String(), "placement of bucket(s)") {
			t.Fatalf("form delete = %d", recorder.Code)
		}
		if _, err := api.handler.svc.Store.GetProvider(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	api.call(http.MethodDelete, placementPath, nil, http.StatusOK)
	api.call(http.MethodDelete, "/admin/api/providers/a", nil, http.StatusNoContent)
}
