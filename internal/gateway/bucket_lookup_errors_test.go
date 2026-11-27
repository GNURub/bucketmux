package gateway

import (
	"net/http"
	"strings"
	"testing"
)

// A store failure must never be reported as a missing bucket: clients would
// treat the bucket, and everything in it, as gone.
func TestBucketLookupFailureIsNotNoSuchBucket(t *testing.T) {
	for name, tt := range map[string]struct{ method, target, body string }{
		"head bucket":      {http.MethodHead, "/images", ""},
		"get versioning":   {http.MethodGet, "/images?versioning", ""},
		"put versioning":   {http.MethodPut, "/images?versioning", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"},
		"get location":     {http.MethodGet, "/images?location", ""},
		"get object lock":  {http.MethodGet, "/images?object-lock", ""},
		"put object lock":  {http.MethodPut, "/images?object-lock", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"},
		"get notification": {http.MethodGet, "/images?notification", ""},
		"put notification": {http.MethodPut, "/images?notification", "<NotificationConfiguration/>"},
	} {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			if err := handler.svc.Store.Close(); err != nil {
				t.Fatal(err)
			}
			response := serve(handler, tt.method, tt.target, tt.body)
			if response.Code != http.StatusInternalServerError || strings.Contains(response.Body.String(), "NoSuchBucket") {
				t.Fatalf("status=%d body=%s, want InternalError", response.Code, response.Body.String())
			}
		})
	}
}
