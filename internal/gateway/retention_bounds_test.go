package gateway

import (
	"net/http"
	"testing"
	"time"
)

func defaultRetentionBody(period string) string {
	return "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode>" + period + "</DefaultRetention></Rule></ObjectLockConfiguration>"
}

func TestDefaultRetentionPeriodIsBounded(t *testing.T) {
	for name, period := range map[string]string{
		"days that overflow a duration": "<Days>200000</Days>",
		"days above the maximum":        "<Days>36501</Days>",
		"years above the maximum":       "<Years>101</Years>",
		"years that overflow":           "<Years>25269512429740</Years>",
		"both periods":                  "<Days>1</Days><Years>1</Years>",
		"zero days with years":          "<Days>0</Days><Years>1</Years>",
		"zero days":                     "<Days>0</Days>",
		"negative years":                "<Years>-1</Years>",
		"no period":                     "",
	} {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			expectStatus(t, serve(handler, http.MethodPut, "/images?object-lock", defaultRetentionBody(period)), http.StatusBadRequest)
			bucket, err := handler.svc.Store.GetBucket(t.Context(), "images")
			if err != nil || bucket.DefaultRetentionDays != 0 || bucket.ObjectLockEnabled {
				t.Fatalf("bucket=%+v err=%v, want it unchanged", bucket, err)
			}
		})
	}
	for period, days := range map[string]int{"<Days>1</Days>": 1, "<Days>36500</Days>": 36500, "<Years>100</Years>": 36500} {
		t.Run("accepts "+period, func(t *testing.T) {
			handler := newSafetyHandler(t)
			expectStatus(t, serve(handler, http.MethodPut, "/images?object-lock", defaultRetentionBody(period)), http.StatusOK)
			response := mustPut(t, handler, "/images/a.txt", "body")
			object, err := handler.svc.GetProtectedObject(t.Context(), "images", "a.txt", versionID(t, response))
			if err != nil || object.RetainUntil.Before(time.Now().UTC().AddDate(0, 0, days).Add(-time.Minute)) {
				t.Fatalf("retain until=%v err=%v", object.RetainUntil, err)
			}
			expectStatus(t, serve(handler, http.MethodDelete, "/images/a.txt?versionId="+object.VersionID, ""), http.StatusForbidden)
		})
	}
}

func TestUnstorableRetainUntilDateIsRejected(t *testing.T) {
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	// Year 10000 in UTC cannot be read back from the index.
	const tooFar = "9999-12-31T23:59:59-12:00"
	expectStatus(t, serve(handler, http.MethodPut, "/images/a.txt", "body", headerMap{"X-Amz-Object-Lock-Mode": "COMPLIANCE", "X-Amz-Object-Lock-Retain-Until-Date": tooFar}), http.StatusBadRequest)
	mustPut(t, handler, "/images/b.txt", "body")
	expectStatus(t, serve(handler, http.MethodPut, "/images/b.txt?retention", "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"+tooFar+"</RetainUntilDate></Retention>"), http.StatusBadRequest)
	expectObject(t, handler, "/images/b.txt", "body")
	expectStatus(t, serve(handler, http.MethodPut, "/images/b.txt?retention", retentionBody("GOVERNANCE", time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC))), http.StatusOK)
}
