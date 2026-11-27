package gateway

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDeleteObjectsHonoursVersionIDs(t *testing.T) {
	handler := newSafetyHandler(t)
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
	first := versionID(t, mustPut(t, handler, "/images/d.txt", "one"))
	second := versionID(t, mustPut(t, handler, "/images/d.txt", "two"))
	bulk := func(inner string, headers ...headerMap) string {
		t.Helper()
		response := serve(handler, http.MethodPost, "/images?delete", "<Delete>"+inner+"</Delete>", headers...)
		expectStatus(t, response, http.StatusOK)
		return response.Body.String()
	}
	result := bulk("<Object><Key>d.txt</Key><VersionId>" + first + "</VersionId></Object>")
	if !strings.Contains(result, "<VersionId>"+first+"</VersionId>") || strings.Contains(result, "<Error>") {
		t.Fatalf("result=%s", result)
	}
	drainCleanups(t, handler)
	expectObject(t, handler, "/images/d.txt", "two")
	expectObject(t, handler, "/images/d.txt?versionId="+second, "two")
	expectStatus(t, serve(handler, http.MethodGet, "/images/d.txt?versionId="+first, ""), http.StatusNotFound)

	// An unknown or empty version id must never fall back to the current object.
	bulk("<Object><Key>d.txt</Key><VersionId>v-unknown</VersionId></Object>")
	if result := bulk("<Object><Key>d.txt</Key><VersionId></VersionId></Object>"); !strings.Contains(result, "InvalidArgument") {
		t.Fatalf("empty version id result=%s", result)
	}
	expectObject(t, handler, "/images/d.txt", "two")

	marker := bulk("<Object><Key>d.txt</Key></Object>")
	if !strings.Contains(marker, "<DeleteMarker>true</DeleteMarker>") || !strings.Contains(marker, "<DeleteMarkerVersionId>v-") {
		t.Fatalf("delete marker result=%s", marker)
	}
	drainCleanups(t, handler)
	expectObject(t, handler, "/images/d.txt?versionId="+second, "two")
}

func TestDeleteObjectsVersionedDeleteRespectsLocks(t *testing.T) {
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	compliance := versionID(t, mustPut(t, handler, "/images/c.txt", "compliance", lockHeaders("COMPLIANCE", time.Now().Add(time.Hour))))
	governance := versionID(t, mustPut(t, handler, "/images/g.txt", "governance", lockHeaders("GOVERNANCE", time.Now().Add(time.Hour))))
	body := "<Delete><Object><Key>c.txt</Key><VersionId>" + compliance + "</VersionId></Object><Object><Key>g.txt</Key><VersionId>" + governance + "</VersionId></Object></Delete>"
	response := serve(handler, http.MethodPost, "/images?delete", body)
	expectStatus(t, response, http.StatusOK, "AccessDenied")
	if strings.Contains(response.Body.String(), "<Deleted>") {
		t.Fatalf("locked versions were reported deleted: %s", response.Body.String())
	}
	expectObject(t, handler, "/images/c.txt?versionId="+compliance, "compliance")
	expectObject(t, handler, "/images/g.txt?versionId="+governance, "governance")
	response = serve(handler, http.MethodPost, "/images?delete", body, bypassHeader)
	expectStatus(t, response, http.StatusOK, "AccessDenied", "<Deleted><Key>g.txt</Key>")
	expectObject(t, handler, "/images/c.txt?versionId="+compliance, "compliance")
	expectStatus(t, serve(handler, http.MethodGet, "/images/g.txt?versionId="+governance, ""), http.StatusNotFound)
}

func TestDeleteObjectsRejectsMalformedAndConditionalRequests(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "keep")
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", "<Delete></Delete>"), http.StatusBadRequest, "MalformedXML")
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", "<Other><Object><Key>keep.txt</Key></Object></Other>"), http.StatusBadRequest, "MalformedXML")
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", `<Delete><Object><Key>keep.txt</Key><ETag>"abc"</ETag></Object></Delete>`), http.StatusOK, "NotImplemented")
	expectObject(t, handler, "/images/keep.txt", "keep")
}
