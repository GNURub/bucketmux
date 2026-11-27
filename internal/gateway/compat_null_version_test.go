package gateway

import (
	"encoding/xml"
	"net/http"
	"slices"
	"strconv"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func versionPage(t *testing.T, handler http.Handler, query string) (listVersionsResult, []string) {
	t.Helper()
	response := serve(handler, http.MethodGet, "/images?versions&"+query, "")
	expectStatus(t, response, http.StatusOK)
	var page listVersionsResult
	if err := xml.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	var entries []string
	for _, version := range page.Versions {
		entries = append(entries, version.Key+" "+version.VersionID+" "+strconv.FormatBool(version.IsLatest))
	}
	return page, entries
}

// S3 lists an object without versions as version "null". Tools such as
// "rclone purge" delete a bucket's content through that listing.
func TestObjectsWithoutVersionsAreTheNullVersion(t *testing.T) {
	handler := newSafetyHandler(t)
	for _, key := range []string{"a", "b", "c"} {
		mustPut(t, handler, "/images/"+key, key)
	}
	if _, got := versionPage(t, handler, ""); !slices.Equal(got, []string{"a null true", "b null true", "c null true"}) {
		t.Fatalf("%v", got)
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		expectStatus(t, serve(handler, method, "/images/a?versionId=null", ""), http.StatusOK)
	}
	expectStatus(t, serve(handler, http.MethodDelete, "/images/a?versionId=null", ""), http.StatusNoContent)
	expectStatus(t, serve(handler, http.MethodGet, "/images/a", ""), http.StatusNotFound)
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", "<Delete><Object><Key>b</Key><VersionId>null</VersionId></Object></Delete>"), http.StatusOK, "<Deleted>")
	expectStatus(t, serve(handler, http.MethodGet, "/images/b", ""), http.StatusNotFound)

	t.Run("mixed with versions, across pages", func(t *testing.T) {
		enableVersioning(t, handler)
		mustPut(t, handler, "/images/d", "versioned")
		var got []string
		query := "max-keys=1"
		for page := 0; page < 10; page++ {
			listed, entries := versionPage(t, handler, query)
			got = append(got, entries...)
			if !listed.IsTruncated {
				break
			}
			query = "max-keys=1&key-marker=" + listed.NextKeyMarker + "&version-id-marker=" + listed.NextVersionIDMarker
		}
		if len(got) != 2 || got[0] != "c null true" {
			t.Fatalf("%v", got)
		}
		// Deleting the null version of a pre-versioning object is permanent
		// and leaves no delete marker.
		expectStatus(t, serve(handler, http.MethodDelete, "/images/c?versionId=null", ""), http.StatusNoContent)
		if listed, got := versionPage(t, handler, "prefix=c"); len(got) != 0 || len(listed.DeleteMarkers) != 0 {
			t.Fatalf("%v %+v", got, listed.DeleteMarkers)
		}
	})
	t.Run("trash still protects an unversioned delete", func(t *testing.T) {
		if _, err := handler.svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: "bin", TrashEnabled: true, TrashRetentionDays: 1}); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/bin/k", "keep")
		expectStatus(t, serve(handler, http.MethodDelete, "/bin/k?versionId=null", ""), http.StatusNoContent)
		if entries, err := handler.svc.Store.ListTrashObjects(t.Context(), 10); err != nil || len(entries) != 1 {
			t.Fatalf("trash=%v err=%v", entries, err)
		}
	})
}
