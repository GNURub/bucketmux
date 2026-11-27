package gateway

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

type versionsPage struct {
	IsTruncated         bool   `xml:"IsTruncated"`
	NextKeyMarker       string `xml:"NextKeyMarker"`
	NextVersionIDMarker string `xml:"NextVersionIdMarker"`
	Versions            []struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId"`
		IsLatest  bool   `xml:"IsLatest"`
	} `xml:"Version"`
	DeleteMarkers []struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId"`
		IsLatest  bool   `xml:"IsLatest"`
	} `xml:"DeleteMarker"`
	CommonPrefixes []string `xml:"CommonPrefixes>Prefix"`
}

func listVersions(t *testing.T, handler http.Handler, query url.Values) versionsPage {
	t.Helper()
	response := serve(handler, http.MethodGet, "/images?versions&"+query.Encode(), "")
	expectStatus(t, response, http.StatusOK)
	var page versionsPage
	if err := xml.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	return page
}

func versionedFixture(t *testing.T) (*Handler, map[string]string) {
	t.Helper()
	handler := newSafetyHandler(t)
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
	latest := map[string]string{}
	for _, key := range []string{"a.txt", "a.txt", "a.txt", "dir/one", "dir/two", "dir/two", "other/x", "z.txt", "z.txt"} {
		latest[key] = versionID(t, mustPut(t, handler, "/images/"+key, key))
	}
	return handler, latest
}

// walkVersions pages through a listing and returns one line per entry.
func walkVersions(t *testing.T, handler http.Handler, query url.Values, onPage func(versionsPage)) []string {
	t.Helper()
	var entries []string
	for pages := 0; pages < 30; pages++ {
		page := listVersions(t, handler, query)
		for _, version := range page.Versions {
			entries = append(entries, version.Key+" "+version.VersionID+fmt.Sprint(" ", version.IsLatest))
		}
		for _, marker := range page.DeleteMarkers {
			entries = append(entries, marker.Key+" "+marker.VersionID+fmt.Sprint(" ", marker.IsLatest))
		}
		entries = append(entries, page.CommonPrefixes...)
		if onPage != nil {
			onPage(page)
		}
		if !page.IsTruncated {
			if page.NextKeyMarker != "" || page.NextVersionIDMarker != "" {
				t.Errorf("a final page has next markers: %+v", page)
			}
			return entries
		}
		if page.NextKeyMarker == "" {
			t.Fatalf("truncated page without a next marker: %+v", page)
		}
		query.Set("key-marker", page.NextKeyMarker)
		query.Del("version-id-marker")
		if page.NextVersionIDMarker != "" {
			query.Set("version-id-marker", page.NextVersionIDMarker)
		}
	}
	t.Fatal("pagination never ended")
	return nil
}

func TestListObjectVersionsPaginatesWithMarkers(t *testing.T) {
	handler, latest := versionedFixture(t)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/other/x", ""), http.StatusNoContent)
	all := walkVersions(t, handler, url.Values{}, nil)
	if len(all) != 10 {
		t.Fatalf("entries=%v", all)
	}
	if !slices.Contains(all, "a.txt "+latest["a.txt"]+" true") || slices.Contains(all, "other/x "+latest["other/x"]+" true") {
		t.Errorf("latest flags are wrong: %v", all)
	}
	for _, size := range []string{"1", "2", "3", "9", "10", "11"} {
		paged := walkVersions(t, handler, url.Values{"max-keys": {size}}, nil)
		slices.Sort(paged)
		sorted := slices.Sorted(slices.Values(all))
		if !slices.Equal(paged, sorted) {
			t.Errorf("max-keys=%s entries=%v, want %v", size, paged, sorted)
		}
	}
	if page := listVersions(t, handler, url.Values{"max-keys": {"10"}}); page.IsTruncated {
		t.Error("a complete page is marked truncated")
	}
	after := walkVersions(t, handler, url.Values{"key-marker": {"dir/two"}}, nil)
	if len(after) != 4 {
		t.Errorf("entries after key-marker=%v", after)
	}
}

func TestListObjectVersionsGroupsByDelimiter(t *testing.T) {
	handler, _ := versionedFixture(t)
	for _, size := range []string{"1000", "1", "2"} {
		var prefixes []string
		entries := walkVersions(t, handler, url.Values{"delimiter": {"/"}, "max-keys": {size}}, func(page versionsPage) {
			prefixes = append(prefixes, page.CommonPrefixes...)
		})
		if !slices.Equal(prefixes, []string{"dir/", "other/"}) || len(entries) != 7 {
			t.Errorf("max-keys=%s prefixes=%v entries=%v", size, prefixes, entries)
		}
	}
	if nested := walkVersions(t, handler, url.Values{"delimiter": {"/"}, "prefix": {"dir/"}}, nil); len(nested) != 3 {
		t.Errorf("nested=%v", nested)
	}
}

// Emptying a bucket deletes every listed version before asking for more.
func TestListObjectVersionsSurvivesDeletingTheMarkerVersion(t *testing.T) {
	handler, _ := versionedFixture(t)
	deleted := 0
	walkVersions(t, handler, url.Values{"max-keys": {"2"}}, func(page versionsPage) {
		for _, version := range page.Versions {
			expectStatus(t, serve(handler, http.MethodDelete, "/images/"+version.Key+"?versionId="+version.VersionID, ""), http.StatusNoContent)
			deleted++
		}
	})
	if left := listVersions(t, handler, url.Values{}); deleted != 9 || len(left.Versions) != 0 {
		t.Errorf("deleted=%d left=%+v", deleted, left.Versions)
	}
}

func TestListObjectVersionsRejectsUnusableParameters(t *testing.T) {
	handler, latest := versionedFixture(t)
	for _, query := range []string{"version-id-marker=" + latest["a.txt"], "max-keys=-1", "max-keys=many"} {
		expectStatus(t, serve(handler, http.MethodGet, "/images?versions&"+query, ""), http.StatusBadRequest, "InvalidArgument")
	}
	if page := listVersions(t, handler, url.Values{"max-keys": {"0"}}); page.IsTruncated || len(page.Versions) != 0 {
		t.Errorf("max-keys=0 page=%+v", page)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/absent?versions", ""), http.StatusNotFound, "NoSuchBucket")
}

func TestListingAMissingBucketDoesNotCreateIt(t *testing.T) {
	handler := newSafetyHandler(t)
	reader := credentialHeaders(t, handler, app.AccessCredentialInput{Role: domain.AccessRoleReadOnly})
	for _, query := range []string{"list-type=2", "", "versions", "versioning", "object-lock", "location", "notification"} {
		for _, headers := range []headerMap{nil, reader} {
			response := serve(handler, http.MethodGet, "/absent?"+query, "", headers)
			if query != "location" && query != "notification" {
				expectStatus(t, response, http.StatusNotFound, "<Code>NoSuchBucket</Code>")
			} else if response.Code != http.StatusOK && response.Code != http.StatusNotFound {
				t.Errorf("%s status=%d", query, response.Code)
			}
		}
	}
	expectStatus(t, serve(handler, http.MethodGet, "/absent/key", "", reader), http.StatusNotFound)
	expectStatus(t, serve(handler, http.MethodHead, "/absent", "", reader), http.StatusNotFound)
	if _, err := handler.svc.Store.GetBucket(t.Context(), "absent"); err == nil {
		t.Fatal("a read created the bucket")
	}
	// Writes still create buckets.
	mustPut(t, handler, "/fresh/key", "x")
	expectStatus(t, serve(handler, http.MethodGet, "/fresh?list-type=2", ""), http.StatusOK, "<Key>key</Key>")
}
