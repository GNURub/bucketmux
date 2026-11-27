package gateway

import (
	"net/http"
	"slices"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

func setVersioning(t *testing.T, handler *Handler, status string) {
	t.Helper()
	mustPut(t, handler, "/images?versioning", "<VersioningConfiguration><Status>"+status+"</Status></VersioningConfiguration>")
}

// allVersionPages follows the markers one entry at a time and fails instead of
// looping.
func allVersionPages(t *testing.T, handler http.Handler) []string {
	t.Helper()
	var all []string
	query := "max-keys=1"
	for range 20 {
		page, entries := versionPage(t, handler, query)
		for _, marker := range page.DeleteMarkers {
			entries = append(entries, marker.Key+" marker")
		}
		all = append(all, entries...)
		if !page.IsTruncated {
			return all
		}
		query = "max-keys=1&key-marker=" + page.NextKeyMarker + "&version-id-marker=" + page.NextVersionIDMarker
	}
	t.Fatalf("version pagination does not end: %v", all)
	return nil
}

func nullEntries(entries []string) int {
	count := 0
	for _, entry := range entries {
		if entry == "k null true" || entry == "k null false" {
			count++
		}
	}
	return count
}

// oldNewCurrent writes "first" without versioning, "second" with it, and
// leaves the bucket suspended.
func suspendedAfterOneCycle(t *testing.T) *Handler {
	t.Helper()
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/k", "first")
	setVersioning(t, handler, "Enabled")
	mustPut(t, handler, "/images/k", "second")
	setVersioning(t, handler, "Suspended")
	return handler
}

func TestSuspendedWriteReplacesTheStoredNullVersion(t *testing.T) {
	handler := suspendedAfterOneCycle(t)
	mustPut(t, handler, "/images/k", "third")

	entries := allVersionPages(t, handler)
	if len(entries) != 2 || entries[0] != "k null true" || nullEntries(entries) != 1 {
		t.Fatalf("entries=%v", entries)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?versionId=null", ""), http.StatusOK, "third")
	if _, err := handler.svc.Store.GetObjectVersion(t.Context(), "images", "k", "null"); err != store.ErrNotFound {
		t.Fatalf("the replaced null version row is still stored: %v", err)
	}
	// Another cycle keeps exactly one null version.
	setVersioning(t, handler, "Enabled")
	mustPut(t, handler, "/images/k", "fourth")
	setVersioning(t, handler, "Suspended")
	mustPut(t, handler, "/images/k", "fifth")
	if entries := allVersionPages(t, handler); nullEntries(entries) != 1 {
		t.Fatalf("entries=%v", entries)
	}
}

func TestSuspendedDeleteReplacesTheStoredNullVersion(t *testing.T) {
	handler := suspendedAfterOneCycle(t)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k", ""), http.StatusNoContent)
	entries := allVersionPages(t, handler)
	if len(entries) != 1 || nullEntries(entries) != 0 {
		t.Fatalf("entries=%v", entries)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?versionId=null", ""), http.StatusNotFound)

	t.Run("of a hidden key", func(t *testing.T) {
		handler := newSafetyHandler(t)
		mustPut(t, handler, "/images/k", "first")
		setVersioning(t, handler, "Enabled")
		expectStatus(t, serve(handler, http.MethodDelete, "/images/k", ""), http.StatusNoContent)
		setVersioning(t, handler, "Suspended")
		expectStatus(t, serve(handler, http.MethodDelete, "/images/k", ""), http.StatusNoContent)
		if entries := allVersionPages(t, handler); nullEntries(entries) != 0 {
			t.Fatalf("entries=%v", entries)
		}
	})
	t.Run("keeps the replaced bytes in the trash", func(t *testing.T) {
		handler := newSafetyHandler(t)
		if _, err := handler.svc.Store.CreateBucket(t.Context(), domain.Bucket{Name: "bin", TrashEnabled: true, TrashRetentionDays: 1, VersioningEnabled: true}); err != nil {
			t.Fatal(err)
		}
		bucket, err := handler.svc.Store.GetBucket(t.Context(), "bin")
		if err != nil {
			t.Fatal(err)
		}
		bucket.VersioningEnabled = false
		if err := handler.svc.SaveBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/bin/k", "first")
		bucket.VersioningEnabled = true
		if err := handler.svc.SaveBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/bin/k", "second")
		bucket.VersioningEnabled = false
		if err := handler.svc.SaveBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		expectStatus(t, serve(handler, http.MethodDelete, "/bin/k", ""), http.StatusNoContent)
		if entries, err := handler.svc.Store.ListTrashObjects(t.Context(), 10); err != nil || len(entries) != 2 {
			t.Fatalf("trash=%d err=%v, want the current object and the null version", len(entries), err)
		}
	})
}

func TestSuspendedWritesDoNotReplaceALockedNullVersion(t *testing.T) {
	handler := suspendedAfterOneCycle(t)
	row, err := handler.svc.Store.GetObjectVersion(t.Context(), "images", "k", "null")
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.svc.Store.RewriteObjectAttributes(t.Context(), "images", "k", "null", func(_, version *domain.ObjectRecord) error {
		version.LegalHold = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, response := range []int{
		serve(handler, http.MethodPut, "/images/k", "third").Code,
		serve(handler, http.MethodDelete, "/images/k", "").Code,
	} {
		if response != http.StatusForbidden {
			t.Fatalf("status=%d, want 403", response)
		}
	}
	kept, err := handler.svc.Store.GetObjectVersion(t.Context(), "images", "k", "null")
	if err != nil || kept.RemoteKey != row.RemoteKey || !kept.LegalHold {
		t.Fatalf("locked null version changed: %+v err=%v", kept, err)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/k", ""), http.StatusOK, "second")
}

// duplicatedNull builds the state older builds could leave behind: the current
// object has no version while a "null" version row holds older bytes.
func duplicatedNull(t *testing.T) *Handler {
	t.Helper()
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/k", "newer")
	mustPut(t, handler, "/images/other", "older")
	row, err := handler.svc.Store.GetObject(t.Context(), "images", "other")
	if err != nil {
		t.Fatal(err)
	}
	row.Key, row.VersionID = "k", "null"
	row.CreatedAt = row.CreatedAt.Add(-1e9)
	if _, err := handler.svc.Store.ApplyObjectChange(t.Context(), store.ObjectChange{Bucket: "images", Key: "k", AddVersions: []domain.ObjectRecord{row}}); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, serve(handler, http.MethodDelete, "/images/other", ""), http.StatusNoContent)
	return handler
}

func TestStoredDuplicateNullVersionsResolveToTheCurrentObject(t *testing.T) {
	handler := duplicatedNull(t)
	if got := allVersionPages(t, handler); !slices.Equal(got, []string{"k null true"}) {
		t.Fatalf("%v", got)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?versionId=null", ""), http.StatusOK, "newer")
	if response := serve(handler, http.MethodHead, "/images/k?versionId=null", ""); response.Header().Get("ETag") != serve(handler, http.MethodHead, "/images/k", "").Header().Get("ETag") {
		t.Fatalf("HEAD null names other content: %v", response.Header())
	}
	mustPut(t, handler, "/images/k?tagging&versionId=null", "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>")
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?tagging&versionId=null", ""), http.StatusOK, "<Key>a</Key>")
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?tagging", ""), http.StatusOK, "<Key>a</Key>")
	if row, err := handler.svc.Store.GetObjectVersion(t.Context(), "images", "k", "null"); err != nil || len(row.Tags) != 0 {
		t.Fatalf("the shadowed row was tagged: %+v err=%v", row.Tags, err)
	}
	// Deleting "null" deletes what "null" served, and nothing else.
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k?versionId=null", ""), http.StatusNoContent)
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?versionId=null", ""), http.StatusOK, "older")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k?versionId=null", ""), http.StatusNoContent)
	if got := allVersionPages(t, handler); len(got) != 0 {
		t.Fatalf("%v", got)
	}
}

func TestVersionedBucketsWithDuplicateNullVersionsPageToTheEnd(t *testing.T) {
	handler := duplicatedNull(t)
	setVersioning(t, handler, "Enabled")
	if got := allVersionPages(t, handler); !slices.Equal(got, []string{"k null true"}) {
		t.Fatalf("%v", got)
	}
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k?versionId=null", ""), http.StatusNoContent)
	// The older row becomes current again and is still the null version.
	expectStatus(t, serve(handler, http.MethodGet, "/images/k", ""), http.StatusOK, "older")
}

func TestUnversionedObjectsAcceptLockAndTagRequestsForTheNullVersion(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/k", "content")
	mustPut(t, handler, "/images?object-lock", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>")
	if got := allVersionPages(t, handler); !slices.Equal(got, []string{"k null true"}) {
		t.Fatalf("%v", got)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?tagging&versionId=null", ""), http.StatusOK)
	mustPut(t, handler, "/images/k?tagging&versionId=null", "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k?tagging&versionId=null", ""), http.StatusNoContent)
	mustPut(t, handler, "/images/k?legal-hold&versionId=null", "<LegalHold><Status>ON</Status></LegalHold>")
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?legal-hold&versionId=null", ""), http.StatusOK, "<Status>ON</Status>")
	mustPut(t, handler, "/images/k?retention&versionId=null", "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2099-01-01T00:00:00Z</RetainUntilDate></Retention>")
	expectStatus(t, serve(handler, http.MethodGet, "/images/k?retention&versionId=null", ""), http.StatusOK, "<Mode>GOVERNANCE</Mode>")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k?versionId=null", ""), http.StatusForbidden)
}
