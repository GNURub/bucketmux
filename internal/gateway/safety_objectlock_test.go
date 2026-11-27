package gateway

import (
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

const (
	versioningEnabledBody   = `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
	versioningSuspendedBody = `<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`
	objectLockBody          = `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>`
	legalHoldOnBody         = `<LegalHold><Status>ON</Status></LegalHold>`
	legalHoldOffBody        = `<LegalHold><Status>OFF</Status></LegalHold>`
)

var bypassHeader = headerMap{"X-Amz-Bypass-Governance-Retention": "true"}

func retentionBody(mode string, until time.Time) string {
	return "<Retention><Mode>" + mode + "</Mode><RetainUntilDate>" + until.UTC().Format(time.RFC3339) + "</RetainUntilDate></Retention>"
}

func lockHeaders(mode string, until time.Time) headerMap {
	return headerMap{"X-Amz-Object-Lock-Mode": mode, "X-Amz-Object-Lock-Retain-Until-Date": until.UTC().Format(time.RFC3339)}
}

func enableObjectLock(t *testing.T, handler *Handler) {
	t.Helper()
	expectStatus(t, serve(handler, http.MethodPut, "/images?object-lock", objectLockBody), http.StatusOK)
}

func versionID(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	id := response.Header().Get("X-Amz-Version-Id")
	if id == "" {
		t.Fatalf("missing version id: %v", response.Header())
	}
	return id
}

// makeLockWithoutVersioning persists the inconsistent state older releases allowed.
func makeLockWithoutVersioning(t *testing.T, handler *Handler) {
	t.Helper()
	if err := handler.svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "images", ObjectLockEnabled: true}); err != nil {
		t.Fatal(err)
	}
}

func TestObjectLockBucketCannotSuspendVersioning(t *testing.T) {
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningSuspendedBody), http.StatusConflict, "<Code>InvalidBucketState</Code>")
	bucket, err := handler.svc.Store.GetBucket(t.Context(), "images")
	if err != nil || !bucket.VersioningEnabled {
		t.Fatalf("bucket=%+v err=%v", bucket, err)
	}
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
}

func TestInconsistentLockBucketFailsClosedUntilVersioningIsEnabled(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/a.txt", "original")
	makeLockWithoutVersioning(t, handler)
	expectStatus(t, serve(handler, http.MethodPut, "/images/a.txt", "replaced"), http.StatusConflict, "<Code>InvalidBucketState</Code>")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/a.txt", ""), http.StatusConflict, "<Code>InvalidBucketState</Code>")
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", "<Delete><Object><Key>a.txt</Key></Object></Delete>"), http.StatusOK, "<Error>")
	expectObject(t, handler, "/images/a.txt", "original")
	mustPut(t, handler, "/images/new.txt", "new objects are not destructive")
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
	mustPut(t, handler, "/images/a.txt", "replaced")
	expectObject(t, handler, "/images/a.txt", "replaced")
}

func TestRetentionCannotBeWeakened(t *testing.T) {
	now := time.Now().UTC()
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	mustPut(t, handler, "/images/c.txt", "compliance", lockHeaders("COMPLIANCE", now.Add(48*time.Hour)))
	for name, tt := range map[string]struct {
		body   string
		status int
	}{
		"downgrade mode":         {retentionBody("GOVERNANCE", now.Add(48*time.Hour)), http.StatusForbidden},
		"downgrade mode, longer": {retentionBody("GOVERNANCE", now.Add(96*time.Hour)), http.StatusForbidden},
		"shorten":                {retentionBody("COMPLIANCE", now.Add(time.Hour)), http.StatusForbidden},
		"empty mode":             {retentionBody("", now.Add(96*time.Hour)), http.StatusBadRequest},
		"invalid mode":           {retentionBody("NONE", now.Add(96*time.Hour)), http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodPut, "/images/c.txt?retention", tt.body, bypassHeader), tt.status)
			expectStatus(t, serve(handler, http.MethodGet, "/images/c.txt?retention", ""), http.StatusOK, "<Mode>COMPLIANCE</Mode>")
		})
	}
	expectStatus(t, serve(handler, http.MethodPut, "/images/c.txt?retention", retentionBody("COMPLIANCE", now.Add(96*time.Hour))), http.StatusOK)
	for name, headers := range map[string]headerMap{
		"retain-until without mode": {"X-Amz-Object-Lock-Retain-Until-Date": now.Add(time.Hour).Format(time.RFC3339)},
		"mode without retain-until": {"X-Amz-Object-Lock-Mode": "GOVERNANCE"},
		"unparsable retain-until":   {"X-Amz-Object-Lock-Mode": "GOVERNANCE", "X-Amz-Object-Lock-Retain-Until-Date": "tomorrow"},
		"invalid legal hold":        {"X-Amz-Object-Lock-Legal-Hold": "YES"},
	} {
		t.Run("put with "+name, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodPut, "/images/bad.txt", "x", headers), http.StatusBadRequest)
		})
	}
}

func TestObjectLockActionsRequireTheirOwnPermissions(t *testing.T) {
	now := time.Now().UTC()
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	locked := versionID(t, mustPut(t, handler, "/images/g.txt", "governed", lockHeaders("GOVERNANCE", now.Add(time.Hour))))
	writer := credentialHeaders(t, handler, app.AccessCredentialInput{Permissions: []string{"s3:GetObject", "s3:PutObject", "s3:DeleteObject"}})
	for name, request := range map[string]struct {
		method, target, body string
		headers              headerMap
	}{
		"bypass delete":           {http.MethodDelete, "/images/g.txt", "", bypassHeader},
		"bypass versioned delete": {http.MethodDelete, "/images/g.txt?versionId=" + locked, "", bypassHeader},
		"put retention":           {http.MethodPut, "/images/g.txt?retention", retentionBody("GOVERNANCE", now.Add(2*time.Hour)), nil},
		"put legal hold":          {http.MethodPut, "/images/g.txt?legal-hold", legalHoldOffBody, nil},
		"upload with retention":   {http.MethodPut, "/images/h.txt", "x", lockHeaders("GOVERNANCE", now.Add(time.Hour))},
		"upload with legal hold":  {http.MethodPut, "/images/h.txt", "x", headerMap{"X-Amz-Object-Lock-Legal-Hold": "ON"}},
	} {
		t.Run(name, func(t *testing.T) {
			expectStatus(t, serve(handler, request.method, request.target, request.body, writer, request.headers), http.StatusForbidden, "AccessDenied")
		})
	}
	bulk := serve(handler, http.MethodPost, "/images?delete", "<Delete><Object><Key>g.txt</Key><VersionId>"+locked+"</VersionId></Object></Delete>", writer, bypassHeader)
	expectStatus(t, bulk, http.StatusOK, "AccessDenied")
	expectObject(t, handler, "/images/g.txt?versionId="+locked, "governed")

	// A plain read-write credential never receives the power over object lock
	// implicitly.
	unlisted := credentialHeaders(t, handler, app.AccessCredentialInput{Name: "unlisted"})
	expectStatus(t, serve(handler, http.MethodDelete, "/images/g.txt", "", unlisted, bypassHeader), http.StatusForbidden)
	for name, request := range map[string]struct {
		target, body string
		headers      headerMap
	}{
		"set legal hold":             {"/images/g.txt?legal-hold", "<LegalHold><Status>ON</Status></LegalHold>", nil},
		"release legal hold":         {"/images/g.txt?legal-hold", legalHoldOffBody, nil},
		"release on a version":       {"/images/g.txt?legal-hold&versionId=" + locked, legalHoldOffBody, nil},
		"put retention":              {"/images/g.txt?retention", retentionBody("GOVERNANCE", now.Add(2*time.Hour)), nil},
		"upload with retention":      {"/images/h.txt", "x", lockHeaders("GOVERNANCE", now.Add(time.Hour))},
		"upload with legal hold":     {"/images/h.txt", "x", headerMap{"X-Amz-Object-Lock-Legal-Hold": "ON"}},
		"upload releasing the hold":  {"/images/g.txt", "x", headerMap{"X-Amz-Object-Lock-Legal-Hold": "OFF"}},
		"copy with a new legal hold": {"/images/h.txt", "", headerMap{"X-Amz-Copy-Source": "/images/g.txt", "X-Amz-Object-Lock-Legal-Hold": "ON"}},
	} {
		t.Run("unlisted "+name, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodPut, request.target, request.body, unlisted, request.headers), http.StatusForbidden, "AccessDenied")
		})
	}
	// Ordinary reads and writes still work without a permission list.
	mustPut(t, handler, "/images/plain.txt", "x", unlisted)
	expectStatus(t, serve(handler, http.MethodGet, "/images/g.txt?legal-hold", "", unlisted), http.StatusOK)

	for name, input := range map[string]app.AccessCredentialInput{
		"explicit": {Permissions: []string{"s3:DeleteObject", "s3:BypassGovernanceRetention", "s3:PutObjectRetention", "s3:PutObjectLegalHold"}},
		"wildcard": {Permissions: []string{"s3:*"}},
		"star":     {Permissions: []string{"*"}},
		"admin":    {Role: domain.AccessRoleAdmin},
	} {
		t.Run("allowed "+name, func(t *testing.T) {
			input.Name = name
			headers := credentialHeaders(t, handler, input)
			id := versionID(t, mustPut(t, handler, "/images/"+name+".txt", "x", lockHeaders("GOVERNANCE", now.Add(time.Hour))))
			expectStatus(t, serve(handler, http.MethodPut, "/images/"+name+".txt?retention", retentionBody("GOVERNANCE", now.Add(2*time.Hour)), headers), http.StatusOK)
			expectStatus(t, serve(handler, http.MethodPut, "/images/"+name+".txt?legal-hold", legalHoldOffBody, headers), http.StatusOK)
			expectStatus(t, serve(handler, http.MethodDelete, "/images/"+name+".txt?versionId="+id, "", headers, bypassHeader), http.StatusNoContent)
		})
	}
}

func TestOverwritesKeepLockedVersions(t *testing.T) {
	handler := newSafetyHandler(t)
	enableObjectLock(t, handler)
	locked := versionID(t, mustPut(t, handler, "/images/k.txt", "locked", lockHeaders("COMPLIANCE", time.Now().Add(time.Hour))))
	mustPut(t, handler, "/images/src.txt", "copy-source")
	mustPut(t, handler, "/images/k.txt", "newer")
	mustPut(t, handler, "/images/k.txt", "", headerMap{"X-Amz-Copy-Source": "/images/src.txt"})
	expectObject(t, handler, "/images/k.txt?versionId="+locked, "locked")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/k.txt?versionId="+locked, ""), http.StatusForbidden)
}

// A held object in a bucket that is not versioned can only come from older
// state, and must never be destroyed.
func TestUnversionedHeldObjectCannotBeOverwrittenOrDeleted(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/held.txt", "held")
	mustPut(t, handler, "/images/src.txt", "other")
	if err := handler.svc.Store.RewriteObjectAttributes(t.Context(), "images", "held.txt", "", func(current, _ *domain.ObjectRecord) error {
		current.LegalHold = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, serve(handler, http.MethodPut, "/images/held.txt", "overwritten"), http.StatusForbidden)
	expectStatus(t, serve(handler, http.MethodPut, "/images/held.txt", "", headerMap{"X-Amz-Copy-Source": "/images/src.txt"}), http.StatusForbidden)
	uploadID := startUpload(t, handler, "/images/held.txt")
	part := serve(handler, http.MethodPut, "/images/held.txt?partNumber=1&uploadId="+uploadID, "multipart")
	complete := "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + part.Header().Get("ETag") + "</ETag></Part></CompleteMultipartUpload>"
	expectStatus(t, serve(handler, http.MethodPost, "/images/held.txt?uploadId="+uploadID, complete), http.StatusForbidden)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/held.txt", ""), http.StatusForbidden)
	expectObject(t, handler, "/images/held.txt", "held")
}

func TestUnreadableLockAttributesFailClosed(t *testing.T) {
	for name, statement := range map[string]string{
		"corrupt retain-until": `UPDATE object_attributes SET retain_until = 'garbage'`,
		"missing table":        `ALTER TABLE object_attributes RENAME TO object_attributes_gone`,
	} {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			mustPut(t, handler, "/images/a.txt", "original", headerMap{"X-Amz-Meta-Owner": "x"})
			db, err := sql.Open("turso", handler.svc.Config.Server.DBPath+"?_busy_timeout=5000")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			if _, err := db.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
			for _, request := range []*httptest.ResponseRecorder{
				serve(handler, http.MethodPut, "/images/a.txt", "overwritten"),
				serve(handler, http.MethodDelete, "/images/a.txt", ""),
			} {
				if request.Code < 400 {
					t.Errorf("destructive request succeeded with status %d", request.Code)
				}
			}
			record, account, err := handler.svc.Store.GetObjectWithProvider(t.Context(), "images", "a.txt")
			if err != nil {
				t.Fatalf("index entry lost: %v", err)
			}
			adapter, _ := handler.svc.Providers.Get(account.Kind)
			body, _, err := adapter.Get(t.Context(), account, record)
			if err != nil {
				t.Fatalf("blob lost: %v", err)
			}
			defer func() { _ = body.Close() }()
			content, _ := io.ReadAll(body)
			if string(content) != "original" {
				t.Fatalf("blob=%q, want original", content)
			}
		})
	}
}

func TestVersionedBlobsSurviveSuspendedVersioning(t *testing.T) {
	setup := func(t *testing.T) (*Handler, string, string) {
		handler := newSafetyHandler(t)
		first := ""
		// The "null" version is stored at the default physical location.
		mustPut(t, handler, "/images/v.txt", "pre-versioning")
		expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
		first = versionID(t, mustPut(t, handler, "/images/v.txt", "version-one"))
		second := versionID(t, mustPut(t, handler, "/images/v.txt", "version-two"))
		expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningSuspendedBody), http.StatusOK)
		return handler, first, second
	}
	// As in S3, a suspended write or delete replaces the "null" version and
	// keeps every other version.
	assertHistory := func(t *testing.T, handler *Handler, null, first, second string) {
		t.Helper()
		if null == "" {
			expectStatus(t, serve(handler, http.MethodGet, "/images/v.txt?versionId=null", ""), http.StatusNotFound)
		} else {
			expectObject(t, handler, "/images/v.txt?versionId=null", null)
		}
		expectObject(t, handler, "/images/v.txt?versionId="+first, "version-one")
		expectObject(t, handler, "/images/v.txt?versionId="+second, "version-two")
	}
	t.Run("overwrite", func(t *testing.T) {
		handler, first, second := setup(t)
		mustPut(t, handler, "/images/v.txt", "suspended-one")
		assertHistory(t, handler, "suspended-one", first, second)
		mustPut(t, handler, "/images/v.txt", "suspended-two")
		expectObject(t, handler, "/images/v.txt", "suspended-two")
		assertHistory(t, handler, "suspended-two", first, second)
		expectStatus(t, serve(handler, http.MethodDelete, "/images/v.txt", ""), http.StatusNoContent)
		assertHistory(t, handler, "", first, second)
	})
	t.Run("delete", func(t *testing.T) {
		handler, first, second := setup(t)
		expectStatus(t, serve(handler, http.MethodDelete, "/images/v.txt", ""), http.StatusNoContent)
		assertHistory(t, handler, "", first, second)
		// A new object under the same key must not inherit the old version id.
		put := mustPut(t, handler, "/images/v.txt", "fresh")
		if got := serve(handler, http.MethodHead, "/images/v.txt", "").Header().Get("X-Amz-Version-Id"); got != "" {
			t.Fatalf("new object inherited version id %q (put %v)", got, put.Header())
		}
		assertHistory(t, handler, "fresh", first, second)
	})
	t.Run("trash purge", func(t *testing.T) {
		handler := newSafetyHandler(t)
		bucket, err := handler.svc.Store.GetBucket(t.Context(), "images")
		if err != nil {
			t.Fatal(err)
		}
		bucket.TrashEnabled = true
		if err := handler.svc.Store.UpsertBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/images/t.txt", "trashed")
		expectStatus(t, serve(handler, http.MethodDelete, "/images/t.txt", ""), http.StatusNoContent)
		mustPut(t, handler, "/images/t.txt", "replacement")
		trash, err := handler.svc.Store.ListTrashObjects(t.Context(), 10)
		if err != nil || len(trash) != 1 {
			t.Fatalf("trash=%v err=%v", trash, err)
		}
		if err := handler.svc.PurgeTrashObject(t.Context(), trash[0].ID); err != nil {
			t.Fatal(err)
		}
		expectObject(t, handler, "/images/t.txt", "replacement")
	})
}

func TestDeletingAnOldDeleteMarkerKeepsTheCurrentObject(t *testing.T) {
	handler := newSafetyHandler(t)
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningEnabledBody), http.StatusOK)
	mustPut(t, handler, "/images/m.txt", "one")
	marker := versionID(t, serve(handler, http.MethodDelete, "/images/m.txt", ""))
	expectStatus(t, serve(handler, http.MethodPut, "/images?versioning", versioningSuspendedBody), http.StatusOK)
	mustPut(t, handler, "/images/m.txt", "current-unversioned")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/m.txt?versionId="+marker, ""), http.StatusNoContent)
	expectObject(t, handler, "/images/m.txt", "current-unversioned")
}
