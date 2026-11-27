package gateway

import (
	"net/http"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func TestDeletingAMissingKeySucceeds(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/a", "x")
	for _, target := range []string{"/images/missing", "/images/a?versionId=v-nothing"} {
		expectStatus(t, serve(handler, http.MethodDelete, target, ""), http.StatusNoContent)
	}
	expectObject(t, handler, "/images/a", "x")
	expectStatus(t, serve(handler, http.MethodDelete, "/images/a", ""), http.StatusNoContent)
	expectStatus(t, serve(handler, http.MethodDelete, "/images/a", ""), http.StatusNoContent)
	expectStatus(t, serve(handler, http.MethodPost, "/images?delete", "<Delete><Object><Key>a</Key></Object></Delete>"), http.StatusOK, "<Deleted><Key>a</Key></Deleted>")
	// A missing bucket is still an error.
	expectStatus(t, serve(handler, http.MethodDelete, "/nosuch/a", ""), http.StatusNotFound, "<Code>NoSuchBucket</Code>")
	expectStatus(t, serve(handler, http.MethodPost, "/nosuch?delete", "<Delete><Object><Key>a</Key></Object></Delete>"), http.StatusNotFound, "<Code>NoSuchBucket</Code>")
}

func TestDeleteBucket(t *testing.T) {
	handler := newSafetyHandler(t)
	create := func(name string) {
		t.Helper()
		expectStatus(t, serve(handler, http.MethodPut, "/"+name, ""), http.StatusOK)
	}
	notEmpty := func(name string) {
		t.Helper()
		expectStatus(t, serve(handler, http.MethodDelete, "/"+name, ""), http.StatusConflict, "<Code>BucketNotEmpty</Code>")
		expectStatus(t, serve(handler, http.MethodHead, "/"+name, ""), http.StatusOK)
	}
	deleted := func(name string) {
		t.Helper()
		expectStatus(t, serve(handler, http.MethodDelete, "/"+name, ""), http.StatusNoContent)
		expectStatus(t, serve(handler, http.MethodHead, "/"+name, ""), http.StatusNotFound)
	}
	t.Run("empty and missing", func(t *testing.T) {
		create("empty")
		deleted("empty")
		expectStatus(t, serve(handler, http.MethodDelete, "/empty", ""), http.StatusNotFound, "<Code>NoSuchBucket</Code>")
		create("empty")
	})
	t.Run("objects", func(t *testing.T) {
		create("objects")
		mustPut(t, handler, "/objects/a", "x")
		notEmpty("objects")
		expectStatus(t, serve(handler, http.MethodDelete, "/objects/a", ""), http.StatusNoContent)
		deleted("objects")
	})
	t.Run("versions and delete markers", func(t *testing.T) {
		create("versioned")
		mustPut(t, handler, "/versioned?versioning", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
		version := mustPut(t, handler, "/versioned/a", "x").Header().Get("X-Amz-Version-Id")
		marker := serve(handler, http.MethodDelete, "/versioned/a", "").Header().Get("X-Amz-Version-Id")
		notEmpty("versioned")
		expectStatus(t, serve(handler, http.MethodDelete, "/versioned/a?versionId="+version, ""), http.StatusNoContent)
		notEmpty("versioned")
		expectStatus(t, serve(handler, http.MethodDelete, "/versioned/a?versionId="+marker, ""), http.StatusNoContent)
		deleted("versioned")
	})
	t.Run("trash", func(t *testing.T) {
		create("trashed")
		if err := handler.svc.SaveBucket(t.Context(), domain.Bucket{Name: "trashed", TrashEnabled: true, TrashRetentionDays: 1}); err != nil {
			t.Fatal(err)
		}
		mustPut(t, handler, "/trashed/a", "x")
		expectStatus(t, serve(handler, http.MethodDelete, "/trashed/a", ""), http.StatusNoContent)
		notEmpty("trashed")
	})
	t.Run("multipart uploads", func(t *testing.T) {
		create("uploading")
		uploadID := startUpload(t, handler, "/uploading/a")
		notEmpty("uploading")
		expectStatus(t, serve(handler, http.MethodDelete, "/uploading/a?uploadId="+uploadID, ""), http.StatusNoContent)
		deleted("uploading")
	})
	t.Run("permissions", func(t *testing.T) {
		create("guarded")
		for name, input := range map[string]app.AccessCredentialInput{
			"read only":          {Role: domain.AccessRoleReadOnly},
			"no permission list": {},
			"other action":       {Permissions: []string{"s3:DeleteObject", "s3:CreateBucket"}},
			"other bucket":       {BucketPatterns: []string{"images"}},
			"prefix limited":     {PrefixPatterns: []string{"a/*"}},
		} {
			input.Name = name
			headers := credentialHeaders(t, handler, input)
			expectStatus(t, serve(handler, http.MethodDelete, "/guarded", "", headers), http.StatusForbidden, "AccessDenied")
		}
		for name, input := range map[string]app.AccessCredentialInput{
			"deleter":  {Permissions: []string{"s3:DeleteBucket"}},
			"wildcard": {Permissions: []string{"s3:*"}},
			"star":     {Permissions: []string{"*"}},
			"admin":    {Role: domain.AccessRoleAdmin},
		} {
			input.Name = name
			headers := credentialHeaders(t, handler, input)
			expectStatus(t, serve(handler, http.MethodDelete, "/guarded", "", headers), http.StatusNoContent)
			create("guarded")
		}
		expectStatus(t, serve(handler, http.MethodDelete, "/guarded", ""), http.StatusNoContent)
	})
	t.Run("subresource deletes never delete the bucket", func(t *testing.T) {
		create("keep")
		for _, query := range []string{"policy", "cors", "lifecycle", "tagging", "uploads", "versioning"} {
			expectStatus(t, serve(handler, http.MethodDelete, "/keep?"+query, ""), http.StatusNotImplemented)
		}
		expectStatus(t, serve(handler, http.MethodHead, "/keep", ""), http.StatusOK)
	})
}
