package gateway

import (
	"net/http"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func TestBucketConfigurationNeedsItsOwnPermission(t *testing.T) {
	const versioning, objectLock = "/images?versioning", "/images?object-lock"
	for name, tt := range map[string]struct {
		role             string
		permissions      []string
		versioning, lock int
	}{
		"create bucket only": {domain.AccessRoleReadWrite, []string{"s3:CreateBucket"}, 403, 403},
		"versioning only":    {domain.AccessRoleReadWrite, []string{"s3:PutBucketVersioning"}, 200, 403},
		"object lock only":   {domain.AccessRoleReadWrite, []string{"s3:PutBucketObjectLockConfiguration"}, 403, 200},
		"wildcard":           {domain.AccessRoleReadWrite, []string{"s3:*"}, 200, 200},
		"put wildcard":       {domain.AccessRoleReadWrite, []string{"s3:PutBucket*"}, 200, 200},
		// Both changes are hard or impossible to undo, so no role implies them.
		"no permission list":      {domain.AccessRoleReadWrite, nil, 403, 403},
		"admin":                   {domain.AccessRoleAdmin, []string{"s3:CreateBucket"}, 200, 200},
		"read only with wildcard": {domain.AccessRoleReadOnly, []string{"s3:*"}, 403, 403},
	} {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			headers := credentialHeaders(t, handler, app.AccessCredentialInput{Role: tt.role, Permissions: tt.permissions})
			expectStatus(t, serve(handler, http.MethodPut, versioning, versioningEnabledBody, headers), tt.versioning)
			expectStatus(t, serve(handler, http.MethodPut, objectLock, objectLockBody, headers), tt.lock)
		})
	}
	t.Run("create bucket permission still creates buckets", func(t *testing.T) {
		handler := newSafetyHandler(t)
		headers := credentialHeaders(t, handler, app.AccessCredentialInput{Permissions: []string{"s3:CreateBucket"}})
		expectStatus(t, serve(handler, http.MethodPut, "/another", "", headers), http.StatusOK)
	})
	t.Run("notifications need their own explicit permission", func(t *testing.T) {
		const target, none = "/images?notification", "<NotificationConfiguration/>"
		for name, tt := range map[string]struct {
			permissions []string
			status      int
		}{
			"no permission list": {nil, 403},
			"create bucket only": {[]string{"s3:CreateBucket"}, 403},
			"granted":            {[]string{"s3:PutBucketNotification"}, 200},
			"wildcard":           {[]string{"s3:*"}, 200},
		} {
			t.Run(name, func(t *testing.T) {
				handler := newSafetyHandler(t)
				headers := credentialHeaders(t, handler, app.AccessCredentialInput{Role: domain.AccessRoleReadWrite, Permissions: tt.permissions})
				expectStatus(t, serve(handler, http.MethodPut, target, none, headers), tt.status)
			})
		}
	})
	t.Run("creating a bucket with object lock needs the object lock permission", func(t *testing.T) {
		handler := newSafetyHandler(t)
		locked := headerMap{"X-Amz-Bucket-Object-Lock-Enabled": "true"}
		for name, tt := range map[string]struct {
			permissions []string
			status      int
		}{
			"no-list":     {nil, 403},
			"create-only": {[]string{"s3:CreateBucket"}, 403},
			"both":        {[]string{"s3:CreateBucket", "s3:PutBucketObjectLockConfiguration"}, 200},
		} {
			headers := credentialHeaders(t, handler, app.AccessCredentialInput{Role: domain.AccessRoleReadWrite, Permissions: tt.permissions})
			for key, value := range locked {
				headers[key] = value
			}
			expectStatus(t, serve(handler, http.MethodPut, "/locked-"+name, "", headers), tt.status)
		}
	})
	t.Run("root", func(t *testing.T) {
		handler := newSafetyHandler(t)
		expectStatus(t, serve(handler, http.MethodPut, versioning, versioningEnabledBody), http.StatusOK)
		expectStatus(t, serve(handler, http.MethodPut, objectLock, objectLockBody), http.StatusOK)
	})
}
