package admin

// Object versions, multipart uploads, object lock and bucket lifecycle rules.
// Every mutation goes through app.Service, which enforces object lock and legal
// hold under the per-key lock and releases blobs through the cleanup outbox.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

const maxAdminListLimit = 1000

type objectVersionResponse struct {
	Key               string    `json:"key"`
	VersionID         string    `json:"version_id"`
	IsLatest          bool      `json:"is_latest"`
	IsDeleteMarker    bool      `json:"is_delete_marker"`
	Size              int64     `json:"size"`
	ETag              string    `json:"etag,omitempty"`
	ProviderAccountID string    `json:"provider_account_id,omitempty"`
	LastModified      time.Time `json:"last_modified"`
}

type objectVersionListResponse struct {
	Bucket              string                  `json:"bucket"`
	Prefix              string                  `json:"prefix,omitempty"`
	Versions            []objectVersionResponse `json:"versions"`
	NextKeyMarker       string                  `json:"next_key_marker,omitempty"`
	NextVersionIDMarker string                  `json:"next_version_id_marker,omitempty"`
}

type multipartUploadResponse struct {
	UploadID  string    `json:"upload_id"`
	Bucket    string    `json:"bucket"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"created_at"`
}

type multipartListResponse struct {
	Uploads            []multipartUploadResponse `json:"uploads"`
	NextKeyMarker      string                    `json:"next_key_marker,omitempty"`
	NextUploadIDMarker string                    `json:"next_upload_id_marker,omitempty"`
}

type objectReference struct {
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	VersionID string `json:"version_id"`
}

func (o objectReference) valid() bool { return o.Bucket != "" && o.Key != "" }

func queryObjectReference(r *http.Request) objectReference {
	query := r.URL.Query()
	return objectReference{Bucket: query.Get("bucket"), Key: query.Get("key"), VersionID: query.Get("version_id")}
}

// decodeStrictJSON refuses unknown fields, so that a mistyped protection setting
// is reported instead of being taken for its zero value.
func decodeStrictJSON(w http.ResponseWriter, r *http.Request, out any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		writeProblem(w, http.StatusBadRequest, "invalid-json", err.Error())
		return false
	}
	return true
}

// requireDeleteConfirmation refuses a destructive request without the object
// deletion phrase.
func requireDeleteConfirmation(w http.ResponseWriter, confirm string) bool {
	if confirm != objectDeleteConfirmationPhrase {
		writeProblem(w, http.StatusBadRequest, "invalid-confirmation", fmt.Sprintf("confirmation must exactly match %q", objectDeleteConfirmationPhrase))
		return false
	}
	return true
}

func writeProtectionError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, app.ErrObjectLocked):
		writeProblem(w, http.StatusConflict, "object-locked", err.Error())
	case errors.Is(err, app.ErrNoSuchBucket), errors.Is(err, store.ErrNoSuchBucket):
		writeProblem(w, http.StatusNotFound, "bucket-not-found", "bucket not found")
	case errors.Is(err, store.ErrBucketChanged):
		writeProblem(w, http.StatusConflict, "bucket-changed", err.Error())
	case errors.Is(err, store.ErrPlacementProviderMissing):
		writeProblem(w, http.StatusConflict, "placement-provider-missing", err.Error())
	case errors.Is(err, app.ErrNoSuchUpload):
		writeProblem(w, http.StatusNotFound, "upload-not-found", err.Error())
	case errors.Is(err, store.ErrNotFound):
		writeProblem(w, http.StatusNotFound, "not-found", "object, version or bucket not found")
	case errors.Is(err, app.ErrInvalidObjectLockRequest), errors.Is(err, app.ErrInvalidBucketState), errors.Is(err, app.ErrInvalidNotification), errors.Is(err, app.ErrInvalidTag), errors.Is(err, app.ErrTooManyTags):
		writeProblem(w, http.StatusBadRequest, "invalid-request", err.Error())
	default:
		writeProblem(w, http.StatusInternalServerError, "operation-failed", err.Error())
	}
}

// queryLimit reads the page size of a listing. An omitted one is fallback; one
// that is not between 1 and highest is refused instead of being replaced.
func queryLimit(w http.ResponseWriter, r *http.Request, fallback, highest int) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return fallback, true
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > highest {
		writeProblem(w, http.StatusBadRequest, "invalid-limit", fmt.Sprintf("limit must be between 1 and %d", highest))
		return 0, false
	}
	return limit, true
}

// listParameters reads the bucket and page size of a listing and verifies that
// the bucket exists, so that a mistyped name is not reported as empty.
func (h *Handler) listParameters(w http.ResponseWriter, r *http.Request) (string, int, bool) {
	bucket := r.URL.Query().Get("bucket")
	if bucket == "" {
		writeProblem(w, http.StatusBadRequest, "missing-bucket", "bucket is required")
		return "", 0, false
	}
	limit, ok := queryLimit(w, r, maxAdminListLimit, maxAdminListLimit)
	if !ok {
		return "", 0, false
	}
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		writeProtectionError(w, err)
		return "", 0, false
	}
	return bucket, limit, true
}

func (h *Handler) objectVersions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.listObjectVersions(w, r)
	case http.MethodDelete:
		h.deleteObjectVersion(w, r)
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
	}
}

// listObjectVersions pages by entry, versions and delete markers alike, so that
// a key with any number of versions can be listed. The markers name the last
// entry of the previous page.
func (h *Handler) listObjectVersions(w http.ResponseWriter, r *http.Request) {
	bucket, limit, ok := h.listParameters(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	prefix, keyMarker, versionMarker := query.Get("prefix"), query.Get("key_marker"), query.Get("version_id_marker")
	if versionMarker != "" && keyMarker == "" {
		writeProblem(w, http.StatusBadRequest, "invalid-marker", "version_id_marker requires key_marker")
		return
	}
	// Each key holds an entry, except a marker key already listed in full. One
	// entry more than the page tells whether another page follows.
	groups, err := h.svc.Store.VersionsByKey(r.Context(), bucket, prefix, keyMarker, versionMarker != "", limit+2)
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	response := objectVersionListResponse{Bucket: bucket, Prefix: prefix, Versions: []objectVersionResponse{}}
	for _, versions := range groups {
		first := 0
		if versionMarker != "" && versions[0].Key == keyMarker {
			// A marker that no longer exists, as after deleting what was listed,
			// starts the key over: entries may repeat but none is skipped.
			first = 1 + slices.IndexFunc(versions, func(version domain.ObjectRecord) bool { return version.VersionID == versionMarker })
		}
		for offset, version := range versions[first:] {
			if len(response.Versions) == limit {
				last := response.Versions[limit-1]
				response.NextKeyMarker, response.NextVersionIDMarker = last.Key, last.VersionID
				writeJSON(w, http.StatusOK, response)
				return
			}
			entry := objectVersionResponse{Key: version.Key, VersionID: version.VersionID, IsLatest: first+offset == 0, IsDeleteMarker: version.IsDeleteMarker, LastModified: version.CreatedAt}
			if !version.IsDeleteMarker {
				entry.Size, entry.ETag, entry.ProviderAccountID = version.Size, version.ClientETag(), version.ProviderAccountID
			}
			response.Versions = append(response.Versions, entry)
		}
	}
	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) deleteObjectVersion(w http.ResponseWriter, r *http.Request) {
	var request struct {
		objectReference
		Confirm          string `json:"confirm"`
		BypassGovernance bool   `json:"bypass_governance"`
	}
	if !decodeStrictJSON(w, r, &request) || !requireDeleteConfirmation(w, request.Confirm) {
		return
	}
	// Without a version this would be an ordinary delete of the current object.
	if !request.valid() || request.VersionID == "" {
		writeProblem(w, http.StatusBadRequest, "missing-version", "bucket, key and version_id are required")
		return
	}
	result, err := h.svc.DeleteObjectWithOptions(r.Context(), request.Bucket, request.Key, app.DeleteObjectOptions{VersionID: request.VersionID, BypassGovernance: request.BypassGovernance})
	if err != nil {
		if result.Removed {
			// The error is left out: it may describe provider internals.
			h.auditObject(r, domain.AuditActionObjectVersionDeleted, request.objectReference, withBypass("version "+request.VersionID+"; partially completed: the version was removed, then the operation failed", request.BypassGovernance))
		}
		writeProtectionError(w, err)
		return
	}
	h.auditObject(r, domain.AuditActionObjectVersionDeleted, request.objectReference, withBypass("version "+request.VersionID, request.BypassGovernance))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bucket": request.Bucket, "key": request.Key, "version_id": request.VersionID, "delete_marker": result.DeleteMarker})
}

func (h *Handler) auditObject(r *http.Request, action string, object objectReference, detail string) {
	h.audit(r, domain.AuditEvent{Action: action, Bucket: object.Bucket, Key: object.Key, TargetID: object.VersionID, Detail: detail})
}

func withBypass(detail string, bypass bool) string {
	if bypass {
		return detail + "; governance bypass"
	}
	return detail
}

func (h *Handler) protectedObject(w http.ResponseWriter, r *http.Request) (objectReference, domain.ObjectRecord, bool) {
	reference := queryObjectReference(r)
	if !reference.valid() {
		writeProblem(w, http.StatusBadRequest, "missing-object", "bucket and key are required")
		return reference, domain.ObjectRecord{}, false
	}
	object, err := h.svc.GetProtectedObject(r.Context(), reference.Bucket, reference.Key, reference.VersionID)
	if err != nil {
		writeProtectionError(w, err)
		return reference, domain.ObjectRecord{}, false
	}
	return reference, object, true
}

func (h *Handler) objectRetention(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		reference, object, ok := h.protectedObject(w, r)
		if !ok {
			return
		}
		retainUntil := ""
		if !object.RetainUntil.IsZero() {
			retainUntil = object.RetainUntil.UTC().Format(time.RFC3339)
		}
		writeJSON(w, http.StatusOK, map[string]any{"bucket": reference.Bucket, "key": reference.Key, "version_id": object.VersionID, "mode": object.RetentionMode, "retain_until": retainUntil})
	case http.MethodPut:
		var request struct {
			objectReference
			Mode             string `json:"mode"`
			RetainUntil      string `json:"retain_until"`
			BypassGovernance bool   `json:"bypass_governance"`
			Confirm          string `json:"confirm"`
		}
		if !decodeStrictJSON(w, r, &request) || request.BypassGovernance && !requireDeleteConfirmation(w, request.Confirm) {
			return
		}
		retainUntil, err := time.Parse(time.RFC3339, request.RetainUntil)
		if err != nil || !request.valid() {
			writeProblem(w, http.StatusBadRequest, "invalid-retention", "bucket, key, mode and an RFC3339 retain_until are required")
			return
		}
		if err := h.svc.SetObjectRetention(r.Context(), request.Bucket, request.Key, request.VersionID, request.Mode, retainUntil, request.BypassGovernance); err != nil {
			writeProtectionError(w, err)
			return
		}
		h.auditObject(r, domain.AuditActionObjectRetentionSet, request.objectReference, withBypass(request.Mode+" until "+retainUntil.UTC().Format(time.RFC3339), request.BypassGovernance))
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bucket": request.Bucket, "key": request.Key, "version_id": request.VersionID, "mode": request.Mode, "retain_until": retainUntil.UTC().Format(time.RFC3339)})
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
	}
}

func (h *Handler) objectLegalHold(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		reference, object, ok := h.protectedObject(w, r)
		if !ok {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"bucket": reference.Bucket, "key": reference.Key, "version_id": object.VersionID, "held": object.LegalHold})
	case http.MethodPut:
		var request struct {
			objectReference
			// An omitted value must not release a hold.
			Held *bool `json:"held"`
		}
		if !decodeStrictJSON(w, r, &request) {
			return
		}
		if request.Held == nil || !request.valid() {
			writeProblem(w, http.StatusBadRequest, "invalid-legal-hold", "bucket, key and held are required")
			return
		}
		if err := h.svc.SetObjectLegalHold(r.Context(), request.Bucket, request.Key, request.VersionID, *request.Held); err != nil {
			writeProtectionError(w, err)
			return
		}
		h.auditObject(r, domain.AuditActionObjectLegalHoldSet, request.objectReference, "held="+strconv.FormatBool(*request.Held))
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bucket": request.Bucket, "key": request.Key, "version_id": request.VersionID, "held": *request.Held})
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
	}
}

func (h *Handler) multipartUploads(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.listMultipartUploads(w, r)
	case http.MethodDelete:
		h.abortMultipartUpload(w, r)
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
	}
}

func (h *Handler) listMultipartUploads(w http.ResponseWriter, r *http.Request) {
	bucket, limit, ok := h.listParameters(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	cursor := store.MultipartUploadCursor{Key: query.Get("key_marker"), UploadID: query.Get("upload_id_marker")}
	uploads, err := h.svc.Store.ListMultipartUploads(r.Context(), bucket, query.Get("prefix"), cursor, limit+1)
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	response := multipartListResponse{Uploads: []multipartUploadResponse{}}
	if len(uploads) > limit {
		uploads = uploads[:limit]
		response.NextKeyMarker, response.NextUploadIDMarker = uploads[limit-1].Key, uploads[limit-1].UploadID
	}
	for _, upload := range uploads {
		response.Uploads = append(response.Uploads, multipartUploadResponse{UploadID: upload.UploadID, Bucket: upload.Bucket, Key: upload.Key, CreatedAt: upload.CreatedAt})
	}
	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) abortMultipartUpload(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Bucket   string `json:"bucket"`
		Key      string `json:"key"`
		UploadID string `json:"upload_id"`
		Confirm  string `json:"confirm"`
	}
	if !decodeStrictJSON(w, r, &request) || !requireDeleteConfirmation(w, request.Confirm) {
		return
	}
	if err := h.svc.AbortMultipartUpload(r.Context(), request.Bucket, request.Key, request.UploadID); err != nil {
		writeProtectionError(w, err)
		return
	}
	h.audit(r, domain.AuditEvent{Action: domain.AuditActionMultipartAborted, Bucket: request.Bucket, Key: request.Key, TargetID: request.UploadID})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bucket": request.Bucket, "key": request.Key, "upload_id": request.UploadID})
}

func (h *Handler) bucketLifecycle(w http.ResponseWriter, r *http.Request, name string) {
	var bucket domain.Bucket
	var err error
	switch r.Method {
	case http.MethodGet:
		bucket, err = h.svc.Store.GetBucket(r.Context(), name)
	case http.MethodPut:
		var request struct {
			// An omitted list must not remove every rule.
			Rules *[]domain.LifecycleRule `json:"rules"`
			// ExpectedRules, when given, refuses the change if the bucket no
			// longer has the rules it was derived from.
			ExpectedRules *[]domain.LifecycleRule `json:"expected_rules"`
		}
		if !decodeStrictJSON(w, r, &request) {
			return
		}
		if request.Rules == nil {
			writeProblem(w, http.StatusBadRequest, "invalid-lifecycle", "rules is required; send an empty list to remove every rule")
			return
		}
		if request.ExpectedRules != nil {
			bucket, err = h.svc.ReplaceBucketLifecycleRules(r.Context(), name, *request.ExpectedRules, *request.Rules)
		} else {
			bucket, err = h.svc.SetBucketLifecycleRules(r.Context(), name, *request.Rules)
		}
		if err == nil {
			encoded, _ := json.Marshal(*request.Rules)
			h.audit(r, domain.AuditEvent{Action: domain.AuditActionBucketLifecycleSet, Bucket: name, Detail: string(encoded)})
		}
	default:
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	if err != nil {
		writeProtectionError(w, err)
		return
	}
	rules := bucket.LifecycleRules
	if rules == nil {
		rules = []domain.LifecycleRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"bucket": name, "rules": rules})
}

func (h *Handler) auditEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeProblem(w, http.StatusMethodNotAllowed, "method-not-allowed", "method is not allowed")
		return
	}
	limit, ok := queryLimit(w, r, 50, 200)
	if !ok {
		return
	}
	events, err := h.svc.Store.ListAuditEvents(r.Context(), limit)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "store-error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, events)
}

// listTrash lists recoverable objects: the newest ones of all buckets, or the
// oldest ones of a bucket, so that deleting what is listed reaches all of them.
func (h *Handler) listTrash(w http.ResponseWriter, r *http.Request) {
	limit, ok := queryLimit(w, r, 200, maxAdminListLimit)
	if !ok {
		return
	}
	bucket, prefix := r.URL.Query().Get("bucket"), r.URL.Query().Get("prefix")
	if bucket == "" && prefix != "" {
		writeProblem(w, http.StatusBadRequest, "missing-bucket", "prefix needs a bucket")
		return
	}
	var records []domain.TrashRecord
	var err error
	if bucket == "" {
		records, err = h.svc.Store.ListTrashObjects(r.Context(), limit)
	} else {
		records, err = h.svc.Store.ListBucketTrashObjects(r.Context(), bucket, prefix, limit)
	}
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "trash-list-failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, records)
}
