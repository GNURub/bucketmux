package gateway

import (
	"encoding/xml"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func objectMetadataFromHeaders(header http.Header) map[string]string {
	metadata := map[string]string{}
	for name, values := range header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amz-meta-") {
			continue
		}
		metadata[strings.TrimPrefix(lower, "x-amz-meta-")] = strings.Join(values, ",")
	}
	return metadata
}

func parseTaggingHeader(raw string) map[string]string {
	values, err := url.ParseQuery(raw)
	if err != nil {
		return map[string]string{}
	}
	tags := make(map[string]string, len(values))
	for key, value := range values {
		if len(value) > 0 {
			tags[key] = value[0]
		}
	}
	return tags
}

func (h *Handler) copyObject(w http.ResponseWriter, r *http.Request, targetBucket, targetKey string, principal Principal) {
	if hasHeader(r, "X-Amz-Copy-Source-Range") {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source-range is only valid for UploadPartCopy")
		return
	}
	condition, err := parseWriteCondition(r)
	if err != nil {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", err.Error())
		return
	}
	lock, ok := objectLockFromHeaders(w, r, principal, targetBucket, targetKey)
	if !ok {
		return
	}
	body, sourceObject, ok := h.openCopySource(w, r, principal)
	if !ok {
		return
	}
	defer func() { _ = body.Close() }()
	metadata, headers := sourceObject.Metadata, sourceObject.Headers
	contentType := sourceObject.ContentType
	if strings.EqualFold(r.Header.Get("X-Amz-Metadata-Directive"), "REPLACE") {
		metadata, headers = objectMetadataFromHeaders(r.Header), requestStoredHeaders(r.Header)
		if replacement := r.Header.Get("Content-Type"); replacement != "" {
			contentType = replacement
		}
	}
	tags := sourceObject.Tags
	if strings.EqualFold(r.Header.Get("X-Amz-Tagging-Directive"), "REPLACE") {
		tags = parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))
	}
	object, err := h.svc.PutObject(r.Context(), domain.PutObjectInput{Bucket: targetBucket, Key: targetKey, Size: sourceObject.Size, ContentType: contentType, Headers: headers, Metadata: metadata, Tags: tags, RetentionMode: lock.mode, RetainUntil: lock.retainUntil, LegalHold: lock.legalHold, Condition: condition}, body)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(copyObjectResult{LastModified: s3Time(object.LastModified()), ETag: object.ClientETag()})
}

type copyObjectResult struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type deleteObjectsRequest struct {
	XMLName xml.Name           `xml:"Delete"`
	Objects []objectIdentifier `xml:"Object"`
	Quiet   bool               `xml:"Quiet"`
}

type objectIdentifier struct {
	Key string `xml:"Key"`
	// VersionID is a pointer so that an empty element is never mistaken for a
	// request to delete the current object.
	VersionID *string `xml:"VersionId"`
	// Per-key delete conditions are not supported.
	ETag             *string `xml:"ETag"`
	LastModifiedTime *string `xml:"LastModifiedTime"`
	Size             *string `xml:"Size"`
}

type deletedObject struct {
	Key                   string `xml:"Key"`
	VersionID             string `xml:"VersionId,omitempty"`
	DeleteMarker          bool   `xml:"DeleteMarker,omitempty"`
	DeleteMarkerVersionID string `xml:"DeleteMarkerVersionId,omitempty"`
}

type deleteObjectsResult struct {
	XMLName xml.Name        `xml:"DeleteResult"`
	Xmlns   string          `xml:"xmlns,attr"`
	Deleted []deletedObject `xml:"Deleted,omitempty"`
	Errors  []deleteError   `xml:"Error,omitempty"`
}

type deleteError struct {
	Key       string `xml:"Key"`
	VersionID string `xml:"VersionId,omitempty"`
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
}

func (h *Handler) deleteObjects(w http.ResponseWriter, r *http.Request, bucket string, principal Principal) {
	var request deleteObjectsRequest
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	if len(request.Objects) == 0 || len(request.Objects) > 1000 {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "DeleteObjects accepts between 1 and 1000 keys")
		return
	}
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	result := deleteObjectsResult{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	for _, identifier := range request.Objects {
		deleted, failure := h.deleteListedObject(r, bucket, identifier, principal)
		if failure != nil {
			result.Errors = append(result.Errors, *failure)
			continue
		}
		if !request.Quiet {
			result.Deleted = append(result.Deleted, deleted)
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(result)
}

// deleteListedObject applies the same authorization and lock rules as a single
// DeleteObject request, including for a specific version.
func (h *Handler) deleteListedObject(r *http.Request, bucket string, identifier objectIdentifier, principal Principal) (deletedObject, *deleteError) {
	deleted := deletedObject{Key: identifier.Key}
	if identifier.VersionID != nil {
		deleted.VersionID = *identifier.VersionID
	}
	fail := func(code, message string) (deletedObject, *deleteError) {
		return deletedObject{}, &deleteError{Key: identifier.Key, VersionID: deleted.VersionID, Code: code, Message: message}
	}
	if identifier.Key == "" {
		return fail("InvalidArgument", "object key is required")
	}
	if identifier.VersionID != nil && *identifier.VersionID == "" {
		return fail("InvalidArgument", "VersionId must not be empty")
	}
	if identifier.ETag != nil || identifier.LastModifiedTime != nil || identifier.Size != nil {
		return fail("NotImplemented", "conditional deletes are not supported")
	}
	if !principal.Allows("s3:DeleteObject", bucket, identifier.Key) {
		return fail("AccessDenied", "credential cannot delete this object")
	}
	bypass, allowed := bypassGovernance(r, principal, bucket, identifier.Key)
	if !allowed {
		return fail("AccessDenied", "credential cannot bypass governance retention")
	}
	outcome, err := h.svc.DeleteObjectWithOptions(r.Context(), bucket, identifier.Key, app.DeleteObjectOptions{VersionID: deleted.VersionID, BypassGovernance: bypass})
	if keyAbsent(err) {
		return deleted, nil
	}
	if err != nil {
		_, code, message := s3ErrorFor(err)
		if code == "InternalError" {
			log.Printf("delete %s/%s failed: %v", bucket, identifier.Key, err)
		}
		return fail(code, message)
	}
	if outcome.DeleteMarker {
		deleted.DeleteMarker = true
		deleted.DeleteMarkerVersionID = outcome.VersionID
	}
	return deleted, nil
}

type tagging struct {
	XMLName xml.Name `xml:"Tagging"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	TagSet  []tag    `xml:"TagSet>Tag"`
}

type tag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

func (h *Handler) getObjectTagging(w http.ResponseWriter, r *http.Request, bucket, key string) {
	object, err := h.svc.GetProtectedObject(r.Context(), bucket, key, r.URL.Query().Get("versionId"))
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	response := tagging{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	for key, value := range object.Tags {
		response.TagSet = append(response.TagSet, tag{Key: key, Value: value})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

func (h *Handler) putObjectTagging(w http.ResponseWriter, r *http.Request, bucket, key string) {
	var request tagging
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	// The set is counted before it becomes a map, which would hide duplicates.
	if len(request.TagSet) > 10 {
		writeS3Error(w, http.StatusBadRequest, "BadRequest", app.ErrTooManyTags.Error())
		return
	}
	tags := map[string]string{}
	for _, tag := range request.TagSet {
		if err := app.ValidateObjectTags(map[string]string{tag.Key: tag.Value}); err != nil {
			writeS3Error(w, http.StatusBadRequest, "InvalidTag", err.Error())
			return
		}
		if _, duplicate := tags[tag.Key]; duplicate {
			writeS3Error(w, http.StatusBadRequest, "InvalidTag", fmt.Sprintf("duplicate tag %q", tag.Key))
			return
		}
		tags[tag.Key] = tag.Value
	}
	if err := h.svc.UpdateObjectTags(r.Context(), bucket, key, r.URL.Query().Get("versionId"), tags); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) deleteObjectTagging(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if err := h.svc.UpdateObjectTags(r.Context(), bucket, key, r.URL.Query().Get("versionId"), map[string]string{}); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type postObjectResult struct {
	XMLName  xml.Name `xml:"PostResponse"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

// postHeaders returns the standard headers among the form fields, whose names
// are lower case.
func postHeaders(fields map[string]string) map[string]string {
	return storedHeaders(func(name string) []string {
		if value, ok := fields[strings.ToLower(name)]; ok {
			return []string{value}
		}
		return nil
	})
}

// postFormFields indexes POST object form fields by their case-insensitive
// name. Repeated names are rejected because it would be ambiguous which value
// the policy validated.
func postFormFields(form map[string][]string) (map[string]string, error) {
	fields := make(map[string]string, len(form))
	for name, values := range form {
		lower := strings.ToLower(name)
		if _, repeated := fields[lower]; repeated || len(values) != 1 {
			return nil, fmt.Errorf("form field %q must be provided exactly once", lower)
		}
		fields[lower] = values[0]
	}
	return fields, nil
}

func (h *Handler) postObject(w http.ResponseWriter, r *http.Request, bucket string) {
	fields, file, sizes, ok := h.authorizePostForm(w, r, bucket)
	if !ok {
		return
	}
	metadata := map[string]string{}
	for name, value := range fields {
		if strings.HasPrefix(name, "x-amz-meta-") {
			metadata[strings.TrimPrefix(name, "x-amz-meta-")] = value
		}
	}
	// The file part's own Content-Type is not covered by the POST policy, so it
	// is never trusted (AWS ignores it too). The form field is only present
	// here when a policy condition covers it.
	key := fields["key"]
	contentType := fields["content-type"]
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	payload := &payloadReader{source: &postFileReader{source: file, sizes: sizes}}
	if err := addFieldChecksums(&payload.checks, fields); err != nil {
		h.writeObjectError(w, err)
		return
	}
	if mode, refused := invalidTagging([]string{fields["x-amz-tagging"]}); refused {
		writeRequestMode(w, mode)
		return
	}
	object, err := h.svc.PutObject(r.Context(), domain.PutObjectInput{Bucket: bucket, Key: key, ContentType: contentType, Headers: postHeaders(fields), Metadata: metadata, Tags: parseTaggingHeader(fields["x-amz-tagging"])}, payload)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "object exceeds the configured upload limit")
			return
		}
		h.writeObjectError(w, err)
		return
	}
	payload.echoChecksum(w.Header())
	status := http.StatusNoContent
	if parsed, err := strconv.Atoi(fields["success_action_status"]); err == nil && (parsed == http.StatusOK || parsed == http.StatusCreated || parsed == http.StatusNoContent) {
		status = parsed
	}
	if status == http.StatusCreated {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		_ = xml.NewEncoder(w).Encode(postObjectResult{Location: "/" + bucket + "/" + key, Bucket: bucket, Key: key, ETag: object.ClientETag()})
		return
	}
	w.Header().Set("ETag", object.ClientETag())
	w.WriteHeader(status)
}
