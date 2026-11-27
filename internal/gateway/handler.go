package gateway

import (
	"encoding/xml"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/router"
	"github.com/gnurub/bucketmux/internal/store"
)

type Handler struct {
	svc  *app.Service
	auth *Authenticator
}

func NewHandler(svc *app.Service) *Handler {
	return &Handler{svc: svc, auth: NewAuthenticatorWithResolver(svc.Config.S3, svc)}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w = beginS3Response(w, r)
	setS3CORSHeaders(w, r)
	sandboxResponse(w.Header())
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	bucket, key, ok := splitS3Path(r.URL.Path)
	if ok && key == "" && r.Method == http.MethodPost && strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/form-data") && onlyProtocolParams(r) {
		if name := unsupportedMutationHeader(r, false); name != "" {
			writeS3Error(w, http.StatusNotImplemented, "NotImplemented", "unsupported header "+name)
			return
		}
		h.postObject(w, r, bucket)
		return
	}
	level := objectLevel
	switch {
	case r.URL.Path == "/":
		level = serviceLevel
	case !ok:
		if _, authenticated := h.auth.Authenticate(r); !authenticated {
			h.denyRequest(w, r)
			return
		}
		writeS3Error(w, http.StatusBadRequest, "InvalidURI", "expected path-style S3 URI /{bucket}/{key}")
		return
	case key == "":
		level = bucketLevel
	}
	route, supported := matchRoute(r, level)
	if !supported {
		if _, authenticated := h.auth.Authenticate(r); !authenticated {
			h.denyRequest(w, r)
			return
		}
		switch {
		case level == serviceLevel && r.Method != http.MethodGet:
			writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "root only supports ListBuckets")
		case !slices.Contains([]string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost, http.MethodDelete}, r.Method):
			writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method is not supported")
		default:
			writeS3Error(w, http.StatusNotImplemented, "NotImplemented", "this S3 operation is not supported")
		}
		return
	}
	principal, allowed := h.auth.AuthorizeAction(r, route.permission, bucket, key)
	if !allowed {
		h.denyRequest(w, r)
		return
	}
	if name := unsupportedMutationHeader(r, route.conditionalWrite); name != "" {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", "unsupported header "+name)
		return
	}
	if mode, refused := hoistPresignedParameters(r); refused {
		writeRequestMode(w, mode)
		return
	}
	if mode, refused := unsupportedHeaderMode(r.Header); refused {
		writeRequestMode(w, mode)
		return
	}
	// After hoisting, so that a tag set from a presigned query is checked too.
	if mode, refused := invalidTagging(r.Header.Values("X-Amz-Tagging")); refused {
		writeRequestMode(w, mode)
		return
	}
	// An empty versionId must never be mistaken for the current object.
	if r.URL.Query().Has("versionId") && r.URL.Query().Get("versionId") == "" {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "versionId must not be empty")
		return
	}
	// A copy shares the route of an upload but stores nothing from its body.
	objectData := route.objectData && !hasHeader(r, "X-Amz-Copy-Source")
	payload, err := preparePayload(r, principal, payloadOptions{objectData: objectData, assembledChecksum: route.assembledChecksum})
	if err == nil && !objectData {
		err = bufferPayload(r)
	}
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	route.handle(h, w, r, routeContext{bucket: bucket, key: key, principal: principal, payload: payload})
}

func onlyProtocolParams(r *http.Request) bool {
	for name := range r.URL.Query() {
		if !isProtocolParam(name) {
			return false
		}
	}
	return true
}

func (h *Handler) listBuckets(w http.ResponseWriter, r *http.Request, principal Principal) {
	buckets, err := h.svc.Store.ListBuckets(r.Context())
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	resp := listAllMyBucketsResult{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	for _, bucket := range buckets {
		if !principal.seesBucket(bucket.Name) {
			continue
		}
		resp.Buckets.Bucket = append(resp.Buckets.Bucket, bucketEntry{Name: bucket.Name, CreationDate: bucket.CreatedAt.Format(time.RFC3339)})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(resp)
}

func (h *Handler) getBucketLocation(w http.ResponseWriter, r *http.Request, bucket string) {
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket not found")
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(locationConstraint{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Value: h.svc.Config.S3.Region})
}

func (h *Handler) putObject(w http.ResponseWriter, r *http.Request, bucket, key string, principal Principal, payload *payloadReader) {
	if key == "" {
		writeS3Error(w, http.StatusBadRequest, "InvalidObjectName", "object key is required")
		return
	}
	if hasHeader(r, "X-Amz-Copy-Source-Range") {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source-range is only valid for UploadPartCopy")
		return
	}
	condition, err := parseWriteCondition(r)
	if err != nil {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", err.Error())
		return
	}
	lock, ok := objectLockFromHeaders(w, r, principal, bucket, key)
	if !ok {
		return
	}
	if r.ContentLength > h.svc.Config.Server.MaxUploadBytes {
		writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "object exceeds the configured upload limit")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.svc.Config.Server.MaxUploadBytes)
	input := domain.PutObjectInput{Bucket: bucket, Key: key, Size: r.ContentLength, ContentType: r.Header.Get("Content-Type"), Headers: requestStoredHeaders(r.Header), Metadata: objectMetadataFromHeaders(r.Header), Tags: parseTaggingHeader(r.Header.Get("X-Amz-Tagging")), RetentionMode: lock.mode, RetainUntil: lock.retainUntil, LegalHold: lock.legalHold, Condition: condition}
	obj, err := h.svc.PutObject(r.Context(), input, r.Body)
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
	w.Header().Set("ETag", obj.ClientETag())
	w.Header().Set("X-S3LS-Provider-Account", obj.ProviderAccountID)
	if obj.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", obj.VersionID)
	}
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) getObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	content, err := h.svc.OpenObject(r.Context(), bucket, key, r.URL.Query().Get("versionId"), requestedRange(r))
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	defer func() { _ = content.Body.Close() }()
	h.serveObject(w, r, content.Body, content.Object, content.Partial)
}

func (h *Handler) headObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	var obj domain.ObjectRecord
	var err error
	if versionID := r.URL.Query().Get("versionId"); versionID != "" {
		obj, err = h.svc.HeadObjectVersion(r.Context(), bucket, key, versionID)
	} else {
		obj, err = h.svc.HeadObject(r.Context(), bucket, key)
	}
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	h.serveObject(w, r, nil, obj, false)
}

func (h *Handler) deleteObject(w http.ResponseWriter, r *http.Request, bucket, key string, principal Principal) {
	bypass, allowed := bypassGovernance(r, principal, bucket, key)
	if !allowed {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot bypass governance retention")
		return
	}
	result, err := h.svc.DeleteObjectWithOptions(r.Context(), bucket, key, app.DeleteObjectOptions{VersionID: r.URL.Query().Get("versionId"), BypassGovernance: bypass})
	if keyAbsent(err) {
		// Deleting what does not exist succeeds in S3.
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	if result.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", result.VersionID)
	}
	if result.DeleteMarker {
		w.Header().Set("X-Amz-Delete-Marker", "true")
	}
	w.WriteHeader(http.StatusNoContent)
}

// keyAbsent reports that the key or version does not exist in an existing bucket.
func keyAbsent(err error) bool {
	return errors.Is(err, store.ErrNotFound) && !errors.Is(err, app.ErrNoSuchBucket)
}

// objectErrors maps service errors to S3 error responses.
var objectErrors = []struct {
	err    error
	status int
	code   string
}{
	{app.ErrUploadTooLarge, http.StatusRequestEntityTooLarge, "EntityTooLarge"},
	{app.ErrNoSuchUpload, http.StatusNotFound, "NoSuchUpload"},
	{app.ErrNoSuchBucket, http.StatusNotFound, "NoSuchBucket"},
	{store.ErrNoSuchBucket, http.StatusNotFound, "NoSuchBucket"},
	{store.ErrBucketNotEmpty, http.StatusConflict, "BucketNotEmpty"},
	{app.ErrObjectLocked, http.StatusForbidden, "AccessDenied"},
	{app.ErrInvalidBucketState, http.StatusConflict, "InvalidBucketState"},
	{app.ErrPreconditionFailed, http.StatusPreconditionFailed, "PreconditionFailed"},
	{app.ErrInvalidObjectLockRequest, http.StatusBadRequest, "InvalidRequest"},
	{app.ErrNoParts, http.StatusBadRequest, "MalformedXML"},
	{app.ErrInvalidPart, http.StatusBadRequest, "InvalidPart"},
	{app.ErrInvalidPartOrder, http.StatusBadRequest, "InvalidPartOrder"},
	{app.ErrEntityTooSmall, http.StatusBadRequest, "EntityTooSmall"},
	{app.ErrBadDigest, http.StatusBadRequest, "BadDigest"},
	{app.ErrObjectSizeMismatch, http.StatusBadRequest, "InvalidRequest"},
	{app.ErrInvalidPartNumber, http.StatusBadRequest, "InvalidArgument"},
}

func s3ErrorFor(err error) (status int, code, message string) {
	var rejected *payloadError
	if errors.As(err, &rejected) {
		return rejected.status, rejected.code, rejected.message
	}
	for _, known := range objectErrors {
		if errors.Is(err, known.err) {
			return known.status, known.code, err.Error()
		}
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound, "NoSuchKey", "object not found"
	case errors.Is(err, router.ErrNoProviderAvailable):
		return http.StatusInsufficientStorage, "InsufficientStorage", "no configured provider has enough capacity"
	}
	return http.StatusInternalServerError, "InternalError", internalErrorMessage
}

func (h *Handler) writeObjectError(w http.ResponseWriter, err error) {
	status, code, message := s3ErrorFor(err)
	if code == "InternalError" {
		logInternalError(w, err)
	}
	writeS3Error(w, status, code, message)
}

func splitS3Path(rawPath string) (bucket, key string, ok bool) {
	trimmed := strings.TrimPrefix(rawPath, "/")
	if trimmed == "" {
		return "", "", false
	}
	parts := strings.SplitN(trimmed, "/", 2)
	bucket = parts[0]
	if bucket == "" || strings.HasPrefix(bucket, "admin") {
		return "", "", false
	}
	if len(parts) == 2 {
		key = parts[1]
	}
	return bucket, key, true
}

const corsChecksumHeaders = "X-Amz-Checksum-Crc32,X-Amz-Checksum-Crc32c,X-Amz-Checksum-Crc64nvme,X-Amz-Checksum-Sha1,X-Amz-Checksum-Sha256"

const (
	corsAllowedHeaders = "Authorization,Content-Type,Content-MD5,Content-Disposition,Content-Language,Cache-Control,Expires,Range,If-Match,If-None-Match,If-Modified-Since,If-Unmodified-Since,X-Amz-Date,X-Amz-Content-Sha256,X-Amz-Security-Token,X-Amz-User-Agent,Amz-Sdk-Invocation-Id,Amz-Sdk-Request,X-Amz-Acl,X-Amz-Storage-Class,X-Amz-Copy-Source,X-Amz-Metadata-Directive,X-Amz-Tagging,X-S3LS-Access-Key,X-S3LS-Secret-Key,Content-Encoding,X-Amz-Decoded-Content-Length,X-Amz-Trailer,X-Amz-Sdk-Checksum-Algorithm,X-Amz-Checksum-Mode," + corsChecksumHeaders
	corsExposedHeaders = "ETag,Location,Content-Length,Content-Range,Content-Type,Content-Disposition,Content-Encoding,Content-Language,Cache-Control,Expires,Last-Modified,Accept-Ranges,X-Amz-Request-Id,X-Amz-Version-Id,X-Amz-Delete-Marker,X-Amz-Tagging-Count,X-S3LS-Provider-Account,X-S3LS-Replica-Status," + corsChecksumHeaders
)

func setS3CORSHeaders(w http.ResponseWriter, r *http.Request) {
	allowed := corsAllowedHeaders
	// A preflight names headers that no list can foresee, such as user
	// metadata. Allowing them grants nothing: the request itself must still be
	// authenticated, and browsers send no ambient credentials to this origin.
	if requested := r.Header.Get("Access-Control-Request-Headers"); r.Method == http.MethodOptions && requested != "" {
		allowed += "," + requested
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET,PUT,POST,DELETE,HEAD,OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", allowed)
	w.Header().Set("Access-Control-Expose-Headers", corsExposedHeaders)
	w.Header().Set("Access-Control-Max-Age", "3000")
}

func writeS3Error(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	response := errorResponse{Code: code, Message: message, RequestID: w.Header().Get(requestIDHeader)}
	if s3, ok := w.(*s3ResponseWriter); ok {
		response.Resource = s3.resource
	}
	_ = xml.NewEncoder(w).Encode(response)
}

type listAllMyBucketsResult struct {
	XMLName xml.Name `xml:"ListAllMyBucketsResult"`
	Xmlns   string   `xml:"xmlns,attr"`
	Owner   owner    `xml:"Owner"`
	Buckets buckets  `xml:"Buckets"`
}

type owner struct {
	ID          string `xml:"ID"`
	DisplayName string `xml:"DisplayName"`
}

type buckets struct {
	Bucket []bucketEntry `xml:"Bucket"`
}

type bucketEntry struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

type locationConstraint struct {
	XMLName xml.Name `xml:"LocationConstraint"`
	Xmlns   string   `xml:"xmlns,attr"`
	Value   string   `xml:",chardata"`
}

type errorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource,omitempty"`
	RequestID string   `xml:"RequestId,omitempty"`
}

// gatewayOwner owns everything: the gateway has a single tenant.
var gatewayOwner = owner{ID: "bucketmux", DisplayName: "bucketmux"}

type listBucketResult struct {
	XMLName               xml.Name            `xml:"ListBucketResult"`
	Xmlns                 string              `xml:"xmlns,attr"`
	Name                  string              `xml:"Name"`
	Prefix                string              `xml:"Prefix"`
	Marker                *string             `xml:"Marker"`
	NextMarker            string              `xml:"NextMarker,omitempty"`
	EncodingType          string              `xml:"EncodingType,omitempty"`
	StartAfter            string              `xml:"StartAfter,omitempty"`
	ContinuationToken     string              `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string              `xml:"NextContinuationToken,omitempty"`
	Delimiter             string              `xml:"Delimiter,omitempty"`
	KeyCount              *int                `xml:"KeyCount"`
	MaxKeys               int                 `xml:"MaxKeys"`
	IsTruncated           bool                `xml:"IsTruncated"`
	Contents              []objectEntry       `xml:"Contents"`
	CommonPrefixes        []commonPrefixEntry `xml:"CommonPrefixes,omitempty"`
}

type commonPrefixEntry struct {
	Prefix string `xml:"Prefix"`
}

type objectEntry struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
	Owner        *owner `xml:"Owner"`
}
