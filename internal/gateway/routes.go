package gateway

import (
	"net/http"
	"slices"
	"strings"
)

type routeLevel int

const (
	serviceLevel routeLevel = iota
	bucketLevel
	objectLevel
)

type routeContext struct {
	bucket, key string
	principal   Principal
	// payload is the verifying body of operations that store object data.
	payload *payloadReader
}

type s3Route struct {
	level  routeLevel
	method string
	// selector is the query parameter that picks a subresource. The route with
	// an empty selector serves requests that name none.
	selector string
	// params are the other query parameters the operation accepts.
	params     []string
	permission string
	// conditionalWrite marks writes that honour If-Match and If-None-Match.
	conditionalWrite bool
	// objectData marks writes whose body is stored. Their handlers must read it
	// to the end before committing; every other body is verified up front.
	objectData bool
	// assembledChecksum marks operations whose checksum headers describe the
	// resulting object.
	assembledChecksum bool
	handle            func(*Handler, http.ResponseWriter, *http.Request, routeContext)
}

// listingHandler authorizes the requested prefix: bucket-level authorization
// alone does not apply a credential's prefix patterns.
func listingHandler(handle func(*Handler, http.ResponseWriter, *http.Request, string)) func(*Handler, http.ResponseWriter, *http.Request, routeContext) {
	return func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
		if !c.principal.coversPrefix(r.URL.Query().Get("prefix")) {
			writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot list this prefix")
			return
		}
		handle(h, w, r, c.bucket)
	}
}

var (
	responseOverrideParams = []string{"response-cache-control", "response-content-disposition", "response-content-encoding", "response-content-language", "response-content-type", "response-expires"}
	listObjectsParams      = []string{"list-type", "prefix", "delimiter", "max-keys", "start-after", "continuation-token", "fetch-owner", "encoding-type", "marker"}
	listVersionsParams     = []string{"prefix", "delimiter", "max-keys", "key-marker", "version-id-marker", "encoding-type"}
	versionParam           = []string{"versionId"}
)

func objectHandler(handle func(*Handler, http.ResponseWriter, *http.Request, string, string)) func(*Handler, http.ResponseWriter, *http.Request, routeContext) {
	return func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
		handle(h, w, r, c.bucket, c.key)
	}
}

func bucketHandler(handle func(*Handler, http.ResponseWriter, *http.Request, string)) func(*Handler, http.ResponseWriter, *http.Request, routeContext) {
	return func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
		handle(h, w, r, c.bucket)
	}
}

// s3Routes lists every supported operation. A request that matches no entry is
// answered with NotImplemented: it must never fall through to a different
// operation, which could overwrite or delete data.
var s3Routes []s3Route

func init() {
	s3Routes = []s3Route{
		{level: serviceLevel, method: http.MethodGet, params: []string{"max-buckets", "continuation-token", "bucket-region", "prefix"}, permission: "s3:ListAllMyBuckets",
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				h.listBuckets(w, r, c.principal)
			}},

		{level: bucketLevel, method: http.MethodHead, permission: "s3:ListBucket", handle: bucketHandler((*Handler).headBucket)},
		{level: bucketLevel, method: http.MethodGet, params: listObjectsParams, permission: "s3:ListBucket", handle: listingHandler((*Handler).listObjects)},
		{level: bucketLevel, method: http.MethodGet, selector: "versions", params: listVersionsParams, permission: "s3:ListBucket", handle: listingHandler((*Handler).listObjectVersions)},
		{level: bucketLevel, method: http.MethodGet, selector: "uploads", params: []string{"prefix", "delimiter", "max-uploads", "key-marker", "upload-id-marker", "encoding-type"}, permission: permissionListUploads, handle: listingHandler((*Handler).listMultipartUploads)},
		{level: bucketLevel, method: http.MethodGet, selector: "location", permission: "s3:ListBucket", handle: bucketHandler((*Handler).getBucketLocation)},
		{level: bucketLevel, method: http.MethodGet, selector: "versioning", permission: "s3:ListBucket", handle: bucketHandler((*Handler).getBucketVersioning)},
		{level: bucketLevel, method: http.MethodGet, selector: "object-lock", permission: "s3:ListBucket", handle: bucketHandler((*Handler).getBucketObjectLock)},
		{level: bucketLevel, method: http.MethodGet, selector: "notification", permission: "s3:ListBucket", handle: bucketHandler((*Handler).getBucketNotification)},
		{level: bucketLevel, method: http.MethodPut, permission: "s3:CreateBucket",
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				h.createBucket(w, r, c.bucket, c.principal)
			}},
		{level: bucketLevel, method: http.MethodPut, selector: "versioning", permission: permissionPutVersioning, handle: bucketHandler((*Handler).putBucketVersioning)},
		{level: bucketLevel, method: http.MethodPut, selector: "object-lock", permission: permissionPutObjectLock, handle: bucketHandler((*Handler).putBucketObjectLock)},
		{level: bucketLevel, method: http.MethodPut, selector: "notification", permission: permissionPutNotification, handle: bucketHandler((*Handler).putBucketNotification)},
		// Only a request without any subresource deletes the bucket itself.
		{level: bucketLevel, method: http.MethodDelete, permission: permissionDeleteBucket, handle: (*Handler).deleteBucket},
		{level: bucketLevel, method: http.MethodPost, selector: "delete", permission: "s3:DeleteObject",
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				h.deleteObjects(w, r, c.bucket, c.principal)
			}},

		{level: objectLevel, method: http.MethodHead, params: append([]string{"versionId"}, responseOverrideParams...), permission: "s3:GetObject", handle: objectHandler((*Handler).headObject)},
		{level: objectLevel, method: http.MethodGet, params: append([]string{"versionId"}, responseOverrideParams...), permission: "s3:GetObject", handle: objectHandler((*Handler).getObject)},
		{level: objectLevel, method: http.MethodGet, selector: "uploadId", params: []string{"max-parts", "part-number-marker", "encoding-type"}, permission: "s3:GetObject", handle: objectHandler((*Handler).listParts)},
		{level: objectLevel, method: http.MethodGet, selector: "tagging", params: versionParam, permission: "s3:GetObject", handle: objectHandler((*Handler).getObjectTagging)},
		{level: objectLevel, method: http.MethodGet, selector: "retention", params: versionParam, permission: "s3:GetObject", handle: objectHandler((*Handler).getObjectRetention)},
		{level: objectLevel, method: http.MethodGet, selector: "legal-hold", params: versionParam, permission: "s3:GetObject", handle: objectHandler((*Handler).getObjectLegalHold)},
		{level: objectLevel, method: http.MethodPut, permission: "s3:PutObject", conditionalWrite: true, objectData: true,
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				// Presence, not value, selects CopyObject: an empty copy source
				// must not turn into an upload of the empty request body.
				if hasHeader(r, "X-Amz-Copy-Source") {
					h.copyObject(w, r, c.bucket, c.key, c.principal)
					return
				}
				h.putObject(w, r, c.bucket, c.key, c.principal, c.payload)
			}},
		{level: objectLevel, method: http.MethodPut, selector: "uploadId", params: []string{"partNumber"}, permission: "s3:PutObject", objectData: true,
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				if hasHeader(r, "X-Amz-Copy-Source") {
					h.uploadPartCopy(w, r, c.bucket, c.key, c.principal)
					return
				}
				h.uploadPart(w, r, c.bucket, c.key, c.payload)
			}},
		{level: objectLevel, method: http.MethodPut, selector: "tagging", params: versionParam, permission: "s3:PutObject", handle: objectHandler((*Handler).putObjectTagging)},
		{level: objectLevel, method: http.MethodPut, selector: "retention", params: versionParam, permission: permissionPutRetention,
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				h.putObjectRetention(w, r, c.bucket, c.key, c.principal)
			}},
		{level: objectLevel, method: http.MethodPut, selector: "legal-hold", params: versionParam, permission: permissionPutLegalHold, handle: objectHandler((*Handler).putObjectLegalHold)},
		{level: objectLevel, method: http.MethodPost, selector: "uploads", permission: "s3:PutObject", handle: objectHandler((*Handler).createMultipartUpload)},
		{level: objectLevel, method: http.MethodPost, selector: "uploadId", permission: "s3:PutObject", conditionalWrite: true, assembledChecksum: true, handle: objectHandler((*Handler).completeMultipartUpload)},
		{level: objectLevel, method: http.MethodDelete, params: versionParam, permission: "s3:DeleteObject",
			handle: func(h *Handler, w http.ResponseWriter, r *http.Request, c routeContext) {
				h.deleteObject(w, r, c.bucket, c.key, c.principal)
			}},
		// A present but empty uploadId still selects the abort, so it cannot
		// fall through to deleting the object.
		{level: objectLevel, method: http.MethodDelete, selector: "uploadId", permission: "s3:DeleteObject", handle: objectHandler((*Handler).abortMultipartUpload)},
		{level: objectLevel, method: http.MethodDelete, selector: "tagging", params: versionParam, permission: "s3:DeleteObject", handle: objectHandler((*Handler).deleteObjectTagging)},
	}
}

// matchRoute returns the operation requested, if it is supported with exactly
// these query parameters.
func matchRoute(r *http.Request, level routeLevel) (s3Route, bool) {
	query := r.URL.Query()
	var matched s3Route
	found := false
	for _, route := range s3Routes {
		if route.level != level || route.method != r.Method {
			continue
		}
		if route.selector == "" {
			if !found {
				matched, found = route, true
			}
			continue
		}
		if query.Has(route.selector) {
			matched, found = route, true
			break
		}
	}
	if !found {
		return s3Route{}, false
	}
	for name := range query {
		if name != matched.selector && !slices.Contains(matched.params, name) && !isProtocolParam(name) {
			return s3Route{}, false
		}
	}
	if query.Has("list-type") && query.Get("list-type") != "2" {
		return s3Route{}, false
	}
	return matched, true
}

// isProtocolParam reports parameters that accompany any operation: SigV4
// presigning, SDK markers and hoisted x-amz headers. Hoisted headers that
// change what an operation does are excluded because the gateway reads them
// only from headers, so accepting them would silently drop their effect.
func isProtocolParam(name string) bool {
	if name == "x-id" {
		return true
	}
	lower := strings.ToLower(name)
	if !strings.HasPrefix(lower, "x-amz-") {
		return false
	}
	for _, prefix := range []string{"x-amz-copy-source", "x-amz-object-lock", "x-amz-bypass-governance-retention", "x-amz-metadata-directive", "x-amz-write-offset-bytes", "x-amz-if-match"} {
		if strings.HasPrefix(lower, prefix) {
			return false
		}
	}
	return true
}

// unsupportedMutationHeader returns a header of a mutating request that asks
// for a condition or mode the operation cannot honour.
func unsupportedMutationHeader(r *http.Request, conditionalWrite bool) string {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return ""
	}
	for name := range r.Header {
		switch name = http.CanonicalHeaderKey(name); {
		case name == "If-Match" || name == "If-None-Match":
			if !conditionalWrite {
				return name
			}
		case name == "If-Modified-Since", name == "If-Unmodified-Since", name == "X-Amz-Write-Offset-Bytes", strings.HasPrefix(name, "X-Amz-If-Match"):
			return name
		}
	}
	return ""
}

func hasHeader(r *http.Request, name string) bool {
	return len(r.Header.Values(name)) > 0
}
