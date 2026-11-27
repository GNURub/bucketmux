package gateway

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// standardHeaders are the representation headers S3 stores with an object and
// returns on reads, besides Content-Type.
var standardHeaders = []string{"Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Expires"}

// s3TimeFormat is the timestamp form of S3 XML documents. S3 dates carry second
// precision, like the Last-Modified header.
const s3TimeFormat = "2006-01-02T15:04:05.000Z"

func s3Time(at time.Time) string { return at.UTC().Truncate(time.Second).Format(s3TimeFormat) }

// objectContentPolicy keeps a browser from running anything an uploader put in
// an object: its bytes and content type are theirs, and it may share the origin
// of the admin UI. A sandboxed document runs no script and has an opaque origin.
// Images, media and downloads keep working.
const objectContentPolicy = "sandbox allow-downloads"

// sandboxResponse applies to every S3 response. No request parameter or stored
// header can replace these two.
func sandboxResponse(header http.Header) {
	header.Set("Content-Security-Policy", objectContentPolicy)
	header.Set("X-Content-Type-Options", "nosniff")
}

// storedHeaders collects the standard headers of a write from get, which looks
// a canonical header name up.
func storedHeaders(get func(string) []string) map[string]string {
	headers := map[string]string{}
	for _, name := range standardHeaders {
		value := strings.Join(get(name), ",")
		if name == "Content-Encoding" {
			value = withoutAWSChunked(value)
		}
		if value != "" {
			headers[name] = value
		}
	}
	return headers
}

func requestStoredHeaders(header http.Header) map[string]string {
	return storedHeaders(header.Values)
}

// withoutAWSChunked drops the transfer framing from a content encoding: it
// describes the request body, not the stored object.
func withoutAWSChunked(list string) string {
	var kept []string
	for _, encoding := range strings.Split(list, ",") {
		if encoding = strings.TrimSpace(encoding); encoding != "" && !strings.EqualFold(encoding, "aws-chunked") {
			kept = append(kept, encoding)
		}
	}
	return strings.Join(kept, ",")
}

// setValidatorHeaders writes what identifies the representation, which a 304
// response repeats.
func setValidatorHeaders(header http.Header, obj domain.ObjectRecord) {
	if etag := obj.ClientETag(); etag != "" {
		header.Set("ETag", etag)
	}
	if modified := obj.LastModified(); !modified.IsZero() {
		header.Set("Last-Modified", modified.UTC().Format(http.TimeFormat))
	}
	if obj.VersionID != "" {
		header.Set("X-Amz-Version-Id", obj.VersionID)
	}
	for _, name := range []string{"Cache-Control", "Expires"} {
		if value := obj.Headers[name]; value != "" {
			header.Set(name, value)
		}
	}
}

func setObjectHeaders(w http.ResponseWriter, obj domain.ObjectRecord) {
	header := w.Header()
	setValidatorHeaders(header, obj)
	contentType := obj.ContentType
	if contentType == "" {
		contentType = "binary/octet-stream"
	}
	header.Set("Content-Type", contentType)
	for _, name := range standardHeaders {
		if value := obj.Headers[name]; value != "" {
			header.Set(name, value)
		}
	}
	if obj.Size >= 0 {
		header.Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	}
	header.Set("Accept-Ranges", "bytes")
	header.Set("X-S3LS-Provider-Account", obj.ProviderAccountID)
	header.Set("X-S3LS-Replica-Status", obj.ReplicaStatus)
	if len(obj.Tags) > 0 {
		header.Set("X-Amz-Tagging-Count", strconv.Itoa(len(obj.Tags)))
	}
	var exposed []string
	for name, value := range obj.Metadata {
		// S3 returns user metadata names in lower case, which Header.Set would
		// undo. Some clients compare them case-sensitively.
		name = "x-amz-meta-" + strings.ToLower(name)
		header[name] = []string{value}
		exposed = append(exposed, name)
	}
	if len(exposed) > 0 && header.Get("Access-Control-Expose-Headers") != "" {
		slices.Sort(exposed)
		header.Set("Access-Control-Expose-Headers", header.Get("Access-Control-Expose-Headers")+","+strings.Join(exposed, ","))
	}
	writeObjectLockHeaders(w, obj)
}

// applyResponseOverrides applies the response-* query parameters of a read. Only
// authenticated requests reach it.
func applyResponseOverrides(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	for _, parameter := range responseOverrideParams {
		if value := query.Get(parameter); value != "" {
			w.Header().Set(strings.TrimPrefix(parameter, "response-"), value)
		}
	}
}
