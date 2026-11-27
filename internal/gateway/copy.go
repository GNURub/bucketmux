package gateway

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// openCopySource resolves x-amz-copy-source, authorizes reading it and applies
// the x-amz-copy-source-if-* conditions. It writes the error response itself.
// The caller must close the returned body.
func (h *Handler) openCopySource(w http.ResponseWriter, r *http.Request, principal Principal) (io.ReadCloser, domain.ObjectRecord, bool) {
	var none domain.ObjectRecord
	fail := func(status int, code, message string) (io.ReadCloser, domain.ObjectRecord, bool) {
		writeS3Error(w, status, code, message)
		return nil, none, false
	}
	path, rawQuery, hasQuery := strings.Cut(strings.TrimSpace(r.Header.Get("X-Amz-Copy-Source")), "?")
	versionID := ""
	if hasQuery {
		query, err := url.ParseQuery(rawQuery)
		if err != nil || len(query) != 1 || query.Get("versionId") == "" {
			return fail(http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source only accepts a versionId parameter")
		}
		versionID = query.Get("versionId")
	}
	decoded, err := url.PathUnescape(strings.TrimPrefix(path, "/"))
	if err != nil {
		return fail(http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source is invalid")
	}
	bucket, key, ok := splitS3Path("/" + decoded)
	if !ok || key == "" {
		return fail(http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source must identify an object")
	}
	if !principal.Allows("s3:GetObject", bucket, key) {
		return fail(http.StatusForbidden, "AccessDenied", "credential cannot read the copy source")
	}
	var body io.ReadCloser
	var object domain.ObjectRecord
	if versionID != "" {
		body, object, err = h.svc.GetObjectVersion(r.Context(), bucket, key, versionID)
	} else {
		body, object, err = h.svc.GetObject(r.Context(), bucket, key)
	}
	if err != nil {
		h.writeObjectError(w, err)
		return nil, none, false
	}
	if status, code, message := checkCopySourceConditions(r.Header, object); status != 0 {
		_ = body.Close()
		return fail(status, code, message)
	}
	return body, object, true
}

// checkCopySourceConditions follows the S3 precedence rules: a matching
// if-match overrides if-unmodified-since, and if-none-match overrides
// if-modified-since. A zero status means the copy may proceed.
func checkCopySourceConditions(header http.Header, object domain.ObjectRecord) (int, string, string) {
	const prefix = "X-Amz-Copy-Source-If-"
	for name := range header {
		name = http.CanonicalHeaderKey(name)
		condition, found := strings.CutPrefix(name, prefix)
		if found && condition != "Match" && condition != "None-Match" && condition != "Modified-Since" && condition != "Unmodified-Since" {
			return http.StatusNotImplemented, "NotImplemented", "unsupported copy source condition " + name
		}
	}
	dates := map[string]time.Time{}
	for _, name := range []string{"Modified-Since", "Unmodified-Since"} {
		raw := header.Get(prefix + name)
		if raw == "" {
			continue
		}
		parsed, err := http.ParseTime(raw)
		if err != nil {
			return http.StatusBadRequest, "InvalidArgument", "copy source condition dates must be HTTP dates"
		}
		dates[name] = parsed
	}
	failed := func() (int, string, string) {
		return http.StatusPreconditionFailed, "PreconditionFailed", "copy source condition did not hold"
	}
	// HTTP dates carry second precision.
	modified := object.UpdatedAt.Truncate(time.Second)
	if match := header.Get(prefix + "Match"); match != "" {
		if !matchesETag(match, object.ClientETag(), false) {
			return failed()
		}
	} else if limit, ok := dates["Unmodified-Since"]; ok && (modified.IsZero() || modified.After(limit)) {
		return failed()
	}
	if noneMatch := header.Get(prefix + "None-Match"); noneMatch != "" {
		if matchesETag(noneMatch, object.ClientETag(), true) {
			return failed()
		}
	} else if limit, ok := dates["Modified-Since"]; ok && !modified.After(limit) {
		return failed()
	}
	return 0, "", ""
}

type copyPartResult struct {
	XMLName      xml.Name `xml:"CopyPartResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

func (h *Handler) uploadPartCopy(w http.ResponseWriter, r *http.Request, bucket, key string, principal Principal) {
	uploadID := r.URL.Query().Get("uploadId")
	partNumber, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if uploadID == "" || err != nil {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "uploadId and numeric partNumber are required")
		return
	}
	if n, _ := io.ReadFull(r.Body, make([]byte, 1)); n != 0 {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "UploadPartCopy does not accept a request body")
		return
	}
	body, source, ok := h.openCopySource(w, r, principal)
	if !ok {
		return
	}
	defer func() { _ = body.Close() }()
	start, length := int64(0), source.Size
	if hasHeader(r, "X-Amz-Copy-Source-Range") {
		if start, length, ok = parseCopyRange(r.Header.Get("X-Amz-Copy-Source-Range"), source.Size); !ok {
			writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source-range must be bytes=first-last within the source object")
			return
		}
	}
	if length <= 0 {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "the copy source range is empty or its size is unknown")
		return
	}
	if length > h.svc.Config.Server.MaxMultipartPartBytes {
		writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "multipart part exceeds the configured limit")
		return
	}
	if _, err := io.CopyN(io.Discard, body, start); err != nil {
		h.writeObjectError(w, fmt.Errorf("seek copy source: %w", err))
		return
	}
	part, err := h.svc.UploadPart(r.Context(), bucket, key, uploadID, partNumber, &exactReader{source: body, remaining: length})
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(copyPartResult{LastModified: s3Time(part.UpdatedAt), ETag: part.ETag})
}

func parseCopyRange(header string, size int64) (start, length int64, ok bool) {
	spec, found := strings.CutPrefix(header, "bytes=")
	if !found {
		return 0, 0, false
	}
	firstRaw, lastRaw, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false
	}
	first, firstErr := strconv.ParseUint(firstRaw, 10, 63)
	last, lastErr := strconv.ParseUint(lastRaw, 10, 63)
	if firstErr != nil || lastErr != nil || last < first || int64(last) >= size {
		return 0, 0, false
	}
	return int64(first), int64(last-first) + 1, true
}

// exactReader yields exactly remaining bytes, so that a truncated source can
// never be stored as a shorter part.
type exactReader struct {
	source    io.Reader
	remaining int64
}

func (r *exactReader) Read(buffer []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(buffer)) > r.remaining {
		buffer = buffer[:r.remaining]
	}
	n, err := r.source.Read(buffer)
	r.remaining -= int64(n)
	if err == io.EOF && r.remaining > 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}
