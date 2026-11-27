package gateway

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

// evaluateReadConditions applies the preconditions of GetObject and HeadObject
// with the S3 precedence: If-Match makes If-Unmodified-Since irrelevant, and
// If-None-Match does the same to If-Modified-Since.
func evaluateReadConditions(header http.Header, object domain.ObjectRecord) (int, bool) {
	etag := object.ClientETag()
	// HTTP dates carry second precision.
	modified := object.LastModified().Truncate(time.Second)
	since := func(name string) (time.Time, bool) {
		parsed, err := http.ParseTime(header.Get(name))
		return parsed, err == nil && !modified.IsZero()
	}
	if match := strings.Join(header.Values("If-Match"), ","); match != "" {
		if !matchesETag(match, etag, false) {
			return http.StatusPreconditionFailed, true
		}
	} else if limit, ok := since("If-Unmodified-Since"); ok && modified.After(limit) {
		return http.StatusPreconditionFailed, true
	}
	if noneMatch := strings.Join(header.Values("If-None-Match"), ","); noneMatch != "" {
		if matchesETag(noneMatch, etag, true) {
			return http.StatusNotModified, true
		}
	} else if limit, ok := since("If-Modified-Since"); ok && !modified.After(limit) {
		return http.StatusNotModified, true
	}
	return 0, false
}

// matchesETag reports whether a condition list names etag. Clients may omit the
// quotes. Weak validators match only in a weak comparison.
func matchesETag(list, etag string, weak bool) bool {
	for _, candidate := range strings.Split(list, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" {
			return true
		}
		if trimmed, isWeak := strings.CutPrefix(candidate, "W/"); isWeak {
			if !weak {
				continue
			}
			candidate = trimmed
		}
		if etag != "" && strings.Trim(candidate, `"`) == strings.Trim(etag, `"`) {
			return true
		}
	}
	return false
}

type rangeState int

const (
	// rangeIgnored is a header that S3 disregards: the whole object is served.
	rangeIgnored rangeState = iota
	rangeSatisfiable
	rangeUnsatisfiable
)

// parseRange reads a single byte range. As HTTP requires, an invalid header is
// ignored; S3 does the same with several ranges, which it does not serve.
func parseRange(header string, size int64) (int64, int64, rangeState) {
	spec, found := strings.CutPrefix(header, "bytes=")
	if size < 0 || !found || strings.Contains(spec, ",") {
		return 0, 0, rangeIgnored
	}
	startRaw, endRaw, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok {
		return 0, 0, rangeIgnored
	}
	if startRaw == "" {
		suffix, err := strconv.ParseUint(endRaw, 10, 63)
		if err != nil {
			return 0, 0, rangeIgnored
		}
		if suffix == 0 || size == 0 {
			return 0, 0, rangeUnsatisfiable
		}
		return size - min(int64(suffix), size), size - 1, rangeSatisfiable
	}
	start, err := strconv.ParseUint(startRaw, 10, 63)
	if err != nil {
		return 0, 0, rangeIgnored
	}
	end := size - 1
	if endRaw != "" {
		last, err := strconv.ParseUint(endRaw, 10, 63)
		if err != nil || last < start {
			return 0, 0, rangeIgnored
		}
		end = min(int64(last), end)
	}
	if int64(start) >= size {
		return 0, 0, rangeUnsatisfiable
	}
	return int64(start), end, rangeSatisfiable
}

func parseSingleRange(header string, size int64) (int64, int64, bool) {
	start, end, state := parseRange(header, size)
	return start, end, state == rangeSatisfiable
}

// requestedRange selects the range a request will be answered with, so that
// only those bytes are fetched. A request that gets another answer, such as 304
// or 416, selects none.
func requestedRange(r *http.Request) app.RangeSelector {
	header := r.Header.Get("Range")
	if header == "" {
		return nil
	}
	return func(obj domain.ObjectRecord) (int64, int64, bool) {
		if _, stop := evaluateReadConditions(r.Header, obj); stop {
			return 0, 0, false
		}
		start, end, state := parseRange(header, obj.Size)
		return start, end - start + 1, state == rangeSatisfiable
	}
}

// serveObject answers GetObject, or HeadObject when body is nil. A positioned
// body already starts at the requested range.
func (h *Handler) serveObject(w http.ResponseWriter, r *http.Request, body io.Reader, obj domain.ObjectRecord, positioned bool) {
	if status, stop := evaluateReadConditions(r.Header, obj); stop {
		if status == http.StatusNotModified {
			setValidatorHeaders(w.Header(), obj)
			w.WriteHeader(status)
			return
		}
		writeS3Error(w, status, "PreconditionFailed", "at least one of the preconditions you specified did not hold")
		return
	}
	start, end, state := parseRange(r.Header.Get("Range"), obj.Size)
	if state == rangeUnsatisfiable {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", obj.Size))
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "requested range is not satisfiable")
		return
	}
	status, length := http.StatusOK, obj.Size
	if state == rangeSatisfiable {
		if body != nil && !positioned && start > 0 {
			if _, err := io.CopyN(io.Discard, body, start); err != nil {
				h.writeObjectError(w, fmt.Errorf("skip to range start: %w", err))
				return
			}
		}
		status, length = http.StatusPartialContent, end-start+1
	}
	setObjectHeaders(w, obj)
	applyResponseOverrides(w, r)
	if state == rangeSatisfiable {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, obj.Size))
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	}
	w.WriteHeader(status)
	switch {
	case body == nil:
	case state == rangeSatisfiable:
		_, _ = io.CopyN(w, body, length)
	default:
		_, _ = io.Copy(w, body)
	}
}
