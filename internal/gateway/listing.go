package gateway

import (
	"context"
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gnurub/bucketmux/internal/domain"
)

const s3Namespace = "http://s3.amazonaws.com/doc/2006-03-01/"

// parsePageSize reads a max-keys style parameter. It writes the error response
// itself.
func parsePageSize(w http.ResponseWriter, query url.Values, name string) (int, bool) {
	if !query.Has(name) {
		return maxListEntries, true
	}
	parsed, err := strconv.Atoi(query.Get(name))
	if err != nil || parsed < 0 {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", name+" must be a non-negative integer")
		return 0, false
	}
	return min(parsed, maxListEntries), true
}

// keyEncoder returns how a listing writes keys, which encoding-type selects. It
// writes the error response itself.
func keyEncoder(w http.ResponseWriter, query url.Values) (func(string) string, string, bool) {
	switch {
	case !query.Has("encoding-type"):
		return func(value string) string { return value }, "", true
	case query.Get("encoding-type") == "url":
		return s3URLEncode, "url", true
	}
	writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "encoding-type must be url")
	return nil, "", false
}

// s3URLEncode matches S3: form encoding, in which a space is "+", with slashes
// left readable.
func s3URLEncode(value string) string {
	return strings.ReplaceAll(url.QueryEscape(value), "%2F", "/")
}

func (h *Handler) listObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	query := r.URL.Query()
	limit, ok := parsePageSize(w, query, "max-keys")
	if !ok {
		return
	}
	encode, encoding, ok := keyEncoder(w, query)
	if !ok {
		return
	}
	prefix, delimiter := query.Get("prefix"), query.Get("delimiter")
	version2 := query.Get("list-type") == "2"
	marker := query.Get("marker")
	continuationToken := query.Get("continuation-token")
	if version2 {
		marker = query.Get("start-after")
		if query.Has("continuation-token") {
			decoded, err := base64.RawURLEncoding.DecodeString(continuationToken)
			if err != nil || len(decoded) == 0 || !utf8.Valid(decoded) {
				writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "continuation-token is invalid")
				return
			}
			marker = string(decoded)
		}
	}
	page, err := h.collectObjects(r.Context(), bucket, prefix, delimiter, marker, limit)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	resp := listBucketResult{
		XMLName:      xml.Name{Local: "ListBucketResult"},
		Xmlns:        s3Namespace,
		Name:         bucket,
		Prefix:       encode(prefix),
		Delimiter:    encode(delimiter),
		MaxKeys:      limit,
		IsTruncated:  page.truncated,
		EncodingType: encoding,
	}
	withOwner := !version2 || strings.EqualFold(query.Get("fetch-owner"), "true")
	for _, obj := range page.objects {
		entry := objectEntry{Key: encode(obj.Key), LastModified: s3Time(obj.LastModified()), ETag: obj.ClientETag(), Size: obj.Size, StorageClass: "STANDARD"}
		if withOwner {
			entry.Owner = &gatewayOwner
		}
		resp.Contents = append(resp.Contents, entry)
	}
	for _, common := range page.prefixes {
		resp.CommonPrefixes = append(resp.CommonPrefixes, commonPrefixEntry{Prefix: encode(common)})
	}
	if version2 {
		count := len(resp.Contents) + len(resp.CommonPrefixes)
		resp.KeyCount = &count
		resp.StartAfter = encode(query.Get("start-after"))
		resp.ContinuationToken = continuationToken
		if page.truncated {
			resp.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(page.last))
		}
	} else {
		echo := encode(query.Get("marker"))
		resp.Marker = &echo
		// S3 returns NextMarker only with a delimiter; otherwise the last key
		// is the marker of the next page.
		if page.truncated && delimiter != "" {
			resp.NextMarker = encode(page.last)
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(resp)
}

type objectPage struct {
	objects   []domain.ObjectRecord
	prefixes  []string
	truncated bool
	// last is the key or common prefix that ends the page.
	last string
}

// collectObjects returns up to limit keys and common prefixes that follow
// marker. A common prefix counts as one entry and is listed only when it sorts
// after marker, so that a page ending on one does not repeat it.
func (h *Handler) collectObjects(ctx context.Context, bucket, prefix, delimiter, marker string, limit int) (objectPage, error) {
	var page objectPage
	batch := limit + 1
	cursor, lastPrefix := marker, ""
	for {
		objects, err := h.svc.ListObjectsAfter(ctx, bucket, prefix, cursor, batch)
		if err != nil || limit == 0 {
			return page, err
		}
		for _, object := range objects {
			cursor = object.Key
			common := commonPrefix(object.Key, prefix, delimiter)
			if common != "" && (common == lastPrefix || common <= marker) {
				lastPrefix = common
				continue
			}
			if len(page.objects)+len(page.prefixes) == limit {
				page.truncated = true
				return page, nil
			}
			if common != "" {
				page.prefixes = append(page.prefixes, common)
				lastPrefix, page.last = common, common
				continue
			}
			page.objects = append(page.objects, object)
			page.last = object.Key
		}
		if len(objects) < batch {
			return page, nil
		}
		// Jump over the rest of a large common prefix instead of reading it.
		// Keys that sort after the jump are still recognised above.
		if lastPrefix != "" && strings.HasPrefix(cursor, lastPrefix) {
			cursor = max(cursor, lastPrefix+string(utf8.MaxRune))
		}
	}
}
