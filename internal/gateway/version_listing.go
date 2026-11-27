package gateway

import (
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

const (
	maxListEntries   = 1000
	versionKeysBatch = 200
)

func (h *Handler) listObjectVersions(w http.ResponseWriter, r *http.Request, bucket string) {
	query := r.URL.Query()
	limit, ok := parsePageSize(w, query, "max-keys")
	if !ok {
		return
	}
	encode, encoding, ok := keyEncoder(w, query)
	if !ok {
		return
	}
	response := listVersionsResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Name: bucket, MaxKeys: limit,
		Prefix: query.Get("prefix"), Delimiter: query.Get("delimiter"),
		KeyMarker: query.Get("key-marker"), VersionIDMarker: query.Get("version-id-marker"),
	}
	if response.VersionIDMarker != "" && response.KeyMarker == "" {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "version-id-marker requires key-marker")
		return
	}
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	if limit > 0 {
		if err := h.fillVersionListing(r.Context(), &response); err != nil {
			h.writeObjectError(w, err)
			return
		}
	}
	response.encodeKeys(encode, encoding)
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

// encodeKeys applies encoding-type once paging, which compares raw keys, is done.
func (response *listVersionsResult) encodeKeys(encode func(string) string, encoding string) {
	response.EncodingType = encoding
	for _, field := range []*string{&response.Prefix, &response.Delimiter, &response.KeyMarker, &response.NextKeyMarker} {
		*field = encode(*field)
	}
	for i := range response.Versions {
		response.Versions[i].Key = encode(response.Versions[i].Key)
	}
	for i := range response.DeleteMarkers {
		response.DeleteMarkers[i].Key = encode(response.DeleteMarkers[i].Key)
	}
	for i := range response.CommonPrefixes {
		response.CommonPrefixes[i].Prefix = encode(response.CommonPrefixes[i].Prefix)
	}
}

// fillVersionListing adds the entries that follow the markers until the page
// holds MaxKeys of them, counting common prefixes, and reports whether more
// follow.
func (h *Handler) fillVersionListing(ctx context.Context, response *listVersionsResult) error {
	cursor, inclusive := response.KeyMarker, response.VersionIDMarker != ""
	count, lastKey, lastVersion, lastPrefix := 0, "", "", ""
	// full marks the page truncated; it is called only when another entry
	// exists.
	full := func() bool {
		if count < response.MaxKeys {
			return false
		}
		response.IsTruncated = true
		response.NextKeyMarker, response.NextVersionIDMarker = lastKey, lastVersion
		return true
	}
	for {
		groups, err := h.svc.Store.VersionsByKey(ctx, response.Name, response.Prefix, cursor, inclusive, versionKeysBatch)
		if err != nil || len(groups) == 0 {
			return err
		}
		for _, versions := range groups {
			key := versions[0].Key
			cursor, inclusive = key, false
			if prefix := commonPrefix(key, response.Prefix, response.Delimiter); prefix != "" {
				// A marker that is a common prefix was already listed.
				if prefix == lastPrefix || prefix == response.KeyMarker {
					continue
				}
				if full() {
					return nil
				}
				response.CommonPrefixes = append(response.CommonPrefixes, commonPrefixEntry{Prefix: prefix})
				count, lastKey, lastVersion, lastPrefix = count+1, prefix, "", prefix
				continue
			}
			first := versionsAfterMarker(response, versions)
			for offset, version := range versions[first:] {
				if full() {
					return nil
				}
				response.addVersion(version, first+offset == 0)
				count, lastKey, lastVersion = count+1, key, version.VersionID
			}
		}
	}
}

// versionsAfterMarker returns the index of the first version of a key to list.
// A marker version that no longer exists, as happens when a client deletes what
// it listed, starts the key over: entries may repeat but none is skipped.
func versionsAfterMarker(response *listVersionsResult, versions []domain.ObjectRecord) int {
	if versions[0].Key != response.KeyMarker || response.VersionIDMarker == "" {
		return 0
	}
	for i, version := range versions {
		if version.VersionID == response.VersionIDMarker {
			return i + 1
		}
	}
	return 0
}

func commonPrefix(key, prefix, delimiter string) string {
	if delimiter == "" {
		return ""
	}
	rest := strings.TrimPrefix(key, prefix)
	if index := strings.Index(rest, delimiter); index >= 0 {
		return prefix + rest[:index+len(delimiter)]
	}
	return ""
}

func (response *listVersionsResult) addVersion(object domain.ObjectRecord, latest bool) {
	modified := s3Time(object.CreatedAt)
	if object.IsDeleteMarker {
		response.DeleteMarkers = append(response.DeleteMarkers, deleteMarkerEntry{Key: object.Key, VersionID: object.VersionID, IsLatest: latest, LastModified: modified})
		return
	}
	response.Versions = append(response.Versions, versionEntry{Key: object.Key, VersionID: object.VersionID, IsLatest: latest, LastModified: modified, ETag: object.ClientETag(), Size: object.Size, StorageClass: "STANDARD"})
}

func (h *Handler) writeBucketLookupError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket not found")
		return
	}
	h.writeObjectError(w, err)
}
