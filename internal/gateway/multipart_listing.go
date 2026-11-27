package gateway

import (
	"context"
	"encoding/xml"
	"net/http"
	"strconv"

	"github.com/gnurub/bucketmux/internal/store"
)

type listMultipartUploadsResult struct {
	XMLName            xml.Name            `xml:"ListMultipartUploadsResult"`
	Xmlns              string              `xml:"xmlns,attr"`
	Bucket             string              `xml:"Bucket"`
	KeyMarker          string              `xml:"KeyMarker"`
	UploadIDMarker     string              `xml:"UploadIdMarker"`
	NextKeyMarker      string              `xml:"NextKeyMarker,omitempty"`
	NextUploadIDMarker string              `xml:"NextUploadIdMarker,omitempty"`
	Prefix             string              `xml:"Prefix"`
	Delimiter          string              `xml:"Delimiter,omitempty"`
	MaxUploads         int                 `xml:"MaxUploads"`
	EncodingType       string              `xml:"EncodingType,omitempty"`
	IsTruncated        bool                `xml:"IsTruncated"`
	Uploads            []uploadEntry       `xml:"Upload,omitempty"`
	CommonPrefixes     []commonPrefixEntry `xml:"CommonPrefixes,omitempty"`
}

type uploadEntry struct {
	Key          string `xml:"Key"`
	UploadID     string `xml:"UploadId"`
	Initiator    owner  `xml:"Initiator"`
	Owner        owner  `xml:"Owner"`
	StorageClass string `xml:"StorageClass"`
	Initiated    string `xml:"Initiated"`
}

func (h *Handler) listMultipartUploads(w http.ResponseWriter, r *http.Request, bucket string) {
	query := r.URL.Query()
	limit, ok := parsePageSize(w, query, "max-uploads")
	if !ok {
		return
	}
	encode, encoding, ok := keyEncoder(w, query)
	if !ok {
		return
	}
	prefix, delimiter := query.Get("prefix"), query.Get("delimiter")
	keyMarker, uploadIDMarker := query.Get("key-marker"), query.Get("upload-id-marker")
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	response := listMultipartUploadsResult{Xmlns: s3Namespace, Bucket: bucket, KeyMarker: encode(keyMarker), UploadIDMarker: uploadIDMarker,
		Prefix: encode(prefix), Delimiter: encode(delimiter), MaxUploads: limit, EncodingType: encoding}
	if limit > 0 {
		page := uploadPage{bucket: bucket, prefix: prefix, delimiter: delimiter, keyMarker: keyMarker, limit: limit, encode: encode, response: &response}
		if err := h.fillUploadPage(r.Context(), page, uploadCursor(prefix, delimiter, keyMarker, uploadIDMarker)); err != nil {
			h.writeObjectError(w, err)
			return
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

type uploadPage struct {
	bucket, prefix, delimiter, keyMarker string
	limit                                int
	encode                               func(string) string
	response                             *listMultipartUploadsResult
}

// uploadCursor is where the page after the markers starts. A marker that is a
// common prefix was listed with everything below it.
func uploadCursor(prefix, delimiter, keyMarker, uploadIDMarker string) store.MultipartUploadCursor {
	if uploadIDMarker == "" && keyMarker != "" && commonPrefix(keyMarker, prefix, delimiter) == keyMarker {
		return store.MultipartUploadCursor{PastPrefix: keyMarker}
	}
	return store.MultipartUploadCursor{Key: keyMarker, UploadID: uploadIDMarker}
}

// fillUploadPage reads batches no larger than a page needs until it holds limit
// entries and knows whether more follow.
func (h *Handler) fillUploadPage(ctx context.Context, page uploadPage, cursor store.MultipartUploadCursor) error {
	count, lastPrefix, nextKey, nextID := 0, "", "", ""
	for {
		batch := page.limit + 1
		uploads, err := h.svc.Store.ListMultipartUploads(ctx, page.bucket, page.prefix, cursor, batch)
		if err != nil {
			return err
		}
		grouped := ""
		for _, upload := range uploads {
			cursor = store.MultipartUploadCursor{Key: upload.Key, UploadID: upload.UploadID}
			common := commonPrefix(upload.Key, page.prefix, page.delimiter)
			grouped = common
			if common != "" && (common == lastPrefix || common <= page.keyMarker) {
				continue
			}
			if count == page.limit {
				page.response.IsTruncated = true
				page.response.NextKeyMarker, page.response.NextUploadIDMarker = page.encode(nextKey), nextID
				return nil
			}
			count++
			if common != "" {
				page.response.CommonPrefixes = append(page.response.CommonPrefixes, commonPrefixEntry{Prefix: page.encode(common)})
				lastPrefix, nextKey, nextID = common, common, ""
				continue
			}
			page.response.Uploads = append(page.response.Uploads, uploadEntry{Key: page.encode(upload.Key), UploadID: upload.UploadID, Initiator: gatewayOwner, Owner: gatewayOwner, StorageClass: "STANDARD", Initiated: s3Time(upload.CreatedAt)})
			nextKey, nextID = upload.Key, upload.UploadID
		}
		if len(uploads) < batch {
			return nil
		}
		// Whatever else lies below the last common prefix is already listed.
		if grouped != "" {
			cursor = store.MultipartUploadCursor{PastPrefix: grouped}
		}
	}
}

type listPartsResult struct {
	XMLName              xml.Name        `xml:"ListPartsResult"`
	Xmlns                string          `xml:"xmlns,attr,omitempty"`
	Bucket               string          `xml:"Bucket"`
	Key                  string          `xml:"Key"`
	UploadID             string          `xml:"UploadId"`
	Initiator            owner           `xml:"Initiator"`
	Owner                owner           `xml:"Owner"`
	StorageClass         string          `xml:"StorageClass"`
	PartNumberMarker     int             `xml:"PartNumberMarker"`
	NextPartNumberMarker int             `xml:"NextPartNumberMarker"`
	MaxParts             int             `xml:"MaxParts"`
	EncodingType         string          `xml:"EncodingType,omitempty"`
	IsTruncated          bool            `xml:"IsTruncated"`
	Parts                []listPartEntry `xml:"Part"`
}

type listPartEntry struct {
	PartNumber   int    `xml:"PartNumber"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func (h *Handler) listParts(w http.ResponseWriter, r *http.Request, bucket, key string) {
	query := r.URL.Query()
	limit, ok := parsePageSize(w, query, "max-parts")
	if !ok {
		return
	}
	encode, encoding, ok := keyEncoder(w, query)
	if !ok {
		return
	}
	marker := 0
	if query.Has("part-number-marker") {
		parsed, err := strconv.Atoi(query.Get("part-number-marker"))
		if err != nil || parsed < 0 {
			writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "part-number-marker must be a non-negative integer")
			return
		}
		marker = parsed
	}
	uploadID := query.Get("uploadId")
	parts, err := h.svc.ListMultipartParts(r.Context(), bucket, key, uploadID)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	result := listPartsResult{Xmlns: s3Namespace, Bucket: bucket, Key: encode(key), UploadID: uploadID, Initiator: gatewayOwner, Owner: gatewayOwner,
		StorageClass: "STANDARD", PartNumberMarker: marker, MaxParts: limit, EncodingType: encoding}
	for _, part := range parts {
		if part.PartNumber <= marker {
			continue
		}
		if len(result.Parts) == limit {
			result.IsTruncated = limit > 0
			break
		}
		result.Parts = append(result.Parts, listPartEntry{PartNumber: part.PartNumber, LastModified: s3Time(part.UpdatedAt), ETag: part.ETag, Size: part.Size})
		result.NextPartNumberMarker = part.PartNumber
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(result)
}
