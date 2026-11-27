package gateway

import (
	"encoding/xml"
	"net/http"
	"strconv"

	"github.com/gnurub/bucketmux/internal/domain"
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
	uploads, err := h.svc.Store.ListMultipartUploads(r.Context(), bucket, prefix, keyMarker)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	response := listMultipartUploadsResult{Xmlns: s3Namespace, Bucket: bucket, KeyMarker: encode(keyMarker), UploadIDMarker: uploadIDMarker,
		Prefix: encode(prefix), Delimiter: encode(delimiter), MaxUploads: limit, EncodingType: encoding}
	count, lastPrefix, nextKey, nextID := 0, "", "", ""
	for _, upload := range uploadsAfterMarker(uploads, keyMarker, uploadIDMarker) {
		common := commonPrefix(upload.Key, prefix, delimiter)
		if common != "" && (common == lastPrefix || common <= keyMarker) {
			continue
		}
		if limit == 0 {
			break
		}
		if count == limit {
			response.IsTruncated = true
			response.NextKeyMarker, response.NextUploadIDMarker = encode(nextKey), nextID
			break
		}
		count++
		if common != "" {
			response.CommonPrefixes = append(response.CommonPrefixes, commonPrefixEntry{Prefix: encode(common)})
			lastPrefix, nextKey, nextID = common, common, ""
			continue
		}
		response.Uploads = append(response.Uploads, uploadEntry{Key: encode(upload.Key), UploadID: upload.UploadID, Initiator: gatewayOwner, Owner: gatewayOwner, StorageClass: "STANDARD", Initiated: s3Time(upload.CreatedAt)})
		nextKey, nextID = upload.Key, upload.UploadID
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

// uploadsAfterMarker drops the uploads that earlier pages listed. uploads are
// ordered by key and initiation time and none sorts before keyMarker. A marker
// upload that is gone, because it was completed or aborted, starts its key over:
// entries may repeat but none is skipped.
func uploadsAfterMarker(uploads []domain.MultipartUpload, keyMarker, uploadIDMarker string) []domain.MultipartUpload {
	if keyMarker == "" {
		return uploads
	}
	end := 0
	for end < len(uploads) && uploads[end].Key == keyMarker {
		if uploadIDMarker != "" && uploads[end].UploadID == uploadIDMarker {
			return uploads[end+1:]
		}
		end++
	}
	if uploadIDMarker == "" {
		return uploads[end:]
	}
	return uploads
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
