package gateway

import (
	"encoding/xml"
	"net/http"
	"strconv"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func (h *Handler) createMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	// Ignoring these would let a client believe the object will be locked.
	if hasObjectLockHeaders(r.Header) {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", "object lock headers are not supported on multipart uploads")
		return
	}
	upload, err := h.svc.CreateMultipartUploadWith(r.Context(), domain.MultipartUpload{Bucket: bucket, Key: key, ContentType: r.Header.Get("Content-Type"),
		Headers: requestStoredHeaders(r.Header), Metadata: objectMetadataFromHeaders(r.Header), Tags: parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))})
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(initiateMultipartUploadResult{Bucket: bucket, Key: key, UploadID: upload.UploadID})
}

func (h *Handler) uploadPart(w http.ResponseWriter, r *http.Request, bucket, key string, payload *payloadReader) {
	uploadID := r.URL.Query().Get("uploadId")
	partNumber, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if uploadID == "" || err != nil {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "uploadId and numeric partNumber are required")
		return
	}
	if hasHeader(r, "X-Amz-Copy-Source-Range") {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-copy-source-range requires x-amz-copy-source")
		return
	}
	if r.ContentLength > h.svc.Config.Server.MaxMultipartPartBytes {
		writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "multipart part exceeds the configured limit")
		return
	}
	part, err := h.svc.UploadPart(r.Context(), bucket, key, uploadID, partNumber, r.Body)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	payload.echoChecksum(w.Header())
	w.Header().Set("ETag", part.ETag)
	w.WriteHeader(http.StatusOK)
}

// maxCompleteMultipartBodyBytes fits 10,000 parts with their checksums.
const maxCompleteMultipartBodyBytes = 4 << 20

func (h *Handler) completeMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	uploadID := r.URL.Query().Get("uploadId")
	condition, err := parseWriteCondition(r)
	if err != nil {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", err.Error())
		return
	}
	if hasObjectLockHeaders(r.Header) {
		writeS3Error(w, http.StatusNotImplemented, "NotImplemented", "object lock headers are not supported on multipart uploads")
		return
	}
	var request completeMultipartUploadRequest
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, maxCompleteMultipartBodyBytes)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "the CompleteMultipartUpload body is invalid: "+err.Error())
		return
	}
	requestedParts := make([]app.CompletedPart, 0, len(request.Parts))
	for _, part := range request.Parts {
		digests, err := partDigests(part.Elements)
		if err != nil {
			h.writeObjectError(w, err)
			return
		}
		requestedParts = append(requestedParts, app.CompletedPart{PartNumber: part.PartNumber, ETag: part.ETag, Digests: digests})
	}
	checks, err := completionChecks(r.Header, len(requestedParts))
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	obj, err := h.svc.CompleteMultipartUpload(r.Context(), bucket, key, uploadID, requestedParts, condition, checks)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	if obj.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", obj.VersionID)
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(completeMultipartUploadResult{Location: "/" + bucket + "/" + key, Bucket: bucket, Key: key, ETag: obj.ClientETag()})
}

func (h *Handler) abortMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if err := h.svc.AbortMultipartUpload(r.Context(), bucket, key, r.URL.Query().Get("uploadId")); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type initiateMultipartUploadResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Xmlns    string   `xml:"xmlns,attr,omitempty"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

type completeMultipartUploadRequest struct {
	XMLName xml.Name              `xml:"CompleteMultipartUpload"`
	Parts   []completePartRequest `xml:"Part"`
}

type completePartRequest struct {
	PartNumber int           `xml:"PartNumber"`
	ETag       string        `xml:"ETag"`
	Elements   []partElement `xml:",any"`
}

type completeMultipartUploadResult struct {
	XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}
