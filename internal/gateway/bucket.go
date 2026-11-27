package gateway

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

const maxCreateBucketBodyBytes = 64 << 10

func (h *Handler) headBucket(w http.ResponseWriter, r *http.Request, bucket string) {
	if _, err := h.svc.Store.GetBucket(r.Context(), bucket); err != nil {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket not found")
		return
	}
	w.WriteHeader(http.StatusOK)
}

// deleteBucket removes an empty bucket. A credential restricted to some
// prefixes cannot remove the bucket that holds all of them.
func (h *Handler) deleteBucket(w http.ResponseWriter, r *http.Request, c routeContext) {
	if !c.principal.coversPrefix("") {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot delete this bucket")
		return
	}
	if err := h.svc.DeleteBucket(r.Context(), c.bucket); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// createBucket rejects anything that looks like an object upload. A client
// using unsupported virtual-hosted-style URLs sends "PUT /object" here, which
// must not report success while discarding its data.
func (h *Handler) createBucket(w http.ResponseWriter, r *http.Request, bucket string, principal Principal) {
	for name := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-meta-") || strings.HasPrefix(lower, "x-amz-copy-source") || lower == "x-amz-tagging" {
			writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "object headers are not valid for CreateBucket; use path-style URLs")
			return
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCreateBucketBodyBytes))
	if err == nil {
		err = validateCreateBucketConfiguration(body)
	}
	if err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "the body must be empty or a CreateBucketConfiguration; use path-style URLs")
		return
	}
	settings := domain.Bucket{Name: bucket}
	switch strings.ToLower(r.Header.Get("X-Amz-Bucket-Object-Lock-Enabled")) {
	case "", "false":
	case "true":
		if !principalAllows(principal, permissionPutObjectLock, bucket, "") {
			writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot enable object lock")
			return
		}
		settings.ObjectLockEnabled, settings.VersioningEnabled = true, true
	default:
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-bucket-object-lock-enabled must be true or false")
		return
	}
	created, err := h.svc.CreateBucket(r.Context(), settings)
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	if !created {
		writeS3Error(w, http.StatusConflict, "BucketAlreadyOwnedByYou", "the bucket already exists")
		return
	}
	w.WriteHeader(http.StatusOK)
}

func validateCreateBucketConfiguration(body []byte) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	invalid := errors.New("invalid CreateBucketConfiguration")
	decoder := xml.NewDecoder(bytes.NewReader(body))
	depth, roots := 0, 0
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		switch value := token.(type) {
		case xml.StartElement:
			if depth == 0 {
				if value.Name.Local != "CreateBucketConfiguration" || roots > 0 {
					return invalid
				}
				roots++
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth == 0 && len(bytes.TrimSpace(value)) > 0 {
				return invalid
			}
		case xml.Directive:
			return invalid
		}
	}
	if roots != 1 {
		return invalid
	}
	return nil
}
