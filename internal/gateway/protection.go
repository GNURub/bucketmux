package gateway

import (
	"encoding/xml"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

type versioningConfiguration struct {
	XMLName xml.Name `xml:"VersioningConfiguration"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	Status  string   `xml:"Status,omitempty"`
}

func (h *Handler) getBucketVersioning(w http.ResponseWriter, r *http.Request, bucketName string) {
	bucket, err := h.svc.Store.GetBucket(r.Context(), bucketName)
	if err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	status := "Suspended"
	if bucket.VersioningEnabled {
		status = "Enabled"
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(versioningConfiguration{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Status: status})
}

func (h *Handler) putBucketVersioning(w http.ResponseWriter, r *http.Request, bucketName string) {
	if _, err := h.svc.Store.GetBucket(r.Context(), bucketName); err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	var request versioningConfiguration
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	if request.Status != "Enabled" && request.Status != "Suspended" {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Status must be Enabled or Suspended")
		return
	}
	if err := h.svc.ModifyBucket(r.Context(), bucketName, func(bucket *domain.Bucket) {
		bucket.VersioningEnabled = request.Status == "Enabled"
	}); err != nil {
		writeBucketSaveError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type objectLockConfiguration struct {
	XMLName           xml.Name        `xml:"ObjectLockConfiguration"`
	Xmlns             string          `xml:"xmlns,attr,omitempty"`
	ObjectLockEnabled string          `xml:"ObjectLockEnabled,omitempty"`
	Rule              *objectLockRule `xml:"Rule,omitempty"`
}

type objectLockRule struct {
	DefaultRetention defaultRetention `xml:"DefaultRetention"`
}

type defaultRetention struct {
	Mode string `xml:"Mode"`
	// The periods are pointers so that a present zero is told apart from an
	// absent element.
	Days  *int `xml:"Days,omitempty"`
	Years *int `xml:"Years,omitempty"`
}

// periodDays returns the retention period in days. Exactly one of Days and
// Years must be set, within the S3 limit of 100 years.
func (r defaultRetention) periodDays() (int, bool) {
	switch {
	case r.Days != nil && r.Years == nil:
		return *r.Days, *r.Days > 0 && *r.Days <= domain.MaxRetentionDays
	case r.Years != nil && r.Days == nil && *r.Years > 0 && *r.Years <= domain.MaxRetentionDays/365:
		return *r.Years * 365, true
	}
	return 0, false
}

func (h *Handler) getBucketObjectLock(w http.ResponseWriter, r *http.Request, bucketName string) {
	bucket, err := h.svc.Store.GetBucket(r.Context(), bucketName)
	if err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	response := objectLockConfiguration{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	if bucket.ObjectLockEnabled {
		response.ObjectLockEnabled = "Enabled"
	}
	if bucket.DefaultRetentionDays > 0 {
		response.Rule = &objectLockRule{DefaultRetention: defaultRetention{Mode: bucket.DefaultRetentionMode, Days: &bucket.DefaultRetentionDays}}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

func (h *Handler) putBucketObjectLock(w http.ResponseWriter, r *http.Request, bucketName string) {
	if _, err := h.svc.Store.GetBucket(r.Context(), bucketName); err != nil {
		h.writeBucketLookupError(w, err)
		return
	}
	var request objectLockConfiguration
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	if request.ObjectLockEnabled != "Enabled" {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "ObjectLockEnabled must be Enabled")
		return
	}
	retentionMode, retentionDays := "", 0
	if request.Rule != nil {
		mode := strings.ToUpper(request.Rule.DefaultRetention.Mode)
		if mode != "GOVERNANCE" && mode != "COMPLIANCE" {
			writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "retention Mode must be GOVERNANCE or COMPLIANCE")
			return
		}
		days, ok := request.Rule.DefaultRetention.periodDays()
		if !ok {
			writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "set either retention Days (1-36500) or Years (1-100)")
			return
		}
		retentionMode, retentionDays = mode, days
	}
	if err := h.svc.ModifyBucket(r.Context(), bucketName, func(bucket *domain.Bucket) {
		bucket.ObjectLockEnabled, bucket.VersioningEnabled = true, true
		if request.Rule != nil {
			bucket.DefaultRetentionMode, bucket.DefaultRetentionDays = retentionMode, retentionDays
		}
	}); err != nil {
		writeBucketSaveError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func writeBucketSaveError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNoSuchBucket) {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket not found")
		return
	}
	if errors.Is(err, store.ErrBucketChanged) {
		writeS3Error(w, http.StatusConflict, "OperationAborted", "the bucket kept changing; retry the request")
		return
	}
	if errors.Is(err, app.ErrInvalidBucketState) {
		writeS3Error(w, http.StatusConflict, "InvalidBucketState", err.Error())
		return
	}
	logInternalError(w, err)
	writeS3Error(w, http.StatusInternalServerError, "InternalError", internalErrorMessage)
}

type retentionConfiguration struct {
	XMLName         xml.Name `xml:"Retention"`
	Xmlns           string   `xml:"xmlns,attr,omitempty"`
	Mode            string   `xml:"Mode"`
	RetainUntilDate string   `xml:"RetainUntilDate"`
}

func (h *Handler) getObjectRetention(w http.ResponseWriter, r *http.Request, bucket, key string) {
	object, err := h.svc.GetProtectedObject(r.Context(), bucket, key, r.URL.Query().Get("versionId"))
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(retentionConfiguration{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Mode: object.RetentionMode, RetainUntilDate: object.RetainUntil.UTC().Format(time.RFC3339)})
}

func (h *Handler) putObjectRetention(w http.ResponseWriter, r *http.Request, bucket, key string, principal Principal) {
	var request retentionConfiguration
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	mode := strings.ToUpper(request.Mode)
	retainUntil, err := time.Parse(time.RFC3339, request.RetainUntilDate)
	if err != nil || (mode != "GOVERNANCE" && mode != "COMPLIANCE") || !retainUntil.After(time.Now().UTC()) || !domain.StorableRetainUntil(retainUntil) {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "retention requires a future RFC3339 date and GOVERNANCE or COMPLIANCE mode")
		return
	}
	bypass, allowed := bypassGovernance(r, principal, bucket, key)
	if !allowed {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot bypass governance retention")
		return
	}
	if err := h.svc.SetObjectRetention(r.Context(), bucket, key, r.URL.Query().Get("versionId"), mode, retainUntil, bypass); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type legalHoldConfiguration struct {
	XMLName xml.Name `xml:"LegalHold"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	Status  string   `xml:"Status"`
}

func (h *Handler) getObjectLegalHold(w http.ResponseWriter, r *http.Request, bucket, key string) {
	object, err := h.svc.GetProtectedObject(r.Context(), bucket, key, r.URL.Query().Get("versionId"))
	if err != nil {
		h.writeObjectError(w, err)
		return
	}
	status := "OFF"
	if object.LegalHold {
		status = "ON"
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(legalHoldConfiguration{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Status: status})
}

func (h *Handler) putObjectLegalHold(w http.ResponseWriter, r *http.Request, bucket, key string) {
	var request legalHoldConfiguration
	if err := xml.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil || (request.Status != "ON" && request.Status != "OFF") {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "legal hold Status must be ON or OFF")
		return
	}
	if err := h.svc.SetObjectLegalHold(r.Context(), bucket, key, r.URL.Query().Get("versionId"), request.Status == "ON"); err != nil {
		h.writeObjectError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type listVersionsResult struct {
	XMLName             xml.Name            `xml:"ListVersionsResult"`
	Xmlns               string              `xml:"xmlns,attr"`
	Name                string              `xml:"Name"`
	Prefix              string              `xml:"Prefix"`
	KeyMarker           string              `xml:"KeyMarker"`
	VersionIDMarker     string              `xml:"VersionIdMarker"`
	NextKeyMarker       string              `xml:"NextKeyMarker,omitempty"`
	NextVersionIDMarker string              `xml:"NextVersionIdMarker,omitempty"`
	Delimiter           string              `xml:"Delimiter,omitempty"`
	MaxKeys             int                 `xml:"MaxKeys"`
	EncodingType        string              `xml:"EncodingType,omitempty"`
	IsTruncated         bool                `xml:"IsTruncated"`
	Versions            []versionEntry      `xml:"Version,omitempty"`
	DeleteMarkers       []deleteMarkerEntry `xml:"DeleteMarker,omitempty"`
	CommonPrefixes      []commonPrefixEntry `xml:"CommonPrefixes,omitempty"`
}

type versionEntry struct {
	Key          string `xml:"Key"`
	VersionID    string `xml:"VersionId"`
	IsLatest     bool   `xml:"IsLatest"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

type deleteMarkerEntry struct {
	Key          string `xml:"Key"`
	VersionID    string `xml:"VersionId"`
	IsLatest     bool   `xml:"IsLatest"`
	LastModified string `xml:"LastModified"`
}

func writeObjectLockHeaders(w http.ResponseWriter, object domain.ObjectRecord) {
	if object.RetentionMode != "" {
		w.Header().Set("X-Amz-Object-Lock-Mode", object.RetentionMode)
	}
	if !object.RetainUntil.IsZero() {
		w.Header().Set("X-Amz-Object-Lock-Retain-Until-Date", object.RetainUntil.UTC().Format(time.RFC3339))
	}
	if object.LegalHold {
		w.Header().Set("X-Amz-Object-Lock-Legal-Hold", "ON")
	}
}
