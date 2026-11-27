package gateway

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

var errUnsupportedCondition = errors.New("only If-None-Match: * or a single If-Match ETag is supported on writes")

// parseWriteCondition reads the preconditions of PutObject, CopyObject and
// CompleteMultipartUpload. Forms that cannot be enforced are rejected.
func parseWriteCondition(r *http.Request) (domain.WriteCondition, error) {
	var condition domain.WriteCondition
	ifMatch, ifNoneMatch := r.Header.Values("If-Match"), r.Header.Values("If-None-Match")
	if len(ifMatch)+len(ifNoneMatch) == 0 {
		return condition, nil
	}
	if len(ifMatch)+len(ifNoneMatch) > 1 {
		return condition, errUnsupportedCondition
	}
	if len(ifNoneMatch) == 1 {
		if strings.TrimSpace(ifNoneMatch[0]) != "*" {
			return condition, errUnsupportedCondition
		}
		condition.IfAbsent = true
		return condition, nil
	}
	etag := strings.TrimSpace(ifMatch[0])
	if etag == "*" || strings.Contains(etag, ",") || strings.HasPrefix(etag, "W/") || strings.Trim(etag, `"`) == "" {
		return condition, errUnsupportedCondition
	}
	condition.IfMatch = etag
	return condition, nil
}

type objectLockSettings struct {
	mode        string
	retainUntil time.Time
	legalHold   bool
}

// objectLockFromHeaders parses the object lock headers of an upload and
// verifies that the credential may set what they request.
func objectLockFromHeaders(w http.ResponseWriter, r *http.Request, principal Principal, bucket, key string) (objectLockSettings, bool) {
	var settings objectLockSettings
	mode := strings.ToUpper(r.Header.Get("X-Amz-Object-Lock-Mode"))
	retainUntil := r.Header.Get("X-Amz-Object-Lock-Retain-Until-Date")
	hold := strings.ToUpper(r.Header.Get("X-Amz-Object-Lock-Legal-Hold"))
	if ((mode != "" || retainUntil != "") && !principal.Allows(permissionPutRetention, bucket, key)) || (hold != "" && !principal.Allows(permissionPutLegalHold, bucket, key)) {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "credential cannot set object lock attributes")
		return settings, false
	}
	invalid := func(message string) (objectLockSettings, bool) {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", message)
		return objectLockSettings{}, false
	}
	if (mode == "") != (retainUntil == "") {
		return invalid("object lock mode and retain-until date must be set together")
	}
	if mode != "" {
		if mode != "GOVERNANCE" && mode != "COMPLIANCE" {
			return invalid("object lock mode must be GOVERNANCE or COMPLIANCE")
		}
		parsed, err := time.Parse(time.RFC3339, retainUntil)
		if err != nil || !domain.StorableRetainUntil(parsed) {
			return invalid("retain-until date must be an RFC3339 timestamp")
		}
		settings.mode, settings.retainUntil = mode, parsed
	}
	if hold != "" && hold != "ON" && hold != "OFF" {
		return invalid("legal hold must be ON or OFF")
	}
	settings.legalHold = hold == "ON"
	return settings, true
}

func hasObjectLockHeaders(header http.Header) bool {
	for name := range header {
		if strings.HasPrefix(strings.ToLower(name), "x-amz-object-lock-") {
			return true
		}
	}
	return false
}

// bypassGovernance reports whether the request asks to bypass governance
// retention and whether the credential is allowed to.
func bypassGovernance(r *http.Request, principal Principal, bucket, key string) (requested, allowed bool) {
	requested = strings.EqualFold(r.Header.Get("X-Amz-Bypass-Governance-Retention"), "true")
	return requested, !requested || principal.Allows(permissionBypassGovernance, bucket, key)
}
