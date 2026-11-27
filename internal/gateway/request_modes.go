package gateway

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"
)

// requestMode is a request for a behaviour the gateway does not provide.
type requestMode struct {
	status        int
	code, message string
}

// unsupportedMode checks one lower-cased request header. Ignoring these would
// let a client believe that its object is encrypted, public or stored in
// another class. Values that describe what the gateway does anyway are accepted,
// because common clients send them by default.
func unsupportedMode(name, value string) (requestMode, bool) {
	notImplemented := requestMode{http.StatusNotImplemented, "NotImplemented", "unsupported header " + name}
	switch {
	case strings.HasPrefix(name, "x-amz-server-side-encryption"),
		strings.HasPrefix(name, "x-amz-copy-source-server-side-encryption"),
		name == "x-amz-website-redirect-location":
		return notImplemented, true
	case name == "x-amz-acl":
		// Every object is private to the gateway's single owner. These ACLs
		// grant nothing beyond that; S3 itself accepts them with ACLs disabled.
		switch value {
		case "", "private", "bucket-owner-full-control", "bucket-owner-read":
			return requestMode{}, false
		}
		return aclNotSupported(), true
	case strings.HasPrefix(name, "x-amz-grant-"):
		return aclNotSupported(), true
	case name == "x-amz-storage-class":
		// REDUCED_REDUNDANCY asks for less than STANDARD gives. The other
		// classes change cost or availability in ways that would be untrue.
		if value == "" || value == "STANDARD" || value == "REDUCED_REDUNDANCY" {
			return requestMode{}, false
		}
		return requestMode{http.StatusBadRequest, "InvalidStorageClass", "only the STANDARD and REDUCED_REDUNDANCY storage classes are supported"}, true
	}
	return requestMode{}, false
}

func aclNotSupported() requestMode {
	return requestMode{http.StatusBadRequest, "AccessControlListNotSupported", "access control lists are disabled; objects are private"}
}

func unsupportedHeaderMode(header http.Header) (requestMode, bool) {
	for name, values := range header {
		if mode, unsupported := unsupportedMode(strings.ToLower(name), strings.Join(values, ",")); unsupported {
			return mode, true
		}
	}
	return requestMode{}, false
}

// unsupportedFormMode applies the same rules to the lower-cased fields of a POST
// upload, where the canned ACL is named "acl".
func unsupportedFormMode(fields map[string]string) (requestMode, bool) {
	for name, value := range fields {
		if name == "acl" {
			name = "x-amz-acl"
		}
		if mode, unsupported := unsupportedMode(name, value); unsupported {
			return mode, true
		}
	}
	return requestMode{}, false
}

func writeRequestMode(w http.ResponseWriter, mode requestMode) {
	writeS3Error(w, mode.status, mode.code, mode.message)
}

// S3 limits of object tags.
const (
	maxObjectTags   = 10
	maxTagKeyChars  = 128
	maxTagValueSize = 256
)

// invalidTagging refuses x-amz-tagging values that could only be dropped or
// truncated: only one value is applied.
func invalidTagging(values []string) (requestMode, bool) {
	raw := ""
	if len(values) > 0 {
		raw = values[0]
	}
	tags, err := url.ParseQuery(raw)
	valid := len(values) <= 1 && err == nil && len(tags) <= maxObjectTags
	for key, values := range tags {
		valid = valid && len(values) == 1 && key != "" && utf8.RuneCountInString(key) <= maxTagKeyChars && utf8.RuneCountInString(values[0]) <= maxTagValueSize
	}
	if valid {
		return requestMode{}, false
	}
	return requestMode{http.StatusBadRequest, "InvalidArgument", "x-amz-tagging must hold at most 10 unique URL-encoded tags within the S3 length limits"}, true
}

// presigningParams authenticate a presigned URL or only identify the client.
var presigningParams = map[string]bool{
	"x-amz-algorithm": true, "x-amz-credential": true, "x-amz-date": true, "x-amz-expires": true,
	"x-amz-signedheaders": true, "x-amz-signature": true, "x-amz-security-token": true, "x-amz-user-agent": true,
}

// hoistable reports query parameters of a presigned URL that stand for the
// request header of the same name.
func hoistable(name string) bool {
	for _, prefix := range []string{"x-amz-meta-", "x-amz-checksum-", "x-amz-server-side-encryption", "x-amz-grant-"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	switch name {
	case "x-amz-tagging", "x-amz-acl", "x-amz-storage-class",
		"x-amz-website-redirect-location", "x-amz-expected-bucket-owner", "x-amz-request-payer":
		return true
	}
	return false
}

// isEmptyBodyChecksum reports the digest of an empty body. An SDK that presigns
// an upload without knowing its content signs that placeholder, as aws-sdk-js
// does by default, and S3 accepts whatever is then uploaded. Any other digest
// describes real content and is verified. Dropping the placeholder loses
// nothing for an upload that really is empty.
func isEmptyBodyChecksum(name, value string) bool {
	algorithm, found := strings.CutPrefix(name, checksumHeaderPrefix)
	newHash, known := checksumAlgorithms[algorithm]
	return found && known && value == base64.StdEncoding.EncodeToString(newHash().Sum(nil))
}

// hoistPresignedParameters turns the headers that an SDK moved into the query of
// a presigned URL back into headers, so that they take effect. The signature
// covers the whole query. It must run after authentication, which checks that
// the real x-amz headers are signed. A parameter it cannot honour is refused.
func hoistPresignedParameters(r *http.Request) (requestMode, bool) {
	query := r.URL.Query()
	if !query.Has("X-Amz-Signature") {
		return requestMode{}, false
	}
	for original, values := range query {
		name := strings.ToLower(original)
		if !strings.HasPrefix(name, "x-amz-") || presigningParams[name] {
			continue
		}
		// It only announces which checksum the signer had in mind.
		if name == "x-amz-sdk-checksum-algorithm" {
			continue
		}
		if len(values) == 1 && isEmptyBodyChecksum(name, values[0]) {
			continue
		}
		// Presigned requests are verified as UNSIGNED-PAYLOAD.
		if name == payloadHashHeader && len(values) == 1 && values[0] == unsignedPayload {
			continue
		}
		if !hoistable(name) || len(values) != 1 {
			return requestMode{http.StatusNotImplemented, "NotImplemented", "unsupported presigned URL parameter " + name}, true
		}
		if sent := r.Header.Values(name); len(sent) > 0 {
			if sent[0] != values[0] {
				return requestMode{http.StatusBadRequest, "InvalidArgument", name + " differs between the query and the headers"}, true
			}
			continue
		}
		r.Header.Set(name, values[0])
	}
	return requestMode{}, false
}
