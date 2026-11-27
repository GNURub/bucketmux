package gateway

import (
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"strconv"
	"strings"

	"github.com/gnurub/bucketmux/internal/app"
)

// Checksum types of multipart uploads.
const (
	checksumTypeFull      = "FULL_OBJECT"
	checksumTypeComposite = "COMPOSITE"
)

func notImplemented(message string) *payloadError {
	return &payloadError{http.StatusNotImplemented, "NotImplemented", message}
}

func badDigest(message string) *payloadError {
	return &payloadError{http.StatusBadRequest, "BadDigest", message}
}

// completionChecks parses what a CompleteMultipartUpload request promises about
// the assembled object. A promise that cannot be verified is refused: accepting
// it would tell the client that its data was checked.
func completionChecks(header http.Header, partCount int) (app.CompletionChecks, error) {
	var checks app.CompletionChecks
	if values := header.Values("X-Amz-Mp-Object-Size"); len(values) > 0 {
		size, err := strconv.ParseUint(values[0], 10, 63)
		if len(values) > 1 || err != nil {
			return checks, invalidRequest("x-amz-mp-object-size must be a non-negative integer")
		}
		declared := int64(size)
		checks.Size = &declared
	}
	checksumType := header.Get("X-Amz-Checksum-Type")
	if checksumType != "" && checksumType != checksumTypeFull && checksumType != checksumTypeComposite {
		return checks, invalidRequest("x-amz-checksum-type must be FULL_OBJECT or COMPOSITE")
	}
	var name, value string
	for header, values := range header {
		lower := strings.ToLower(header)
		if !isChecksumName(lower) {
			continue
		}
		if name != "" || len(values) != 1 {
			return checks, invalidRequest("only one x-amz-checksum header is allowed")
		}
		name, value = lower, values[0]
	}
	if name == "" {
		return checks, nil
	}
	algorithm := strings.TrimPrefix(name, checksumHeaderPrefix)
	newHash, known := checksumAlgorithms[algorithm]
	if !known {
		return checks, notImplemented(name + " cannot be verified")
	}
	digest := &app.ObjectDigest{New: newHash}
	encoded, count, suffixed := strings.Cut(value, "-")
	if suffixed {
		if checksumType == checksumTypeFull {
			return checks, badDigest("a full object checksum has no part count")
		}
		if count != strconv.Itoa(partCount) {
			return checks, badDigest("the part count of the composite checksum is wrong")
		}
		checksumType = checksumTypeComposite
	}
	// Only CRC checksums combine into one of the whole object, and CRC64NVME
	// has no composite form.
	canFull := strings.HasPrefix(algorithm, "crc")
	canComposite := algorithm != "crc64nvme"
	if checksumType == checksumTypeFull && !canFull || checksumType == checksumTypeComposite && !canComposite {
		return checks, invalidRequest(algorithm + " does not support the checksum type " + checksumType)
	}
	digest.AllowFull = canFull && checksumType != checksumTypeComposite
	digest.AllowComposite = canComposite && checksumType != checksumTypeFull
	sum, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(sum) != newHash().Size() {
		return checks, invalidRequest("the value of " + name + " is invalid")
	}
	digest.Sum = sum
	checks.Digest = digest
	return checks, nil
}

// partDigests parses the checksums listed with one part of a completion.
func partDigests(elements []partElement) ([]app.PartDigest, error) {
	var digests []app.PartDigest
	for _, element := range elements {
		algorithm, found := strings.CutPrefix(element.XMLName.Local, "Checksum")
		if !found {
			continue
		}
		newHash, known := checksumAlgorithms[strings.ToLower(algorithm)]
		if !known {
			return nil, notImplemented(element.XMLName.Local + " cannot be verified")
		}
		sum, err := base64.StdEncoding.DecodeString(strings.TrimSpace(element.Value))
		if err != nil || len(sum) != newHash().Size() {
			return nil, badDigest("the value of " + element.XMLName.Local + " is invalid")
		}
		digests = append(digests, app.PartDigest{New: newHash, Sum: sum})
	}
	return digests, nil
}

// partElement is any further element of a completed part.
type partElement struct {
	XMLName xml.Name
	Value   string `xml:",chardata"`
}
