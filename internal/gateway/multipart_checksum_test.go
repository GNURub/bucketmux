package gateway

import (
	"crypto/sha256"
	"fmt"
	"hash/crc32"
	"net/http"
	"strings"
	"testing"
)

// completionFixture stages two parts and returns the completion body builder.
func completionFixture(t *testing.T, handler *Handler) (parts []string, target string, body func(extra ...string) string) {
	t.Helper()
	handler.svc.MinMultipartPartBytes = 1
	mustPut(t, handler, "/images/mp.bin", "original")
	id := startUpload(t, handler, "/images/mp.bin")
	target = "/images/mp.bin?uploadId=" + id
	parts = []string{"first-part-", "second-part"}
	var tags []string
	for i, part := range parts {
		tags = append(tags, mustPut(t, handler, fmt.Sprintf("%s&partNumber=%d", target, i+1), part).Header().Get("ETag"))
	}
	return parts, target, func(extra ...string) string {
		out := "<CompleteMultipartUpload>"
		for i, tag := range tags {
			checksum := ""
			if i < len(extra) {
				checksum = extra[i]
			}
			out += fmt.Sprintf("<Part><PartNumber>%d</PartNumber><ETag>%s</ETag>%s</Part>", i+1, tag, checksum)
		}
		return out + "</CompleteMultipartUpload>"
	}
}

func TestCompleteMultipartVerifiesChecksumsBeforeCommitting(t *testing.T) {
	sha := func(data string) []byte { sum := sha256.Sum256([]byte(data)); return sum[:] }
	crc := func(data string) string { return be32(crc32.ChecksumIEEE([]byte(data))) }
	whole := "first-part-second-part"
	composite := func() string { return b64(sha(string(sha("first-part-")) + string(sha("second-part")))) }
	compositeCRC := func() string {
		one, two := crc32.ChecksumIEEE([]byte("first-part-")), crc32.ChecksumIEEE([]byte("second-part"))
		return crc(string([]byte{byte(one >> 24), byte(one >> 16), byte(one >> 8), byte(one), byte(two >> 24), byte(two >> 16), byte(two >> 8), byte(two)}))
	}
	xml := func(name, value string) string { return "<" + name + ">" + value + "</" + name + ">" }
	tests := []struct {
		name    string
		headers headerMap
		parts   []string
		status  int
		code    string
	}{
		{"wrong full object checksum", headerMap{"X-Amz-Checksum-Crc32": be32(1), "X-Amz-Checksum-Type": "FULL_OBJECT"}, nil, 400, "BadDigest"},
		{"wrong checksum without a type", headerMap{"X-Amz-Checksum-Crc32": be32(1)}, nil, 400, "BadDigest"},
		{"wrong composite checksum", headerMap{"X-Amz-Checksum-Sha256": b64(sha(whole)) + "-2"}, nil, 400, "BadDigest"},
		{"composite with the wrong part count", headerMap{"X-Amz-Checksum-Sha256": composite() + "-3"}, nil, 400, "BadDigest"},
		{"composite declared as full object", headerMap{"X-Amz-Checksum-Crc32": compositeCRC(), "X-Amz-Checksum-Type": "FULL_OBJECT"}, nil, 400, "BadDigest"},
		{"full object declared as composite", headerMap{"X-Amz-Checksum-Crc32": crc(whole), "X-Amz-Checksum-Type": "COMPOSITE"}, nil, 400, "BadDigest"},
		{"full object sha256", headerMap{"X-Amz-Checksum-Sha256": b64(sha(whole)), "X-Amz-Checksum-Type": "FULL_OBJECT"}, nil, 400, "InvalidRequest"},
		{"unknown type", headerMap{"X-Amz-Checksum-Type": "PARTIAL"}, nil, 400, "InvalidRequest"},
		{"two checksums", headerMap{"X-Amz-Checksum-Crc32": crc(whole), "X-Amz-Checksum-Sha1": "x"}, nil, 400, "InvalidRequest"},
		{"unsupported algorithm", headerMap{"X-Amz-Checksum-Sha512": "AAAA"}, nil, 501, "NotImplemented"},
		{"wrong part checksum", nil, []string{xml("ChecksumCRC32", crc("first-part-")), xml("ChecksumCRC32", be32(1))}, 400, "BadDigest"},
		{"unsupported part checksum", nil, []string{xml("ChecksumXXHASH64", "AAAA")}, 501, "NotImplemented"},
		{"wrong object size", headerMap{"X-Amz-Mp-Object-Size": "21"}, nil, 400, "InvalidRequest"},
		{"unreadable object size", headerMap{"X-Amz-Mp-Object-Size": "many"}, nil, 400, "InvalidRequest"},
		{"right full object checksum and size", headerMap{"X-Amz-Checksum-Crc32": crc(whole), "X-Amz-Checksum-Type": "FULL_OBJECT", "X-Amz-Mp-Object-Size": "22"}, nil, 200, ""},
		{"right full object checksum without a type", headerMap{"X-Amz-Checksum-Crc32": crc(whole)}, nil, 200, ""},
		{"right composite with a part count", headerMap{"X-Amz-Checksum-Sha256": composite() + "-2"}, nil, 200, ""},
		{"right composite declared by type", headerMap{"X-Amz-Checksum-Crc32": compositeCRC(), "X-Amz-Checksum-Type": "COMPOSITE"}, nil, 200, ""},
		{"right composite sha256 without a suffix", headerMap{"X-Amz-Checksum-Sha256": composite()}, nil, 200, ""},
		{"right part checksums", nil, []string{xml("ChecksumCRC32", crc("first-part-")), xml("ChecksumSHA256", b64(sha("second-part")))}, 200, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			_, target, body := completionFixture(t, handler)
			response := serve(handler, http.MethodPost, target, body(tt.parts...), tt.headers)
			if tt.status == http.StatusOK {
				expectStatus(t, response, tt.status)
				expectObject(t, handler, "/images/mp.bin", whole)
				return
			}
			expectStatus(t, response, tt.status, "<Code>"+tt.code+"</Code>")
			expectObject(t, handler, "/images/mp.bin", "original")
			// The upload survives, so the client can complete it correctly.
			if listed := serve(handler, http.MethodGet, target, "").Body.String(); strings.Count(listed, "<Part>") != 2 {
				t.Errorf("parts=%s", listed)
			}
		})
	}
}
