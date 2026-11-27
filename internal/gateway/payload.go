package gateway

import (
	"bytes"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// payloadError is a request body that cannot be accepted. It reaches the
// service as a read error, which aborts the write before anything is committed.
type payloadError struct {
	status        int
	code, message string
}

func (e *payloadError) Error() string { return e.code + ": " + e.message }

func invalidRequest(message string) *payloadError {
	return &payloadError{http.StatusBadRequest, "InvalidRequest", message}
}

// Values of x-amz-content-sha256 that are not a digest.
const (
	unsignedPayload                 = "UNSIGNED-PAYLOAD"
	streamingSignedPayload          = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingSignedPayloadTrailer   = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingUnsignedPayloadTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	streamingSigV4APrefix           = "STREAMING-AWS4-ECDSA-"
)

// signingContext is what a header SigV4 signature contributes to verifying the
// body of its request.
type signingContext struct {
	key                    []byte
	date, scope, signature string
}

const checksumHeaderPrefix = "x-amz-checksum-"

// crc64NVMEPolynomial is the CRC-64/NVME polynomial in reversed notation.
const crc64NVMEPolynomial = 0x9a6c9329ac4bc9b5

var (
	crc32cTable    = crc32.MakeTable(crc32.Castagnoli)
	crc64NVMETable = crc64.MakeTable(crc64NVMEPolynomial)
)

var checksumAlgorithms = map[string]func() hash.Hash{
	"crc32":     func() hash.Hash { return crc32.NewIEEE() },
	"crc32c":    func() hash.Hash { return crc32.New(crc32cTable) },
	"crc64nvme": func() hash.Hash { return crc64.New(crc64NVMETable) },
	"sha1":      sha1.New,
	"sha256":    sha256.New,
}

// checksumSettings are x-amz-checksum-* names that configure an operation
// instead of carrying a digest.
var checksumSettings = []string{"algorithm", "mode", "type"}

// integrity holds the digests a request promises for its decoded body.
type integrity struct {
	sha256Hex string
	md5       []byte
	// algorithm is the one flexible checksum of the request, if any. Its value
	// comes from a header or, when trailing is set, from the trailer.
	algorithm string
	value     string
	trailing  bool

	sha256Hash, md5Hash, checksumHash hash.Hash
}

func (i *integrity) setContentMD5(values []string) error {
	if len(values) == 0 {
		return nil
	}
	sum, err := base64.StdEncoding.DecodeString(values[0])
	if len(values) > 1 || err != nil || len(sum) != md5.Size {
		return &payloadError{http.StatusBadRequest, "InvalidDigest", "Content-MD5 is not a valid digest"}
	}
	i.md5, i.md5Hash = sum, md5.New()
	return nil
}

// addChecksum registers the checksum named by an x-amz-checksum-* header or
// trailer name.
func (i *integrity) addChecksum(name, value string, trailing bool) error {
	algorithm, found := strings.CutPrefix(name, checksumHeaderPrefix)
	newHash, known := checksumAlgorithms[algorithm]
	if !found || !known {
		return invalidRequest("unsupported checksum " + name)
	}
	if i.algorithm != "" {
		return invalidRequest("only one x-amz-checksum header or trailer is allowed")
	}
	i.algorithm, i.value, i.trailing, i.checksumHash = algorithm, value, trailing, newHash()
	if !trailing && !validChecksum(value, i.checksumHash.Size()) {
		return invalidRequest("the value of " + name + " is invalid")
	}
	return nil
}

func validChecksum(value string, size int) bool {
	sum, err := base64.StdEncoding.DecodeString(value)
	return err == nil && len(sum) == size
}

func (i *integrity) write(data []byte) {
	for _, digest := range []hash.Hash{i.sha256Hash, i.md5Hash, i.checksumHash} {
		if digest != nil {
			digest.Write(data)
		}
	}
}

func (i *integrity) verify(trailers map[string]string) error {
	if i.sha256Hash != nil && !strings.EqualFold(hex.EncodeToString(i.sha256Hash.Sum(nil)), i.sha256Hex) {
		return &payloadError{http.StatusBadRequest, "XAmzContentSHA256Mismatch", "the body does not match x-amz-content-sha256"}
	}
	if i.md5Hash != nil && !bytes.Equal(i.md5Hash.Sum(nil), i.md5) {
		return &payloadError{http.StatusBadRequest, "BadDigest", "the body does not match Content-MD5"}
	}
	if i.checksumHash == nil {
		return nil
	}
	if i.trailing {
		i.value = trailers[checksumHeaderPrefix+i.algorithm]
	}
	if i.value != base64.StdEncoding.EncodeToString(i.checksumHash.Sum(nil)) {
		return &payloadError{http.StatusBadRequest, "BadDigest", "the body does not match " + checksumHeaderPrefix + i.algorithm}
	}
	return nil
}

// payloadReader yields the decoded body of a request and returns io.EOF only if
// every promised digest matches. Consumers must read to io.EOF before acting.
type payloadReader struct {
	source   io.ReadCloser
	decoder  *chunkDecoder
	checks   integrity
	err      error
	verified bool
}

func (p *payloadReader) Read(buffer []byte) (int, error) {
	if p.err != nil {
		return 0, p.err
	}
	var n int
	var err error
	if p.decoder != nil {
		n, err = p.decoder.Read(buffer)
	} else {
		n, err = p.source.Read(buffer)
	}
	p.checks.write(buffer[:n])
	switch {
	case errors.Is(err, io.EOF):
		var trailers map[string]string
		if p.decoder != nil {
			trailers = p.decoder.trailers
		}
		if p.err = p.checks.verify(trailers); p.err == nil {
			p.err, p.verified = io.EOF, true
		}
	case errors.Is(err, io.ErrUnexpectedEOF):
		p.err = streamError(err)
	default:
		p.err = err
	}
	return n, p.err
}

func (p *payloadReader) Close() error { return p.source.Close() }

// echoChecksum reports the verified checksum back, as S3 does.
func (p *payloadReader) echoChecksum(header http.Header) {
	if p.verified && p.checks.algorithm != "" {
		header.Set(checksumHeaderPrefix+p.checks.algorithm, p.checks.value)
	}
}

type payloadOptions struct {
	// objectData marks a body that is stored as an object or part.
	objectData bool
	// assembledChecksum marks operations whose x-amz-checksum-* headers
	// describe the resulting object rather than the request body.
	assembledChecksum bool
}

// preparePayload replaces the request body with its decoded, verifying form.
// For aws-chunked bodies r.ContentLength becomes the decoded length, so that
// size limits and placement never see the framing.
func preparePayload(r *http.Request, principal Principal, options payloadOptions) (*payloadReader, error) {
	payload := &payloadReader{source: r.Body}
	declared := r.Header.Get(payloadHashHeader)
	signing := principal.signing
	if signing != nil && declared == "" {
		// The signature was computed over the digest of an empty body.
		declared = emptyPayloadHash
	}
	var format *chunkFormat
	switch declared {
	case "", unsignedPayload:
	case streamingSignedPayload, streamingSignedPayloadTrailer:
		if signing == nil {
			return nil, invalidRequest("signed streaming payloads require SigV4 header authentication")
		}
		format = &chunkFormat{
			signer:  &chunkSigner{key: signing.key, date: signing.date, scope: signing.scope, previous: signing.signature},
			trailer: declared == streamingSignedPayloadTrailer,
		}
	case streamingUnsignedPayloadTrailer:
		format = &chunkFormat{trailer: true}
	default:
		if strings.HasPrefix(declared, streamingSigV4APrefix) {
			return nil, &payloadError{http.StatusNotImplemented, "NotImplemented", "SigV4A payload signing is not supported"}
		}
		if digest, err := hex.DecodeString(declared); err != nil || len(digest) != sha256.Size {
			return nil, &payloadError{http.StatusBadRequest, "InvalidArgument", "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, a supported streaming type or a SHA-256 digest"}
		}
		payload.checks.sha256Hex, payload.checks.sha256Hash = declared, sha256.New()
	}
	if format == nil && options.objectData && hasAWSChunkedEncoding(r.Header) {
		// Storing the framing as data would silently corrupt the object.
		return nil, invalidRequest("aws-chunked content requires a streaming x-amz-content-sha256")
	}
	if err := payload.checks.setContentMD5(r.Header.Values("Content-MD5")); err != nil {
		return nil, err
	}
	if !options.assembledChecksum {
		if err := addHeaderChecksums(&payload.checks, r.Header); err != nil {
			return nil, err
		}
	}
	var trailers []string
	for _, list := range r.Header.Values("X-Amz-Trailer") {
		for _, name := range strings.Split(list, ",") {
			trailers = append(trailers, strings.ToLower(strings.TrimSpace(name)))
		}
	}
	if len(trailers) > 0 && (format == nil || !format.trailer) {
		return nil, invalidRequest("x-amz-trailer requires a streaming payload type with a trailer")
	}
	for _, name := range trailers {
		if err := payload.checks.addChecksum(name, "", true); err != nil {
			return nil, err
		}
	}
	if !options.assembledChecksum {
		if err := requireAnnouncedChecksum(r.Header, payload.checks.algorithm); err != nil {
			return nil, err
		}
	}
	if format != nil {
		length, err := decodedContentLength(r.Header)
		if err != nil {
			return nil, err
		}
		format.decodedLength, format.declaredTrailers = length, trailers
		payload.decoder = newChunkDecoder(r.Body, *format)
		r.ContentLength = length
	}
	r.Body = payload
	return payload, nil
}

// isChecksumName reports an x-amz-checksum-* name that carries a digest.
func isChecksumName(lower string) bool {
	setting, found := strings.CutPrefix(lower, checksumHeaderPrefix)
	return found && !slices.Contains(checksumSettings, setting)
}

// addFieldChecksums registers the checksum fields of a POST form, whose names
// are already lower case.
func addFieldChecksums(checks *integrity, fields map[string]string) error {
	for name, value := range fields {
		if !isChecksumName(name) {
			continue
		}
		if err := checks.addChecksum(name, value, false); err != nil {
			return err
		}
	}
	return nil
}

func addHeaderChecksums(checks *integrity, header http.Header) error {
	for name, values := range header {
		lower := strings.ToLower(name)
		if !isChecksumName(lower) {
			continue
		}
		if len(values) != 1 {
			return invalidRequest(lower + " must not be repeated")
		}
		if err := checks.addChecksum(lower, values[0], false); err != nil {
			return err
		}
	}
	return nil
}

// requireAnnouncedChecksum holds a client to x-amz-sdk-checksum-algorithm:
// otherwise a checksum lost on the way would go unnoticed.
func requireAnnouncedChecksum(header http.Header, algorithm string) error {
	announced := header.Get("X-Amz-Sdk-Checksum-Algorithm")
	if announced != "" && !strings.EqualFold(announced, algorithm) {
		return invalidRequest("x-amz-sdk-checksum-algorithm has no matching checksum header or trailer")
	}
	return nil
}

func decodedContentLength(header http.Header) (int64, error) {
	raw := header.Get("X-Amz-Decoded-Content-Length")
	if raw == "" {
		return 0, &payloadError{http.StatusLengthRequired, "MissingContentLength", "x-amz-decoded-content-length is required for streaming payloads"}
	}
	length, err := strconv.ParseUint(raw, 10, 63)
	if err != nil {
		return 0, &payloadError{http.StatusBadRequest, "InvalidArgument", "x-amz-decoded-content-length must be a non-negative integer"}
	}
	return int64(length), nil
}

func hasAWSChunkedEncoding(header http.Header) bool {
	for _, list := range header.Values("Content-Encoding") {
		for _, encoding := range strings.Split(list, ",") {
			if strings.EqualFold(strings.TrimSpace(encoding), "aws-chunked") {
				return true
			}
		}
	}
	return false
}

// maxBufferedBodyBytes bounds the body of operations that do not store data.
// Handlers apply their own, tighter limits.
const maxBufferedBodyBytes = maxCompleteMultipartBodyBytes

// bufferPayload reads and verifies a whole small body. It is needed because XML
// and JSON decoders stop at the end of the document, before verification.
func bufferPayload(r *http.Request) error {
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBufferedBodyBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxBufferedBodyBytes {
		return &payloadError{http.StatusBadRequest, "MalformedXML", "the request body is too large"}
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	return nil
}
