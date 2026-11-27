package gateway

import (
	"bufio"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestAWSChunkChainMatchesPublishedSignatures(t *testing.T) {
	chain := &chunkChain{key: deriveSigningKey(awsExampleSecretKey, "20130524", "us-east-1", "s3"), date: awsExampleDate, scope: awsExampleScope, previous: awsExampleSeed}
	for _, step := range []struct{ data, want string }{
		{strings.Repeat("a", 65536), awsExampleChunk1},
		{strings.Repeat("a", 1024), awsExampleChunk2},
		{"", awsExampleFinal},
	} {
		chain.chunk(step.data)
		if chain.previous != step.want {
			t.Fatalf("chunk of %d bytes signature=%s, want %s", len(step.data), chain.previous, step.want)
		}
	}
	if got := chain.trailer("first:1st", "second:2nd", "third:3rd"); got != awsExampleTrailer {
		t.Fatalf("trailer signature=%s, want %s", got, awsExampleTrailer)
	}
}

func awsExampleRequest(body string) *http.Request {
	request := httptest.NewRequest(http.MethodPut, "http://s3.amazonaws.com/examplebucket/chunkObject.txt", strings.NewReader(body))
	for name, value := range map[string]string{
		"Content-Encoding":             "aws-chunked",
		"Content-Length":               "66824",
		"X-Amz-Content-Sha256":         streamingSigned,
		"X-Amz-Date":                   awsExampleDate,
		"X-Amz-Decoded-Content-Length": "66560",
		"X-Amz-Storage-Class":          "REDUCED_REDUNDANCY",
		"Authorization":                "AWS4-HMAC-SHA256 Credential=" + awsExampleAccessKey + "/" + awsExampleScope + ", SignedHeaders=content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class, Signature=" + awsExampleSeed,
	} {
		request.Header.Set(name, value)
	}
	return request
}

func TestAWSPublishedChunkedUploadExample(t *testing.T) {
	handler := newSafetyHandler(t)
	handler.auth.accessKey, handler.auth.secretKey = awsExampleAccessKey, awsExampleSecretKey
	handler.auth.now = func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) }
	body := "10000;chunk-signature=" + awsExampleChunk1 + "\r\n" + strings.Repeat("a", 65536) + "\r\n" +
		"400;chunk-signature=" + awsExampleChunk2 + "\r\n" + strings.Repeat("a", 1024) + "\r\n" +
		"0;chunk-signature=" + awsExampleFinal + "\r\n\r\n"
	if len(body) != 66824 {
		t.Fatalf("wire length=%d, the published example is 66824", len(body))
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, awsExampleRequest(body))
	expectStatus(t, response, http.StatusOK)

	reader, object, err := handler.svc.GetObject(t.Context(), "examplebucket", "chunkObject.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	stored, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(stored) != strings.Repeat("a", 66560) || object.Size != 66560 {
		t.Fatalf("stored %d bytes (indexed %d), want 66560 decoded bytes; prefix %.60q", len(stored), object.Size, stored)
	}

	t.Run("tampered data", func(t *testing.T) {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, awsExampleRequest(strings.Replace(body, "aaaa", "aaab", 1)))
		expectStatus(t, response, http.StatusForbidden, "SignatureDoesNotMatch")
	})
}

func b64(sum []byte) string { return base64.StdEncoding.EncodeToString(sum) }

func be32(value uint32) string { return b64(binary.BigEndian.AppendUint32(nil, value)) }

func sum256(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// Published check values of each algorithm for the input "123456789". The
// CRC64NVME one is KNOWN_CRC64NVME_TEST_VECTOR of awslabs/aws-checksums.
const checkInput = "123456789"

var publishedChecksums = map[string]string{
	"crc32":     be32(0xCBF43926),
	"crc32c":    be32(0xE3069283),
	"crc64nvme": b64(binary.BigEndian.AppendUint64(nil, 0xAE8B14860A799888)),
	"sha1":      fromHex("f7c3bc1d808e04732adf679965ccc34ca7ae3441"),
	"sha256":    fromHex("15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225"),
}

func fromHex(digest string) string {
	sum, err := hex.DecodeString(digest)
	if err != nil {
		panic(err)
	}
	return b64(sum)
}

func TestPublishedChecksumVectorsAreSelfConsistent(t *testing.T) {
	one, two := sha1.Sum([]byte(checkInput)), sha256.Sum256([]byte(checkInput))
	if publishedChecksums["sha1"] != b64(one[:]) || publishedChecksums["sha256"] != b64(two[:]) {
		t.Fatalf("sha1=%s sha256=%s", b64(one[:]), b64(two[:]))
	}
}

type uploadCase struct {
	name        string
	payloadHash string
	headers     headerMap
	body        func(*chunkChain) string
	status      int
	code        string
}

func literal(body string) func(*chunkChain) string { return func(*chunkChain) string { return body } }

func signedChunks(trailers []string, chunks ...string) func(*chunkChain) string {
	return func(c *chunkChain) string { return c.body(chunks, trailers...) }
}

func mutated(base func(*chunkChain) string, mutate func(string) string) func(*chunkChain) string {
	return func(c *chunkChain) string { return mutate(base(c)) }
}

func chunkedHeaders(decoded int, extra ...string) headerMap {
	headers := headerMap{"Content-Encoding": "aws-chunked", "X-Amz-Decoded-Content-Length": strconv.Itoa(decoded)}
	for i := 0; i+1 < len(extra); i += 2 {
		headers[extra[i]] = extra[i+1]
	}
	return headers
}

// rejectedUploads all carry the new content "REPLACED!" (9 bytes) or a broken
// form of it, and none of them may change anything.
func rejectedUploads() []uploadCase {
	const content = "REPLACED!"
	signed := signedChunks(nil, "REPLA", "CED!")
	wrongCRC := "x-amz-checksum-crc32:" + be32(1)
	cases := []uploadCase{
		{name: "payload hash mismatch", payloadHash: sum256("something else"), body: literal(content), status: 400, code: "XAmzContentSHA256Mismatch"},
		{name: "payload hash omitted but body signed as empty", body: literal(content), status: 400, code: "XAmzContentSHA256Mismatch"},
		{name: "payload hash garbage", payloadHash: "not-a-digest", body: literal(content), status: 400, code: "InvalidArgument"},
		{name: "sigv4a streaming", payloadHash: "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD", headers: chunkedHeaders(9), body: signed, status: 501, code: "NotImplemented"},
		{name: "sigv4a streaming trailer", payloadHash: "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER", headers: chunkedHeaders(9), body: signed, status: 501, code: "NotImplemented"},
		{name: "aws-chunked without streaming payload type", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"Content-Encoding": "aws-chunked"}, body: signed, status: 400, code: "InvalidRequest"},
		{name: "wrong content md5", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"Content-MD5": "kAFQmDzST7DWlj99KOF/cg=="}, body: literal(content), status: 400, code: "BadDigest"},
		{name: "malformed content md5", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"Content-MD5": "nope"}, body: literal(content), status: 400, code: "InvalidDigest"},
		{name: "empty content md5", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"Content-MD5": ""}, body: literal(content), status: 400, code: "InvalidDigest"},
		{name: "unknown checksum algorithm", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Checksum-Md4": "AAAAAA=="}, body: literal(content), status: 400, code: "InvalidRequest"},
		{name: "unknown sdk checksum algorithm", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Sdk-Checksum-Algorithm": "MD4"}, body: literal(content), status: 400, code: "InvalidRequest"},
		{name: "announced sdk checksum missing", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Sdk-Checksum-Algorithm": "CRC32"}, body: literal(content), status: 400, code: "InvalidRequest"},
		{name: "badly encoded checksum", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Checksum-Crc32": "AAAAAAAAAAA="}, body: literal(content), status: 400, code: "InvalidRequest"},
		{name: "two checksum headers", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Checksum-Crc32": be32(1), "X-Amz-Checksum-Crc32c": be32(1)}, body: literal(content), status: 400, code: "InvalidRequest"},
		{name: "trailer announced on a plain body", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Trailer": "x-amz-checksum-crc32"}, body: literal(content), status: 400, code: "InvalidRequest"},

		{name: "missing decoded length", payloadHash: streamingSigned, headers: headerMap{"Content-Encoding": "aws-chunked"}, body: signed, status: 411, code: "MissingContentLength"},
		{name: "negative decoded length", payloadHash: streamingSigned, headers: chunkedHeaders(-1), body: signed, status: 400, code: "InvalidArgument"},
		{name: "decoded length over the limit", payloadHash: streamingSigned, headers: chunkedHeaders(1 << 62), body: signed, status: 413, code: "EntityTooLarge"},
		{name: "more data than declared", payloadHash: streamingSigned, headers: chunkedHeaders(8), body: signed, status: 400, code: "IncompleteBody"},
		{name: "less data than declared", payloadHash: streamingSigned, headers: chunkedHeaders(10), body: signed, status: 400, code: "IncompleteBody"},
		{name: "wrong chunk data", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: mutated(signed, func(s string) string { return strings.Replace(s, "CED!", "CEDx", 1) }), status: 403, code: "SignatureDoesNotMatch"},
		{name: "wrong final signature", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: mutated(signed, func(s string) string {
			i := strings.LastIndex(s, "chunk-signature=") + len("chunk-signature=")
			return s[:i] + strings.Repeat("0", 64) + s[i+64:]
		}), status: 403, code: "SignatureDoesNotMatch"},
		{name: "reordered chunks", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: func(c *chunkChain) string {
			first, second, last := c.chunk("REPLA"), c.chunk("CED!"), c.chunk("")
			return second + first + last + "\r\n"
		}, status: 403, code: "SignatureDoesNotMatch"},
		{name: "chunk without signature", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: literal(unsignedBody([]string{content})), status: 400, code: "InvalidRequest"},
		{name: "missing final chunk", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: func(c *chunkChain) string { return c.chunk(content) }, status: 400, code: "IncompleteBody"},
		{name: "truncated inside data", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: mutated(signed, func(s string) string { return s[:strings.Index(s, "REPLA")+3] }), status: 400, code: "IncompleteBody"},
		{name: "missing terminating line", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: mutated(signed, func(s string) string { return strings.TrimSuffix(s, "\r\n") }), status: 400, code: "IncompleteBody"},
		{name: "extra data after the stream", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: mutated(signed, func(s string) string { return s + "x" }), status: 400, code: "InvalidRequest"},
		{name: "raw body labelled as streaming", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: literal(content), status: 400},
		{name: "data longer than chunk size", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: literal("9\r\nREPLACED!!\r\n0\r\nx-amz-checksum-crc32:" + be32(1) + "\r\n\r\n"), status: 400, code: "InvalidRequest"},
		{name: "signed chunk size", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9), body: literal("+9\r\nREPLACED!\r\n0\r\n\r\n"), status: 400, code: "InvalidRequest"},
		{name: "huge chunk size", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9), body: literal("ffffffffffffffff\r\nREPLACED!\r\n0\r\n\r\n"), status: 400},
		{name: "oversized chunk header", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9), body: literal(strings.Repeat("0", 1<<16) + "9\r\nREPLACED!\r\n0\r\n\r\n"), status: 400, code: "InvalidRequest"},

		{name: "wrong trailer signature", payloadHash: streamingSignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: mutated(signedChunks([]string{wrongCRC}, content), func(s string) string {
			i := strings.Index(s, "x-amz-trailer-signature:") + len("x-amz-trailer-signature:")
			return s[:i] + strings.Repeat("0", 64) + s[i+64:]
		}), status: 403, code: "SignatureDoesNotMatch"},
		{name: "missing trailer signature", payloadHash: streamingSignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: func(c *chunkChain) string {
			return c.chunk(content) + c.chunk("") + wrongCRC + "\r\n\r\n"
		}, status: 400, code: "MalformedTrailerError"},
		{name: "signed trailer checksum mismatch", payloadHash: streamingSignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: signedChunks([]string{wrongCRC}, content), status: 400, code: "BadDigest"},
		{name: "unsigned trailer checksum mismatch", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: literal(unsignedBody([]string{content}, wrongCRC)), status: 400, code: "BadDigest"},
		{name: "declared trailer never arrives", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-checksum-crc32"), body: literal(unsignedBody([]string{content})), status: 400, code: "MalformedTrailerError"},
		{name: "undeclared trailer", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9), body: literal(unsignedBody([]string{content}, wrongCRC)), status: 400, code: "MalformedTrailerError"},
		{name: "unknown trailer", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", "x-amz-meta-owner"), body: literal(unsignedBody([]string{content}, "x-amz-meta-owner:me")), status: 400, code: "InvalidRequest"},
	}
	for algorithm := range publishedChecksums {
		cases = append(cases, uploadCase{name: "wrong " + algorithm + " header", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"X-Amz-Checksum-" + algorithm: wrongDigest(algorithm)}, body: literal(content), status: 400, code: "BadDigest"})
	}
	return cases
}

// wrongDigest is well formed for the algorithm but matches no test content.
func wrongDigest(algorithm string) string {
	sizes := map[string]int{"crc32": 4, "crc32c": 4, "crc64nvme": 8, "sha1": 20, "sha256": 32}
	return b64(make([]byte, sizes[algorithm]))
}

func TestRejectedUploadNeverReplacesObject(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "original")
	etag := serve(handler, http.MethodHead, "/images/keep.txt", "").Header().Get("ETag")
	usage := providerBytes(t, handler)
	for _, tt := range rejectedUploads() {
		t.Run(tt.name, func(t *testing.T) {
			for _, target := range []string{"/images/keep.txt", "/images/fresh.txt"} {
				request, chain := signedRequest(t, handler, http.MethodPut, target, tt.payloadHash, tt.headers)
				response := sendBody(handler, request, tt.body(chain))
				expectStatus(t, response, tt.status, tt.code)
			}
			expectObject(t, handler, "/images/keep.txt", "original")
			if got := serve(handler, http.MethodHead, "/images/keep.txt", "").Header().Get("ETag"); got != etag {
				t.Fatalf("ETag=%s, want %s", got, etag)
			}
			if objectExists(t, handler, "images", "fresh.txt") {
				t.Fatal("a rejected upload created an object")
			}
			if got := providerBytes(t, handler); got != usage {
				t.Fatalf("provider usage %s, want %s", got, usage)
			}
			if files := leftovers(t, handler); len(files) > 0 {
				t.Fatalf("temporary files left behind: %v", files)
			}
		})
	}
}

func TestRejectedUploadPartNeverReplacesPart(t *testing.T) {
	handler := newSafetyHandler(t)
	uploadID := startUpload(t, handler, "/images/multi.bin")
	partURL := "/images/multi.bin?partNumber=1&uploadId=" + uploadID
	etag := mustPut(t, handler, partURL, "original").Header().Get("ETag")
	usage := providerBytes(t, handler)
	files := len(leftovers(t, handler))
	for _, tt := range rejectedUploads() {
		t.Run(tt.name, func(t *testing.T) {
			request, chain := signedRequest(t, handler, http.MethodPut, partURL, tt.payloadHash, tt.headers)
			expectStatus(t, sendBody(handler, request, tt.body(chain)), tt.status, tt.code)
			parts, err := handler.svc.ListMultipartParts(t.Context(), "images", "multi.bin", uploadID)
			if err != nil || len(parts) != 1 || parts[0].ETag != etag {
				t.Fatalf("parts=%+v err=%v, want the original part %s", parts, err, etag)
			}
			if got := leftovers(t, handler); len(got) != files {
				t.Fatalf("staged files=%v, want %d", got, files)
			}
			if got := providerBytes(t, handler); got != usage {
				t.Fatalf("provider usage %s, want %s", got, usage)
			}
		})
	}
	complete := "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + etag + "</ETag></Part></CompleteMultipartUpload>"
	expectStatus(t, serve(handler, http.MethodPost, "/images/multi.bin?uploadId="+uploadID, complete), http.StatusOK)
	expectObject(t, handler, "/images/multi.bin", "original")
}

func acceptedUploads() []uploadCase {
	const content = checkInput
	md5sum := md5.Sum([]byte(content))
	cases := []uploadCase{
		{name: "signed payload hash", payloadHash: sum256(content), body: literal(content)},
		{name: "uppercase payload hash", payloadHash: strings.ToUpper(sum256(content)), body: literal(content)},
		{name: "unsigned payload", payloadHash: "UNSIGNED-PAYLOAD", body: literal(content)},
		{name: "content md5", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{"Content-MD5": b64(md5sum[:])}, body: literal(content)},
		{name: "signed streaming", payloadHash: streamingSigned, headers: chunkedHeaders(9), body: signedChunks(nil, "12345", "6789")},
		{name: "signed streaming with content md5", payloadHash: streamingSigned, headers: chunkedHeaders(9, "Content-MD5", b64(md5sum[:])), body: signedChunks(nil, content)},
		{name: "signed streaming with checksum header", payloadHash: streamingSigned, headers: chunkedHeaders(9, "X-Amz-Checksum-Crc32", publishedChecksums["crc32"]), body: signedChunks(nil, content)},
		{name: "unsigned streaming without trailer", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9), body: literal(unsignedBody([]string{content}))},
		{name: "content encoding also gzip", payloadHash: streamingSigned, headers: chunkedHeaders(9, "Content-Encoding", "aws-chunked,gzip"), body: signedChunks(nil, content)},
	}
	for algorithm, value := range publishedChecksums {
		header := "x-amz-checksum-" + algorithm
		cases = append(cases,
			uploadCase{name: algorithm + " header", payloadHash: "UNSIGNED-PAYLOAD", headers: headerMap{header: value, "X-Amz-Sdk-Checksum-Algorithm": strings.ToUpper(algorithm)}, body: literal(content)},
			uploadCase{name: algorithm + " signed trailer", payloadHash: streamingSignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", header, "X-Amz-Sdk-Checksum-Algorithm", strings.ToUpper(algorithm)), body: signedChunks([]string{header + ":" + value}, "1234", "56789")},
			uploadCase{name: algorithm + " unsigned trailer", payloadHash: streamingUnsignedTrailer, headers: chunkedHeaders(9, "X-Amz-Trailer", header), body: literal(unsignedBody([]string{"1234", "56789"}, header+":"+value))},
		)
	}
	return cases
}

func TestVerifiedUploadsStoreDecodedBytes(t *testing.T) {
	handler := newSafetyHandler(t)
	for i, tt := range acceptedUploads() {
		t.Run(tt.name, func(t *testing.T) {
			target := fmt.Sprintf("/images/ok-%d.txt", i)
			uploadID := startUpload(t, handler, target)
			for _, put := range []string{target, target + "?partNumber=1&uploadId=" + uploadID} {
				request, chain := signedRequest(t, handler, http.MethodPut, put, tt.payloadHash, tt.headers)
				response := sendBody(handler, request, tt.body(chain))
				expectStatus(t, response, http.StatusOK)
				for algorithm, value := range publishedChecksums {
					sent := strings.Contains(tt.name, algorithm+" ") || (algorithm == "crc32" && tt.name == "signed streaming with checksum header")
					got := response.Header().Get("X-Amz-Checksum-" + algorithm)
					if sent && got != value || !sent && got != "" {
						t.Fatalf("response checksum %s=%q, want echo=%v of %q", algorithm, got, sent, value)
					}
				}
			}
			expectObject(t, handler, target, checkInput)
			head := serve(handler, http.MethodHead, target, "")
			if head.Header().Get("Content-Length") != "9" || strings.Contains(head.Header().Get("Content-Encoding"), "aws-chunked") {
				t.Fatalf("HEAD headers=%v", head.Header())
			}
			parts, err := handler.svc.ListMultipartParts(t.Context(), "images", strings.TrimPrefix(target, "/images/"), uploadID)
			if err != nil || len(parts) != 1 || parts[0].Size != 9 || parts[0].ChecksumSHA256 != sum256(checkInput) {
				t.Fatalf("parts=%+v err=%v", parts, err)
			}
		})
	}
}

// Quota and size limits apply to the decoded length: the test provider holds
// 1 MiB and the framing of this upload is larger than the remaining space.
func TestChunkedUploadLimitsUseDecodedLength(t *testing.T) {
	handler := newSafetyHandler(t)
	const size = 4096
	handler.svc.Config.Server.MaxUploadBytes = size
	handler.svc.Config.Server.MaxMultipartPartBytes = size
	chunks := make([]string, 64)
	for i := range chunks {
		chunks[i] = strings.Repeat("a", size/64)
	}
	uploadID := startUpload(t, handler, "/images/limit.bin")
	for _, target := range []string{"/images/limit.bin", "/images/limit.bin?partNumber=1&uploadId=" + uploadID} {
		request, chain := signedRequest(t, handler, http.MethodPut, target, streamingSigned, chunkedHeaders(size))
		body := chain.body(chunks)
		if len(body) <= 2*size {
			t.Fatalf("framed body is only %d bytes", len(body))
		}
		clone := httptest.NewRequest(http.MethodPut, target, strings.NewReader(body))
		clone.Header = request.Header
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, clone)
		expectStatus(t, response, http.StatusOK)
	}
	if got := providerBytes(t, handler); got != "used=4096 reserved=0 monthly=4096" {
		t.Fatalf("provider usage=%s", got)
	}
}

func TestStreamingPayloadRequiresHeaderSignature(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "original")
	chain := &chunkChain{key: deriveSigningKey("sk", "20260101", "auto", "s3"), date: "20260101T000000Z", scope: "20260101/auto/s3/aws4_request", previous: strings.Repeat("0", 64)}
	for _, payloadType := range []string{streamingSigned, streamingSignedTrailer} {
		t.Run("custom headers "+payloadType, func(t *testing.T) {
			headers := chunkedHeaders(9, "X-Amz-Content-Sha256", payloadType)
			expectStatus(t, serve(handler, http.MethodPut, "/images/keep.txt", chain.body([]string{"REPLACED!"}), headers), http.StatusBadRequest, "InvalidRequest")
		})
		t.Run("presigned "+payloadType, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPut, presignForTest(t, handler.auth, http.MethodPut, "http://bucketmux.local/images/keep.txt"), strings.NewReader(chain.body([]string{"REPLACED!"})))
			request.Header.Set("X-Amz-Content-Sha256", payloadType)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			expectStatus(t, response, http.StatusBadRequest, "InvalidRequest")
		})
	}
	expectObject(t, handler, "/images/keep.txt", "original")
	t.Run("custom headers may use unsigned streaming", func(t *testing.T) {
		headers := chunkedHeaders(9, "X-Amz-Content-Sha256", streamingUnsignedTrailer)
		expectStatus(t, serve(handler, http.MethodPut, "/images/unsigned.txt", unsignedBody([]string{checkInput}), headers), http.StatusOK)
		expectObject(t, handler, "/images/unsigned.txt", checkInput)
	})
	t.Run("plain presigned upload", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPut, presignForTest(t, handler.auth, http.MethodPut, "http://bucketmux.local/images/signed-url.txt"), strings.NewReader("hello"))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		expectStatus(t, response, http.StatusOK)
		expectObject(t, handler, "/images/signed-url.txt", "hello")
	})
}

// Every operation that reads a body verifies it before acting, even though XML
// decoding alone would stop before the end of the body.
func TestBodyOperationsVerifyPayload(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "original")
	uploadID := startUpload(t, handler, "/images/multi.bin")
	etag := mustPut(t, handler, "/images/multi.bin?partNumber=1&uploadId="+uploadID, "part").Header().Get("ETag")
	operations := []struct{ name, method, target, body string }{
		{"delete objects", http.MethodPost, "/images?delete", "<Delete><Object><Key>keep.txt</Key></Object></Delete>"},
		{"complete multipart", http.MethodPost, "/images/multi.bin?uploadId=" + uploadID, "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + etag + "</ETag></Part></CompleteMultipartUpload>"},
		{"put tagging", http.MethodPut, "/images/keep.txt?tagging", "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>"},
		{"put versioning", http.MethodPut, "/images?versioning", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"},
		{"put object lock", http.MethodPut, "/images?object-lock", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"},
		{"put notification", http.MethodPut, "/images?notification", "<NotificationConfiguration></NotificationConfiguration>"},
		{"put retention", http.MethodPut, "/images/keep.txt?retention", "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2099-01-01T00:00:00Z</RetainUntilDate></Retention>"},
		{"put legal hold", http.MethodPut, "/images/keep.txt?legal-hold", "<LegalHold><Status>ON</Status></LegalHold>"},
		{"create bucket", http.MethodPut, "/other", "<CreateBucketConfiguration></CreateBucketConfiguration>"},
		{"delete object", http.MethodDelete, "/images/keep.txt", "unexpected"},
		{"abort multipart", http.MethodDelete, "/images/multi.bin?uploadId=" + uploadID, "unexpected"},
	}
	for _, op := range operations {
		failures := []struct {
			name, payloadHash, body, code string
			headers                       headerMap
		}{
			{"hash", sum256("other"), op.body, "XAmzContentSHA256Mismatch", nil},
			{"bytes after the document", sum256(op.body), op.body + " ", "XAmzContentSHA256Mismatch", nil},
			{"md5", "UNSIGNED-PAYLOAD", op.body, "BadDigest", headerMap{"Content-MD5": "kAFQmDzST7DWlj99KOF/cg=="}},
		}
		failures = append(failures, struct {
			name, payloadHash, body, code string
			headers                       headerMap
		}{"checksum", "UNSIGNED-PAYLOAD", op.body, "BadDigest", headerMap{"X-Amz-Checksum-Crc32": be32(1)}})
		for _, failure := range failures {
			t.Run(op.name+" "+failure.name, func(t *testing.T) {
				request, _ := signedRequest(t, handler, op.method, op.target, failure.payloadHash, failure.headers)
				expectStatus(t, sendBody(handler, request, failure.body), http.StatusBadRequest, failure.code)
			})
		}
	}
	expectObject(t, handler, "/images/keep.txt", "original")
	if tags := serve(handler, http.MethodGet, "/images/keep.txt?tagging", "").Body.String(); strings.Contains(tags, "<Key>a</Key>") {
		t.Fatalf("tags were applied: %s", tags)
	}
	bucket, err := handler.svc.Store.GetBucket(t.Context(), "images")
	if err != nil || bucket.VersioningEnabled || bucket.ObjectLockEnabled {
		t.Fatalf("bucket settings changed: %+v err=%v", bucket, err)
	}
	if _, err := handler.svc.Store.GetBucket(t.Context(), "other"); err == nil {
		t.Fatal("bucket was created")
	}
	if parts, err := handler.svc.ListMultipartParts(t.Context(), "images", "multi.bin", uploadID); err != nil || len(parts) != 1 {
		t.Fatalf("multipart upload changed: %+v %v", parts, err)
	}
	t.Run("matching hash and checksum are accepted", func(t *testing.T) {
		for _, index := range []int{2, 1, 0} {
			op := operations[index]
			request, _ := signedRequest(t, handler, op.method, op.target, sum256(op.body), nil)
			expectStatus(t, sendBody(handler, request, op.body), http.StatusOK)
		}
	})
	t.Run("complete accepts the whole object checksum header", func(t *testing.T) {
		id := startUpload(t, handler, "/images/whole.bin")
		tag := mustPut(t, handler, "/images/whole.bin?partNumber=1&uploadId="+id, "part").Header().Get("ETag")
		body := "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + tag + "</ETag></Part></CompleteMultipartUpload>"
		request, _ := signedRequest(t, handler, http.MethodPost, "/images/whole.bin?uploadId="+id, sum256(body), headerMap{"X-Amz-Checksum-Crc32": be32(crc32.ChecksumIEEE([]byte("part"))), "X-Amz-Checksum-Type": "FULL_OBJECT"})
		expectStatus(t, sendBody(handler, request, body), http.StatusOK)
	})
}

func TestCopyVerifiesDeclaredPayload(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/source.txt", "source")
	mustPut(t, handler, "/images/keep.txt", "original")
	headers := headerMap{"X-Amz-Copy-Source": "/images/source.txt"}
	request, _ := signedRequest(t, handler, http.MethodPut, "/images/keep.txt", sum256("other"), headers)
	expectStatus(t, sendBody(handler, request, ""), http.StatusBadRequest, "XAmzContentSHA256Mismatch")
	expectObject(t, handler, "/images/keep.txt", "original")
	request, _ = signedRequest(t, handler, http.MethodPut, "/images/keep.txt", emptyPayloadHash, headers)
	expectStatus(t, sendBody(handler, request, ""), http.StatusOK)
	expectObject(t, handler, "/images/keep.txt", "source")
}

// A connection that ends before the announced length must not commit.
func TestTruncatedConnectionNeverReplacesObject(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "original")
	server := httptest.NewServer(handler)
	defer server.Close()
	connection, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	if _, err := fmt.Fprint(connection, "PUT /images/keep.txt HTTP/1.1\r\nHost: x\r\nX-S3LS-Access-Key: ak\r\nX-S3LS-Secret-Key: sk\r\nContent-Length: 100\r\n\r\nshort"); err != nil {
		t.Fatal(err)
	}
	if err := connection.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "IncompleteBody") {
		t.Fatalf("status=%d body=%s", response.StatusCode, body)
	}
	expectObject(t, handler, "/images/keep.txt", "original")
	if files := leftovers(t, handler); len(files) > 0 {
		t.Fatalf("temporary files left behind: %v", files)
	}
}

func TestUppyHelpersVerifySignedPayload(t *testing.T) {
	handler := newSafetyHandler(t)
	uppy := NewUppyHandler(handler.svc)
	const body = `{"bucket":"images","key":"a.txt"}`
	request, _ := signedRequest(t, handler, http.MethodPost, "/uppy/s3/multipart/create", sum256("other"), nil)
	response := sendBody(uppy, request, body)
	expectStatus(t, response, http.StatusBadRequest)
	request, _ = signedRequest(t, handler, http.MethodPost, "/uppy/s3/multipart/create", sum256(body), nil)
	expectStatus(t, sendBody(uppy, request, body), http.StatusOK)
}

func TestPostUploadVerifiesChecksumFields(t *testing.T) {
	sum := sha256.Sum256([]byte("posted")) // the file part sent by postUpload
	for name, tt := range map[string]struct {
		field, value string
		status       int
	}{
		"matching checksum": {"x-amz-checksum-sha256", b64(sum[:]), http.StatusNoContent},
		"wrong checksum":    {"x-amz-checksum-sha256", wrongDigest("sha256"), http.StatusBadRequest},
		"unknown algorithm": {"x-amz-checksum-md4", "AAAAAA==", http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			upload := postUpload{accessKey: "ak", secretKey: "sk",
				conditions: []any{map[string]string{"bucket": "images"}, map[string]string{"key": "a.txt"}, map[string]string{tt.field: tt.value}},
				fields:     [][2]string{{"key", "a.txt"}, {tt.field, tt.value}}}
			expectStatus(t, upload.send(t, handler, "/images"), tt.status)
			if stored := objectExists(t, handler, "images", "a.txt"); stored != (tt.status < 300) {
				t.Fatalf("object stored=%v with status %d", stored, tt.status)
			}
		})
	}
}

// Browsers must be allowed to send the integrity headers and read the echo.
func TestCORSAllowsIntegrityHeaders(t *testing.T) {
	response := serve(newSafetyHandler(t), http.MethodOptions, "/images/a.txt", "")
	for header, names := range map[string][]string{
		"Access-Control-Allow-Headers":  {"Content-MD5", "X-Amz-Checksum-Crc32", "X-Amz-Checksum-Crc32c", "X-Amz-Checksum-Crc64nvme", "X-Amz-Checksum-Sha1", "X-Amz-Checksum-Sha256", "X-Amz-Sdk-Checksum-Algorithm", "X-Amz-Trailer", "X-Amz-Decoded-Content-Length", "Content-Encoding"},
		"Access-Control-Expose-Headers": {"X-Amz-Checksum-Crc32", "X-Amz-Checksum-Crc32c", "X-Amz-Checksum-Crc64nvme", "X-Amz-Checksum-Sha1", "X-Amz-Checksum-Sha256"},
	} {
		for _, name := range names {
			if !strings.Contains(response.Header().Get(header), name) {
				t.Errorf("%s misses %s", header, name)
			}
		}
	}
}
