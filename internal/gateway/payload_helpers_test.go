package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	streamingSigned          = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingSignedTrailer   = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingUnsignedTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
)

// The values below come from the AWS example of a chunked upload
// (https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html), as
// asserted by AWS in awslabs/aws-c-auth tests/test_chunked_signing.c.
const (
	awsExampleAccessKey = "AKIAIOSFODNN7EXAMPLE"
	awsExampleSecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	awsExampleDate      = "20130524T000000Z"
	awsExampleScope     = "20130524/us-east-1/s3/aws4_request"
	awsExampleSeed      = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
	awsExampleChunk1    = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"
	awsExampleChunk2    = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"
	awsExampleFinal     = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"
	awsExampleTrailer   = "df5735bd9f3295cd9386572292562fefc93ba94e80a0a1ddcbd652c4e0a75e6c"
)

// chunkChain builds aws-chunked bodies independently of the decoder under test.
// TestAWSChunkChainMatchesPublishedSignatures anchors it to the AWS example.
type chunkChain struct {
	key         []byte
	date, scope string
	previous    string
}

func (c *chunkChain) sign(algorithm string, tail ...string) string {
	parts := append([]string{algorithm, c.date, c.scope, c.previous}, tail...)
	c.previous = hex.EncodeToString(hmacSHA256(c.key, strings.Join(parts, "\n")))
	return c.previous
}

func (c *chunkChain) chunk(data string) string {
	sum := sha256.Sum256([]byte(data))
	signature := c.sign("AWS4-HMAC-SHA256-PAYLOAD", emptyPayloadHash, hex.EncodeToString(sum[:]))
	header := fmt.Sprintf("%x;chunk-signature=%s\r\n", len(data), signature)
	if data == "" {
		return header
	}
	return header + data + "\r\n"
}

func (c *chunkChain) trailer(lines ...string) string {
	canonical := strings.Join(lines, "\n") + "\n"
	sum := sha256.Sum256([]byte(canonical))
	return c.sign("AWS4-HMAC-SHA256-TRAILER", hex.EncodeToString(sum[:]))
}

// body encodes a complete signed stream. Trailers are "name:value" lines in
// canonical order.
func (c *chunkChain) body(chunks []string, trailers ...string) string {
	var out strings.Builder
	for _, data := range chunks {
		out.WriteString(c.chunk(data))
	}
	out.WriteString(c.chunk(""))
	if len(trailers) > 0 {
		for _, line := range trailers {
			out.WriteString(line + "\r\n")
		}
		out.WriteString("x-amz-trailer-signature:" + c.trailer(trailers...) + "\r\n")
	}
	out.WriteString("\r\n")
	return out.String()
}

func unsignedBody(chunks []string, trailers ...string) string {
	var out strings.Builder
	for _, data := range chunks {
		fmt.Fprintf(&out, "%x\r\n%s\r\n", len(data), data)
	}
	out.WriteString("0\r\n")
	for _, line := range trailers {
		out.WriteString(line + "\r\n")
	}
	out.WriteString("\r\n")
	return out.String()
}

// signedRequest builds a header SigV4 request for the test root credential and
// returns the chain that signs its chunks.
func signedRequest(t *testing.T, handler *Handler, method, target, payloadHash string, headers headerMap) (*http.Request, *chunkChain) {
	t.Helper()
	request := httptest.NewRequest(method, target, nil)
	now := time.Now().UTC()
	date, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
	request.Header.Set("X-Amz-Date", stamp)
	if payloadHash != "" {
		request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	names := []string{"host"}
	for name := range request.Header {
		if lower := strings.ToLower(name); strings.HasPrefix(lower, "x-amz-") {
			names = append(names, lower)
		}
	}
	slices.Sort(names)
	signedHeaders := strings.Join(names, ";")
	canonical, ok := handler.auth.headerCanonicalRequest(request, signedHeaders)
	if !ok {
		t.Fatal("could not build canonical request")
	}
	scope := date + "/auto/s3/aws4_request"
	key := deriveSigningKey("sk", date, "auto", "s3")
	seed := hex.EncodeToString(hmacSHA256(key, strings.Join([]string{"AWS4-HMAC-SHA256", stamp, scope, hexSHA256(canonical)}, "\n")))
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=ak/"+scope+", SignedHeaders="+signedHeaders+", Signature="+seed)
	return request, &chunkChain{key: key, date: stamp, scope: scope, previous: seed}
}

func sendBody(handler http.Handler, request *http.Request, body string) *httptest.ResponseRecorder {
	clone := httptest.NewRequest(request.Method, request.URL.String(), strings.NewReader(body))
	clone.Host = request.Host
	clone.Header = request.Header.Clone()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, clone)
	return response
}

// leftovers lists temporary and staged files below the service data directory.
func leftovers(t *testing.T, handler *Handler) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(handler.svc.Config.Server.DataDir, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && (strings.HasSuffix(path, ".tmp") || strings.HasSuffix(path, ".part")) {
			found = append(found, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func providerBytes(t *testing.T, handler *Handler) string {
	t.Helper()
	account, err := handler.svc.Store.GetProvider(t.Context(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("used=%d reserved=%d monthly=%d", account.UsedBytes, account.ReservedBytes, account.MonthlyUploadedBytes)
}
