package gateway

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

const (
	// maxChunkLineBytes bounds a chunk header or trailer line, and with it the
	// memory the decoder uses: chunk data is never buffered whole.
	maxChunkLineBytes = 4096
	// maxAWSChunkBytes bounds one chunk. Some SDKs send a whole in-memory body
	// as a single chunk, so the effective limit is usually the declared length.
	maxAWSChunkBytes = 1 << 30
	trailerSignature = "x-amz-trailer-signature"
)

// chunkSigner verifies the signature chain of a signed aws-chunked body, which
// starts at the signature of the request.
type chunkSigner struct {
	key         []byte
	date, scope string
	previous    string
}

func (s *chunkSigner) verify(signature, algorithm string, hashes ...string) error {
	stringToSign := strings.Join(append([]string{algorithm, s.date, s.scope, s.previous}, hashes...), "\n")
	expected := hex.EncodeToString(hmacSHA256(s.key, stringToSign))
	if !hmac.Equal([]byte(signature), []byte(expected)) {
		return &payloadError{http.StatusForbidden, "SignatureDoesNotMatch", "a chunk or trailer signature does not match"}
	}
	s.previous = expected
	return nil
}

type chunkFormat struct {
	// signer is nil for unsigned payloads.
	signer *chunkSigner
	// trailer reports a payload type that may carry trailing headers.
	trailer          bool
	declaredTrailers []string
	decodedLength    int64
}

// chunkDecoder yields the data of an aws-chunked body. It returns io.EOF only
// after the whole stream, including every signature, has been validated, so a
// consumer that sees io.EOF has the complete authentic payload. Data handed out
// earlier must not be committed before that.
type chunkDecoder struct {
	chunkFormat
	source *bufio.Reader
	// trailers holds the trailing headers once io.EOF has been returned.
	trailers map[string]string

	received  int64
	remaining int64
	chunkHash hash.Hash
	signature string
	err       error
}

func newChunkDecoder(source io.Reader, format chunkFormat) *chunkDecoder {
	return &chunkDecoder{chunkFormat: format, source: bufio.NewReaderSize(source, maxChunkLineBytes), trailers: map[string]string{}, chunkHash: sha256.New()}
}

func (d *chunkDecoder) Read(buffer []byte) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	if len(buffer) == 0 {
		return 0, nil
	}
	if d.remaining == 0 {
		if d.err = d.nextChunk(); d.err != nil {
			return 0, d.err
		}
	}
	if int64(len(buffer)) > d.remaining {
		buffer = buffer[:d.remaining]
	}
	n, err := d.source.Read(buffer)
	d.chunkHash.Write(buffer[:n])
	d.remaining -= int64(n)
	d.received += int64(n)
	switch {
	case d.remaining == 0:
		// A pending io.EOF surfaces again when the chunk end is read.
		d.err = d.endChunk()
	case err != nil:
		d.err = streamError(err)
	}
	return n, d.err
}

// nextChunk reads a chunk header. For the final chunk it validates the rest of
// the stream and returns io.EOF.
func (d *chunkDecoder) nextChunk() error {
	line, err := d.readLine()
	if err != nil {
		return err
	}
	sizeText, signature, signed := strings.Cut(line, ";chunk-signature=")
	if signed != (d.signer != nil) {
		return malformedChunk("chunk header does not match the payload type")
	}
	size, err := strconv.ParseUint(sizeText, 16, 63)
	if err != nil || len(sizeText) > 16 {
		return malformedChunk("invalid chunk size")
	}
	if int64(size) > d.decodedLength-d.received {
		return incompleteBody("the chunks exceed x-amz-decoded-content-length")
	}
	if size > maxAWSChunkBytes {
		return malformedChunk("chunk is too large")
	}
	d.signature = signature
	d.chunkHash.Reset()
	if size > 0 {
		d.remaining = int64(size)
		return nil
	}
	if err := d.verifyChunk(); err != nil {
		return err
	}
	if d.received != d.decodedLength {
		return incompleteBody(fmt.Sprintf("received %d bytes, x-amz-decoded-content-length is %d", d.received, d.decodedLength))
	}
	if err := d.readTrailers(); err != nil {
		return err
	}
	switch _, err := d.source.ReadByte(); {
	case err == nil:
		return malformedChunk("unexpected data after the final chunk")
	case !errors.Is(err, io.EOF):
		return streamError(err)
	}
	return io.EOF
}

func (d *chunkDecoder) endChunk() error {
	line, err := d.readLine()
	if err != nil {
		return err
	}
	if line != "" {
		return malformedChunk("chunk data is longer than the chunk size")
	}
	return d.verifyChunk()
}

func (d *chunkDecoder) verifyChunk() error {
	if d.signer == nil {
		return nil
	}
	return d.signer.verify(d.signature, "AWS4-HMAC-SHA256-PAYLOAD", emptyPayloadHash, hex.EncodeToString(d.chunkHash.Sum(nil)))
}

// readTrailers consumes everything after the final chunk header, up to and
// including the empty line that ends the stream.
//
// Besides the AWS forms, with CRLF terminated trailer lines, it accepts the form
// minio-go writes: every trailer line ends in a bare LF and one CRLF separates
// them from the rest, which is the trailer signature line, when signed, and the
// final CRLF. The two forms cannot be mixed.
func (d *chunkDecoder) readTrailers() error {
	signature := ""
	bareLines, crlfLines, separated := 0, 0, false
	for {
		line, bare, err := d.readTrailerLine()
		if err != nil {
			return err
		}
		if bare {
			if !d.trailer || line == "" || crlfLines > 0 || separated {
				return malformedChunk("lines must end with CRLF")
			}
			bareLines++
		} else if bareLines > 0 && !separated {
			if line != "" {
				return malformedTrailer("invalid trailer line")
			}
			separated = true
			continue
		} else if line == "" {
			break
		} else {
			crlfLines++
		}
		if !d.trailer {
			return malformedChunk("unexpected data after the final chunk")
		}
		name, value, found := strings.Cut(line, ":")
		name, value = strings.ToLower(name), strings.TrimSpace(value)
		switch _, repeated := d.trailers[name]; {
		case separated && name != trailerSignature:
			return malformedTrailer("unexpected data after the trailers")
		case bare && name == trailerSignature:
			return malformedTrailer("invalid trailer signature line")
		case !found || signature != "":
			return malformedTrailer("invalid trailer line")
		case name == trailerSignature && d.signer != nil:
			signature = value
		case repeated || !slices.Contains(d.declaredTrailers, name):
			return malformedTrailer("the trailers do not match x-amz-trailer")
		default:
			d.trailers[name] = value
		}
	}
	if len(d.trailers) != len(d.declaredTrailers) {
		return malformedTrailer("a trailer declared in x-amz-trailer is missing")
	}
	if !d.trailer || d.signer == nil {
		return nil
	}
	if signature == "" {
		return malformedTrailer("the trailer signature is missing")
	}
	names := make([]string, 0, len(d.trailers))
	for name := range d.trailers {
		names = append(names, name)
	}
	slices.Sort(names)
	var canonical strings.Builder
	for _, name := range names {
		canonical.WriteString(name + ":" + d.trailers[name] + "\n")
	}
	return d.signer.verify(signature, "AWS4-HMAC-SHA256-TRAILER", hexSHA256(canonical.String()))
}

// readLine reads one CRLF terminated line of bounded length.
func (d *chunkDecoder) readLine() (string, error) {
	text, bare, err := d.readTrailerLine()
	if err == nil && bare {
		return "", malformedChunk("lines must end with CRLF")
	}
	return text, err
}

// readTrailerLine reads one line of bounded length and reports whether it ends
// in a bare LF rather than CRLF.
func (d *chunkDecoder) readTrailerLine() (string, bool, error) {
	line, err := d.source.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return "", false, malformedChunk("chunk header or trailer line is too long")
	}
	if err != nil {
		return "", false, streamError(err)
	}
	if text, found := strings.CutSuffix(string(line), "\r\n"); found {
		return text, false, nil
	}
	return strings.TrimSuffix(string(line), "\n"), true, nil
}

// streamError reports a body that ended before the stream did.
func streamError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return incompleteBody("the request body ended before it was complete")
	}
	return err
}

func malformedChunk(message string) error {
	return &payloadError{http.StatusBadRequest, "InvalidRequest", "invalid aws-chunked body: " + message}
}

func malformedTrailer(message string) error {
	return &payloadError{http.StatusBadRequest, "MalformedTrailerError", message}
}

func incompleteBody(message string) error {
	return &payloadError{http.StatusBadRequest, "IncompleteBody", message}
}
