package gateway

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func awsExampleDecoder(body io.Reader) *chunkDecoder {
	signer := &chunkSigner{key: deriveSigningKey(awsExampleSecretKey, "20130524", "us-east-1", "s3"), date: awsExampleDate, scope: awsExampleScope, previous: awsExampleSeed}
	return newChunkDecoder(body, chunkFormat{signer: signer, trailer: true, declaredTrailers: []string{"first", "second", "third"}, decodedLength: 66560})
}

// The chunk and trailer signatures are the published AWS ones, so the decoder
// is not checked against signatures computed by this repository.
func TestChunkDecoderPublishedTrailerSignature(t *testing.T) {
	wire := func(trailerSignature string) string {
		return "10000;chunk-signature=" + awsExampleChunk1 + "\r\n" + strings.Repeat("a", 65536) + "\r\n" +
			"400;chunk-signature=" + awsExampleChunk2 + "\r\n" + strings.Repeat("a", 1024) + "\r\n" +
			"0;chunk-signature=" + awsExampleFinal + "\r\n" +
			"first:1st\r\nsecond:2nd\r\nthird:3rd\r\nx-amz-trailer-signature:" + trailerSignature + "\r\n\r\n"
	}
	for name, source := range map[string]io.Reader{
		"whole":            strings.NewReader(wire(awsExampleTrailer)),
		"one byte at once": iotest.OneByteReader(strings.NewReader(wire(awsExampleTrailer))),
		"data with EOF":    iotest.DataErrReader(strings.NewReader(wire(awsExampleTrailer))),
	} {
		t.Run(name, func(t *testing.T) {
			decoder := awsExampleDecoder(source)
			decoded, err := io.ReadAll(decoder)
			if err != nil || string(decoded) != strings.Repeat("a", 66560) {
				t.Fatalf("decoded %d bytes, err=%v", len(decoded), err)
			}
			if decoder.trailers["second"] != "2nd" {
				t.Fatalf("trailers=%v", decoder.trailers)
			}
		})
	}
	t.Run("wrong trailer signature", func(t *testing.T) {
		_, err := io.ReadAll(awsExampleDecoder(strings.NewReader(wire(awsExampleFinal))))
		var failure *payloadError
		if !errors.As(err, &failure) || failure.code != "SignatureDoesNotMatch" {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("every truncation fails", func(t *testing.T) {
		full := wire(awsExampleTrailer)
		for _, length := range []int{0, 1, 10, 100, 65536, len(full) - 200, len(full) - 90, len(full) - 4, len(full) - 2, len(full) - 1} {
			if _, err := io.ReadAll(awsExampleDecoder(strings.NewReader(full[:length]))); err == nil {
				t.Fatalf("a stream truncated to %d bytes was accepted", length)
			}
		}
	})
}

type endlessZeros struct{ read int }

func (e *endlessZeros) Read(buffer []byte) (int, error) {
	for i := range buffer {
		buffer[i] = '0'
	}
	e.read += len(buffer)
	return len(buffer), nil
}

func TestChunkDecoderBoundsHeaderLines(t *testing.T) {
	source := &endlessZeros{}
	decoder := newChunkDecoder(source, chunkFormat{decodedLength: 10})
	if _, err := io.ReadAll(decoder); err == nil {
		t.Fatal("an endless chunk header was accepted")
	}
	if source.read > 2*maxChunkLineBytes {
		t.Fatalf("read %d bytes of an endless header", source.read)
	}
	// The decoder reads through a buffer no larger than one header line.
	if size := decoder.source.Size(); size != maxChunkLineBytes {
		t.Fatalf("header buffer = %d bytes, want %d", size, maxChunkLineBytes)
	}
}

// The wire forms below are the ones minio-go writes (pkg/signer): trailer lines
// end with a bare LF and are followed by an extra CRLF.
func TestChunkDecoderAcceptsMinioTrailers(t *testing.T) {
	signedBody := "10000;chunk-signature=" + awsExampleChunk1 + "\r\n" + strings.Repeat("a", 65536) + "\r\n" +
		"400;chunk-signature=" + awsExampleChunk2 + "\r\n" + strings.Repeat("a", 1024) + "\r\n" +
		"0;chunk-signature=" + awsExampleFinal + "\r\n"
	lf := "first:1st\nsecond:2nd\nthird:3rd\n"
	signature := "x-amz-trailer-signature:" + awsExampleTrailer + "\r\n"
	t.Run("signed", func(t *testing.T) {
		decoder := awsExampleDecoder(iotest.OneByteReader(strings.NewReader(signedBody + lf + "\r\n" + signature + "\r\n")))
		if _, err := io.ReadAll(decoder); err != nil || decoder.trailers["third"] != "3rd" {
			t.Fatalf("trailers=%v err=%v", decoder.trailers, err)
		}
	})
	unsigned := func(body string) (*chunkDecoder, error) {
		decoder := newChunkDecoder(strings.NewReader(body), chunkFormat{trailer: true, declaredTrailers: []string{"first"}, decodedLength: 2})
		_, err := io.ReadAll(decoder)
		return decoder, err
	}
	t.Run("unsigned", func(t *testing.T) {
		decoder, err := unsigned("2\r\nab\r\n0\r\nfirst:1st\n\r\n\r\n")
		if err != nil || decoder.trailers["first"] != "1st" {
			t.Fatalf("trailers=%v err=%v", decoder.trailers, err)
		}
	})
	for name, body := range map[string]string{
		"missing final empty line":    "2\r\nab\r\n0\r\nfirst:1st\n\r\n",
		"extra empty line":            "2\r\nab\r\n0\r\nfirst:1st\n\r\n\r\n\r\n",
		"bare LF ends the stream":     "2\r\nab\r\n0\r\nfirst:1st\n\n",
		"bare LF separator":           "2\r\nab\r\n0\r\nfirst:1st\n\n\r\n",
		"mixed line endings":          "2\r\nab\r\n0\r\nfirst:1st\nsecond:2\r\n\r\n\r\n",
		"LF in a chunk header":        "2\nab\r\n0\r\nfirst:1st\r\n\r\n",
		"LF after chunk data":         "2\r\nab\n0\r\nfirst:1st\r\n\r\n",
		"LF in the final chunk line":  "2\r\nab\r\n0\nfirst:1st\r\n\r\n",
		"data after bare LF trailers": "2\r\nab\r\n0\r\nfirst:1st\n\r\nfirst:2nd\r\n\r\n",
		"no separator":                "2\r\nab\r\n0\r\nfirst:1st\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := unsigned(body); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	for name, body := range map[string]string{
		"signed without signature":      signedBody + lf + "\r\n\r\n",
		"signed with a wrong signature": signedBody + lf + "\r\nx-amz-trailer-signature:" + awsExampleFinal + "\r\n\r\n",
		"signature ending in LF":        signedBody + lf + "\r\nx-amz-trailer-signature:" + awsExampleTrailer + "\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := io.ReadAll(awsExampleDecoder(strings.NewReader(body))); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}
