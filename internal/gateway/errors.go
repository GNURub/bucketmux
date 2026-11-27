package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const requestIDHeader = "X-Amz-Request-Id"

// internalErrorMessage is all a client learns about a server failure: file
// paths and provider responses stay in the log, next to the request ID.
const internalErrorMessage = "we encountered an internal error; please try again"

// s3ResponseWriter remembers what an error document says about its request.
type s3ResponseWriter struct {
	http.ResponseWriter
	resource string
}

func (w *s3ResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ReadFrom keeps the copy optimisations of the wrapped writer.
func (w *s3ResponseWriter) ReadFrom(source io.Reader) (int64, error) {
	return io.Copy(w.ResponseWriter, source)
}

// beginS3Response gives a response its request ID.
func beginS3Response(w http.ResponseWriter, r *http.Request) http.ResponseWriter {
	var id [8]byte
	// Reading randomness does not fail.
	_, _ = rand.Read(id[:])
	w.Header().Set(requestIDHeader, strings.ToUpper(hex.EncodeToString(id[:])))
	return &s3ResponseWriter{ResponseWriter: w, resource: r.URL.Path}
}

func logInternalError(w http.ResponseWriter, err error) {
	log.Printf("s3 request %s failed: %v", w.Header().Get(requestIDHeader), err)
}

// authFailure explains why a request did not authenticate, with the codes S3
// uses. It decides nothing: Authenticate already refused the request. Requests
// using the simple secret header learn nothing, so that it cannot be used to
// discover access keys.
func (a *Authenticator) authFailure(r *http.Request) (string, string) {
	denied := func() (string, string) { return "AccessDenied", "invalid or missing S3 credentials" }
	if r.Header.Get("X-S3LS-Secret-Key") != "" {
		return denied()
	}
	query := r.URL.Query()
	presigned := query.Get("X-Amz-Signature") != ""
	signedHeaders, amzDate := query.Get("X-Amz-SignedHeaders"), query.Get("X-Amz-Date")
	if !presigned {
		parsed, ok := parseAuthorizationHeader(r.Header.Get("Authorization"))
		if !ok {
			return denied()
		}
		signedHeaders, amzDate = parsed.SignedHeaders, r.Header.Get("X-Amz-Date")
		if amzDate == "" {
			amzDate = r.Header.Get("Date")
		}
	}
	if _, known := a.resolveCredential(r.Context(), requestAccessKey(r)); !known {
		return "InvalidAccessKeyId", "the access key ID you provided does not exist in our records"
	}
	if signedAt, err := time.Parse("20060102T150405Z", amzDate); err == nil {
		now := a.now().UTC()
		if presigned {
			if expires, err := strconv.Atoi(query.Get("X-Amz-Expires")); err == nil && now.After(signedAt.Add(time.Duration(expires)*time.Second)) {
				return "AccessDenied", "request has expired"
			}
		} else if now.Sub(signedAt).Abs() > 15*time.Minute {
			return "RequestTimeTooSkewed", "the difference between the request time and the server time is too large"
		}
	}
	if !signedHeadersCoverRequest(r, signedHeaders) {
		return "AccessDenied", "the host header and every x-amz header must be signed"
	}
	return "SignatureDoesNotMatch", "the request signature we calculated does not match the signature you provided"
}

// denyRequest answers a request that is unauthenticated or not allowed.
func (h *Handler) denyRequest(w http.ResponseWriter, r *http.Request) {
	if _, authenticated := h.auth.Authenticate(r); authenticated {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "access denied")
		return
	}
	code, message := h.auth.authFailure(r)
	writeS3Error(w, http.StatusForbidden, code, message)
}
