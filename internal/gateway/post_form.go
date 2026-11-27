package gateway

import (
	"errors"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"strings"
)

// A POST upload is authenticated by its form fields, so everything before the
// file part comes from an unauthenticated client and is held in memory within
// these limits. AWS allows 20 KB.
const (
	maxPostFields    = 100
	maxPostFormBytes = 64 << 10
	// maxPostPreambleBytes bounds all that is read before the file, including
	// boundaries and part headers.
	maxPostPreambleBytes = 256 << 10
	// maxPostOverheadBytes is what the form may add to the largest object.
	maxPostOverheadBytes = 2 << 20
)

// postSizeRange is the file size a POST policy allows.
type postSizeRange struct{ min, max int64 }

func unboundedPostSize() postSizeRange { return postSizeRange{max: math.MaxInt64} }

func (s *postSizeRange) narrow(low, high int64) {
	s.min, s.max = max(s.min, low), min(s.max, high)
}

// limitedBody bounds how much of a request body may be read so far.
type limitedBody struct {
	source      io.ReadCloser
	read, limit int64
}

var errPostBodyLimit = errors.New("the POST body exceeds the current limit")

func (b *limitedBody) Read(buffer []byte) (int, error) {
	if b.read >= b.limit {
		return 0, errPostBodyLimit
	}
	if remaining := b.limit - b.read; int64(len(buffer)) > remaining {
		buffer = buffer[:remaining]
	}
	n, err := b.source.Read(buffer)
	b.read += int64(n)
	return n, err
}

func (b *limitedBody) Close() error { return b.source.Close() }

func tooMuchPreData() *payloadError {
	return &payloadError{http.StatusBadRequest, "MaxPostPreDataLengthExceeded", "the form fields before the file are too large or too many"}
}

func malformedPost(err error) error {
	switch {
	case errors.Is(err, errPostBodyLimit):
		return tooMuchPreData()
	case errors.Is(err, io.ErrUnexpectedEOF):
		return incompleteBody("the request body ended before it was complete")
	}
	return &payloadError{http.StatusBadRequest, "MalformedPOSTRequest", err.Error()}
}

// readPostFields reads the form up to the file part, which must come last: as in
// S3, anything after it is ignored.
func readPostFields(reader *multipart.Reader) (map[string][]string, *multipart.Part, error) {
	form := map[string][]string{}
	parts, size := 0, 0
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			return form, nil, nil
		}
		if err != nil {
			return nil, nil, malformedPost(err)
		}
		name := part.FormName()
		if name == "file" {
			return form, part, nil
		}
		if parts++; parts > maxPostFields {
			return nil, nil, tooMuchPreData()
		}
		value, err := io.ReadAll(io.LimitReader(part, int64(maxPostFormBytes-size)+1))
		if err != nil {
			return nil, nil, malformedPost(err)
		}
		if size += len(name) + len(value); size > maxPostFormBytes {
			return nil, nil, tooMuchPreData()
		}
		// Other file parts are not form fields.
		if name != "" && part.FileName() == "" {
			form[name] = append(form[name], string(value))
		}
	}
}

// authorizePostForm reads the fields of a POST upload and verifies them. It
// returns the unread file. It writes the error response itself.
func (h *Handler) authorizePostForm(w http.ResponseWriter, r *http.Request, bucket string) (map[string]string, io.Reader, postSizeRange, bool) {
	sizes := unboundedPostSize()
	fail := func(status int, code, message string) (map[string]string, io.Reader, postSizeRange, bool) {
		writeS3Error(w, status, code, message)
		return nil, nil, sizes, false
	}
	failWith := func(err error) (map[string]string, io.Reader, postSizeRange, bool) {
		h.writeObjectError(w, err)
		return nil, nil, sizes, false
	}
	body := &limitedBody{source: r.Body, limit: maxPostPreambleBytes}
	r.Body = body
	reader, err := r.MultipartReader()
	if err != nil {
		return failWith(malformedPost(err))
	}
	form, file, err := readPostFields(reader)
	if err != nil {
		return failWith(err)
	}
	if file == nil {
		return fail(http.StatusBadRequest, "InvalidArgument", "file form field is required")
	}
	fields, err := postFormFields(form)
	if err != nil {
		return fail(http.StatusBadRequest, "InvalidArgument", err.Error())
	}
	// The object is written to the bucket in the URL, so the policy and the
	// credential scope must be evaluated against that bucket. A bucket form
	// field, as sent by some AWS SDKs, may only repeat it.
	if formBucket, ok := fields["bucket"]; ok && formBucket != bucket {
		return fail(http.StatusForbidden, "AccessDenied", "bucket form field does not match the request bucket")
	}
	for name := range fields {
		if strings.HasPrefix(name, "x-amz-object-lock-") {
			return fail(http.StatusNotImplemented, "NotImplemented", "object lock fields are not supported on POST uploads")
		}
	}
	if hasObjectLockHeaders(r.Header) {
		return fail(http.StatusNotImplemented, "NotImplemented", "object lock headers are not supported on POST uploads")
	}
	if mode, refused := unsupportedHeaderMode(r.Header); refused {
		return fail(mode.status, mode.code, mode.message)
	}
	fields["bucket"] = bucket
	key := strings.TrimLeft(strings.ReplaceAll(fields["key"], "${filename}", file.FileName()), "/")
	if key == "" {
		return fail(http.StatusBadRequest, "InvalidArgument", "key form field is required")
	}
	fields["key"] = key
	sizes, err = h.auth.AuthorizePostPolicy(r.Context(), fields)
	if err != nil {
		return fail(http.StatusForbidden, "AccessDenied", err.Error())
	}
	if mode, refused := unsupportedFormMode(fields); refused {
		return fail(mode.status, mode.code, mode.message)
	}
	body.limit = h.svc.Config.Server.MaxUploadBytes + maxPostOverheadBytes
	return fields, file, sizes, true
}

// postFileReader holds the file to the size range of the policy while it is
// streamed. It returns io.EOF only for an acceptable, complete file.
type postFileReader struct {
	source io.Reader
	sizes  postSizeRange
	read   int64
}

func (r *postFileReader) Read(buffer []byte) (int, error) {
	n, err := r.source.Read(buffer)
	r.read += int64(n)
	switch {
	case r.read > r.sizes.max:
		return 0, &payloadError{http.StatusBadRequest, "EntityTooLarge", "the file exceeds the policy content-length-range"}
	case errors.Is(err, io.EOF) && r.read < r.sizes.min:
		return n, &payloadError{http.StatusBadRequest, "EntityTooSmall", "the file is below the policy content-length-range"}
	case errors.Is(err, errPostBodyLimit):
		return n, &payloadError{http.StatusRequestEntityTooLarge, "EntityTooLarge", "object exceeds the configured upload limit"}
	}
	return n, err
}

func (r *postFileReader) Close() error { return nil }
