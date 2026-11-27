package provider

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// fakeS3 enforces the parts of the S3 and R2 wire contract that the adapter
// depends on: SigV4 with strict URI encoding, a declared Content-Length on
// every upload, and the R2 multipart rules (5 MiB minimum, equal part sizes
// except the last).
type fakeS3 struct {
	t       *testing.T
	secrets map[string]string

	mu       sync.Mutex
	objects  map[string][]byte
	metadata map[string]http.Header
	uploads  map[string]map[int][]byte
	pending  map[string]http.Header
	calls    []string
	ranges   []string
	nextID   int
	// fail, when set, may answer a request itself.
	fail func(w http.ResponseWriter, r *http.Request) bool
}

func newFakeS3(t *testing.T) (*fakeS3, *httptest.Server) {
	fake := &fakeS3{t: t, secrets: map[string]string{"key-a": "secret-a", "key-b": "secret-b"}, objects: map[string][]byte{}, metadata: map[string]http.Header{}, uploads: map[string]map[int][]byte{}, pending: map[string]http.Header{}}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return fake, server
}

func fakeS3Account(url, accessKey, secret, bucket string, settings map[string]string) domain.ProviderAccount {
	return domain.ProviderAccount{ID: "s3-" + accessKey, Kind: domain.ProviderKindS3Compat, Endpoint: url, Region: "auto", Bucket: bucket, AccessKey: accessKey, SecretKey: secret, Settings: settings, Enabled: true}
}

func s3Fail(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", code, code)
}

func awsEncode(value string, keepSlash bool) string {
	var out strings.Builder
	for _, b := range []byte(value) {
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9', b == '-', b == '_', b == '.', b == '~', b == '/' && keepSlash:
			out.WriteByte(b)
		default:
			fmt.Fprintf(&out, "%%%02X", b)
		}
	}
	return out.String()
}

func (f *fakeS3) verifySignature(r *http.Request) string {
	authorization := r.Header.Get("Authorization")
	fields := map[string]string{}
	for _, field := range strings.Split(strings.TrimPrefix(authorization, "AWS4-HMAC-SHA256 "), ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(field), "=")
		fields[name] = value
	}
	scope := strings.Split(fields["Credential"], "/")
	if len(scope) != 5 {
		return "malformed credential"
	}
	secret, ok := f.secrets[scope[0]]
	if !ok {
		return "unknown access key"
	}
	wantPath := awsEncode(r.URL.Path, true)
	rawPath, _, _ := strings.Cut(r.RequestURI, "?")
	if rawPath != wantPath {
		return "path on the wire is not strictly encoded: " + rawPath
	}
	var pairs [][2]string
	for name, values := range r.URL.Query() {
		for _, value := range values {
			pairs = append(pairs, [2]string{awsEncode(name, false), awsEncode(value, false)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i][0] != pairs[j][0] {
			return pairs[i][0] < pairs[j][0]
		}
		return pairs[i][1] < pairs[j][1]
	})
	query := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		query = append(query, pair[0]+"="+pair[1])
	}
	if strings.Contains(r.URL.RawQuery, "+") {
		return "query on the wire encodes a space as +: " + r.URL.RawQuery
	}
	var headers strings.Builder
	for _, name := range strings.Split(fields["SignedHeaders"], ";") {
		value := r.Header.Get(name)
		switch name {
		case "host":
			value = r.Host
		case "content-length":
			value = strconv.FormatInt(r.ContentLength, 10)
		}
		headers.WriteString(name + ":" + strings.Join(strings.Fields(value), " ") + "\n")
	}
	canonical := strings.Join([]string{r.Method, wantPath, strings.Join(query, "&"), headers.String(), fields["SignedHeaders"], r.Header.Get("X-Amz-Content-Sha256")}, "\n")
	digest := sha256.Sum256([]byte(canonical))
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256", r.Header.Get("X-Amz-Date"), strings.Join(scope[1:], "/"), hex.EncodeToString(digest[:])}, "\n")
	key := []byte("AWS4" + secret)
	for _, part := range scope[1:] {
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(part))
		key = mac.Sum(nil)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(toSign))
	if hex.EncodeToString(mac.Sum(nil)) != fields["Signature"] {
		return "signature mismatch"
	}
	return ""
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if problem := f.verifySignature(r); problem != "" {
		f.t.Logf("fake s3 rejects %s %s: %s", r.Method, r.RequestURI, problem)
		s3Fail(w, http.StatusForbidden, "SignatureDoesNotMatch")
		return
	}
	if r.Method == http.MethodPut && (r.ContentLength < 0 || len(r.TransferEncoding) > 0) {
		s3Fail(w, http.StatusLengthRequired, "MissingContentLength")
		return
	}
	query := r.URL.Query()
	operation := r.Method
	switch {
	case query.Has("uploads"):
		operation = "create"
	case query.Has("partNumber"):
		operation = "part"
	case r.Method == http.MethodPost && query.Has("uploadId"):
		operation = "complete"
	case r.Method == http.MethodDelete && query.Has("uploadId"):
		operation = "abort"
	}
	f.mu.Lock()
	f.calls = append(f.calls, operation)
	fail := f.fail
	f.mu.Unlock()
	if fail != nil && fail(w, r) {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s3Fail(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch operation {
	case "create":
		f.nextID++
		id := "upload/+ " + strconv.Itoa(f.nextID)
		f.uploads[id] = map[int][]byte{}
		f.pending[id] = r.Header.Clone()
		_, _ = fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>", id)
	case "part":
		parts, ok := f.uploads[query.Get("uploadId")]
		number, _ := strconv.Atoi(query.Get("partNumber"))
		if !ok || number < 1 || number > 10000 {
			s3Fail(w, http.StatusNotFound, "NoSuchUpload")
			return
		}
		parts[number] = body
		w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, number))
	case "complete":
		parts, ok := f.uploads[query.Get("uploadId")]
		if !ok {
			s3Fail(w, http.StatusNotFound, "NoSuchUpload")
			return
		}
		var request struct {
			Parts []struct {
				PartNumber int    `xml:"PartNumber"`
				ETag       string `xml:"ETag"`
			} `xml:"Part"`
		}
		if err := xml.Unmarshal(body, &request); err != nil || len(request.Parts) == 0 || len(request.Parts) != len(parts) {
			s3Fail(w, http.StatusBadRequest, "MalformedXML")
			return
		}
		var assembled []byte
		for index, part := range request.Parts {
			data := parts[part.PartNumber]
			if part.PartNumber != index+1 || part.ETag != fmt.Sprintf(`"part-%d"`, part.PartNumber) {
				s3Fail(w, http.StatusBadRequest, "InvalidPart")
				return
			}
			if index < len(request.Parts)-1 && (len(data) < 5<<20 || len(data) != len(parts[1])) {
				s3Fail(w, http.StatusBadRequest, "InvalidPart")
				return
			}
			if index == len(request.Parts)-1 && len(data) > len(parts[1]) {
				s3Fail(w, http.StatusBadRequest, "InvalidPart")
				return
			}
			assembled = append(assembled, data...)
		}
		f.objects[r.URL.Path] = assembled
		f.metadata[r.URL.Path] = f.pending[query.Get("uploadId")]
		delete(f.uploads, query.Get("uploadId"))
		_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><ETag>"multi-%d"</ETag></CompleteMultipartUploadResult>`, len(request.Parts))
	case "abort":
		delete(f.uploads, query.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	case http.MethodPut:
		f.objects[r.URL.Path] = body
		f.metadata[r.URL.Path] = r.Header.Clone()
		w.Header().Set("ETag", `"single"`)
	case http.MethodGet, http.MethodHead:
		if query.Has("list-type") {
			_, _ = io.WriteString(w, "<ListBucketResult></ListBucketResult>")
			return
		}
		data, ok := f.objects[r.URL.Path]
		if !ok {
			s3Fail(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		status := http.StatusOK
		if header := r.Header.Get("Range"); header != "" {
			f.ranges = append(f.ranges, header)
			var start, end int
			if _, err := fmt.Sscanf(header, "bytes=%d-%d", &start, &end); err != nil || start >= len(data) {
				s3Fail(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
				return
			}
			end = min(end, len(data)-1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			data, status = data[start:end+1], http.StatusPartialContent
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(status)
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodDelete:
		delete(f.objects, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}
}

func (f *fakeS3) count(operation string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(slices.DeleteFunc(slices.Clone(f.calls), func(call string) bool { return call != operation }))
}

// state reads the fake under its lock.
func (f *fakeS3) state(path string) (calls []string, pending int, exists bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, exists = f.objects[path]
	return slices.Clone(f.calls), len(f.uploads), exists
}
