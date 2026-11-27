package provider

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

type S3CompatAdapter struct {
	client *http.Client
}

func NewS3CompatAdapter() *S3CompatAdapter {
	return &S3CompatAdapter{client: &http.Client{Transport: newTransport()}}
}

// s3Multipart follows the limits of Amazon S3 and Cloudflare R2: parts of
// 5 MiB to 5 GiB, equally sized except the last, at most 10,000 of them, and
// single uploads of at most 5 GiB.
var s3Multipart = multipartPlan{defaultThreshold: 100 << 20, maxSingle: 5<<30 - 5<<20, defaultPartSize: defaultPartSize, maxPartSize: 5<<30 - 5<<20, maxParts: 10000}

func (a *S3CompatAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	remoteKey := strings.TrimPrefix(input.StorageKey(), "/")
	endpoint, err := objectURL(account, account.Bucket, remoteKey)
	if err != nil {
		return domain.StoredObject{}, err
	}
	partSize, err := s3Multipart.partSize(account, input.Size)
	if err != nil {
		return domain.StoredObject{}, err
	}
	hash := sha256.New()
	source := io.TeeReader(body, hash)
	var etag string
	if partSize > 0 {
		etag, err = a.putMultipart(ctx, account, endpoint, input, source, partSize)
	} else {
		etag, err = a.putSingle(ctx, account, endpoint, input, source)
	}
	if err != nil {
		return domain.StoredObject{}, err
	}
	if etag == "" {
		etag = `"streamed-upload"`
	}
	checksum := input.ChecksumSHA256
	if checksum == "" {
		checksum = hex.EncodeToString(hash.Sum(nil))
	}
	return domain.StoredObject{
		ProviderAccountID: account.ID,
		RemoteBucket:      account.Bucket,
		RemoteKey:         remoteKey,
		Size:              input.Size,
		ContentType:       input.ContentType,
		ETag:              etag,
		ChecksumSHA256:    checksum,
	}, nil
}

// setObjectAttributes sets the headers that describe the object, on either a
// single upload or the creation of a multipart upload.
func setObjectAttributes(req *http.Request, input domain.PutObjectInput) {
	if input.ContentType != "" {
		req.Header.Set("Content-Type", input.ContentType)
	}
	if input.ChecksumSHA256 != "" {
		req.Header.Set("X-Amz-Meta-Bucketmux-Sha256", input.ChecksumSHA256)
	}
}

func (a *S3CompatAdapter) putSingle(ctx context.Context, account domain.ProviderAccount, endpoint string, input domain.PutObjectInput, body io.Reader) (string, error) {
	const op = "put s3-compatible object"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, nil)
	if err != nil {
		return "", err
	}
	setUploadBody(req, body, input.Size)
	setObjectAttributes(req, input)
	res, err := a.transfer(op, req, account, unsignedPayloadHash)
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "", s3ResponseError(op, res)
	}
	return res.Header.Get("ETag"), nil
}

type s3CompletedPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

// putMultipart uploads one object in parts and aborts the upload unless it
// completes, so that no parts are left behind to be billed.
func (a *S3CompatAdapter) putMultipart(ctx context.Context, account domain.ProviderAccount, endpoint string, input domain.PutObjectInput, body io.Reader, partSize int64) (etag string, err error) {
	var created struct {
		UploadID string `xml:"UploadId"`
	}
	create, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"?uploads=", http.NoBody)
	if err != nil {
		return "", err
	}
	setObjectAttributes(create, input)
	if err := a.controlXML("create s3-compatible multipart upload", create, account, emptyPayloadHash, 1, &created); err != nil {
		return "", err
	}
	if created.UploadID == "" {
		return "", &Error{Op: "create s3-compatible multipart upload", Kind: FailureUnavailable, Err: errors.New("response has no upload ID")}
	}
	uploadURL := endpoint + "?" + url.Values{"uploadId": {created.UploadID}}.Encode()
	completed := false
	defer func() {
		if completed {
			return
		}
		if abortErr := a.abortMultipart(context.WithoutCancel(ctx), account, uploadURL); abortErr != nil {
			err = fmt.Errorf("%w (abort multipart upload: %v)", err, abortErr)
		}
	}()
	var parts []s3CompletedPart
	err = eachPart(body, input.Size, partSize, func(number int, part io.Reader, length int64) error {
		const op = "upload s3-compatible part"
		target := endpoint + "?" + url.Values{"uploadId": {created.UploadID}, "partNumber": {strconv.Itoa(number)}}.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, nil)
		if err != nil {
			return err
		}
		setUploadBody(req, part, length)
		res, err := a.transfer(op, req, account, unsignedPayloadHash)
		if err != nil {
			return err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode < 200 || res.StatusCode > 299 {
			return s3ResponseError(op, res)
		}
		partETag := res.Header.Get("ETag")
		if partETag == "" {
			return &Error{Op: op, Kind: FailureUnavailable, Err: errors.New("response has no ETag")}
		}
		parts = append(parts, s3CompletedPart{PartNumber: number, ETag: partETag})
		return nil
	})
	if err != nil {
		return "", err
	}
	payload, err := xml.Marshal(struct {
		XMLName xml.Name          `xml:"CompleteMultipartUpload"`
		Parts   []s3CompletedPart `xml:"Part"`
	}{Parts: parts})
	if err != nil {
		return "", err
	}
	complete, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	complete.Header.Set("Content-Type", "application/xml")
	var result struct {
		XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
		ETag    string   `xml:"ETag"`
	}
	// Assembling a large object takes longer than other control requests.
	if err := a.controlXML("complete s3-compatible multipart upload", complete, account, hexSHA256(string(payload)), 5, &result); err != nil {
		return "", err
	}
	completed = true
	return result.ETag, nil
}

func (a *S3CompatAdapter) abortMultipart(ctx context.Context, account domain.ProviderAccount, uploadURL string) error {
	const op = "abort s3-compatible multipart upload"
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, uploadURL, nil)
	if err != nil {
		return err
	}
	res, err := a.send(op, req, account, emptyPayloadHash)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode != http.StatusNotFound {
		return s3ResponseError(op, res)
	}
	return nil
}

// controlXML performs a multipart control request and decodes its result. S3
// may report a failure to complete inside a 200 response.
func (a *S3CompatAdapter) controlXML(op string, req *http.Request, account domain.ProviderAccount, payloadHash string, timeouts int, result any) error {
	ctx, cancel := context.WithTimeout(req.Context(), time.Duration(timeouts)*durationSetting(account, "request_timeout_seconds", defaultRequestTimeout))
	defer cancel()
	res, err := a.send(op, req.WithContext(ctx), account, payloadHash)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return s3ResponseError(op, res)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	if code := s3ErrorCode(body); code != "" {
		status := http.StatusInternalServerError
		if code == "SlowDown" {
			status = http.StatusServiceUnavailable
		}
		return HTTPError(op, &http.Response{StatusCode: status, Header: res.Header}, string(body))
	}
	if err := xml.Unmarshal(body, result); err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: fmt.Errorf("decode response: %w", err)}
	}
	return nil
}

// send signs and performs a control request.
func (a *S3CompatAdapter) send(op string, req *http.Request, account domain.ProviderAccount, payloadHash string) (*http.Response, error) {
	signRequest(req, account, payloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return res, nil
}

// transfer signs and performs a request that carries object content.
func (a *S3CompatAdapter) transfer(op string, req *http.Request, account domain.ProviderAccount, payloadHash string) (*http.Response, error) {
	signRequest(req, account, payloadHash)
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return res, nil
}

func s3ResponseError(op string, res *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return HTTPError(op, res, string(body))
}

func (a *S3CompatAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	const op = "get s3-compatible object"
	endpoint, err := objectURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return nil, obj, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, obj, err
	}
	res, err := a.transfer(op, req, account, emptyPayloadHash)
	if err != nil {
		return nil, obj, err
	}
	if res.StatusCode != http.StatusOK {
		defer func() { _ = res.Body.Close() }()
		return nil, obj, s3ResponseError(op, res)
	}
	return res.Body, obj, nil
}

func (a *S3CompatAdapter) GetRange(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord, offset, length int64) (io.ReadCloser, domain.ObjectRecord, error) {
	const op = "get s3-compatible object range"
	endpoint, err := objectURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return nil, obj, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, obj, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	res, err := a.transfer(op, req, account, emptyPayloadHash)
	if err != nil {
		return nil, obj, err
	}
	body, err := rangedBody(op, res, offset, length)
	return body, obj, err
}

func (a *S3CompatAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	endpoint, err := objectURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return obj, err
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return obj, err
	}
	signRequest(req, account, emptyPayloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return obj, &Error{Op: "head s3-compatible object", Kind: FailureUnavailable, Err: err}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		responseBody, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return obj, HTTPError("head s3-compatible object", res, string(responseBody))
	}
	obj.ETag = res.Header.Get("ETag")
	obj.ContentType = res.Header.Get("Content-Type")
	obj.Size = res.ContentLength
	obj.ChecksumSHA256 = res.Header.Get("X-Amz-Meta-Bucketmux-Sha256")
	return obj, nil
}

func (a *S3CompatAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	endpoint, err := objectURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return err
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	signRequest(req, account, emptyPayloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return &Error{Op: "delete s3-compatible object", Kind: FailureUnavailable, Err: err}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		responseBody, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		// A key that is already gone is deleted. A missing bucket is not: it
		// usually means the provider is misconfigured.
		if res.StatusCode == http.StatusNotFound && s3ErrorCode(responseBody) == "NoSuchKey" {
			return nil
		}
		return HTTPError("delete s3-compatible object", res, string(responseBody))
	}
	return nil
}

// s3ErrorCode returns the Code of an S3 XML error response.
func s3ErrorCode(body []byte) string {
	var response struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
	}
	if err := xml.Unmarshal(body, &response); err != nil {
		return ""
	}
	return response.Code
}

func (a *S3CompatAdapter) Capabilities(domain.ProviderAccount) domain.ProviderCapabilities {
	return domain.ProviderCapabilities{
		ListObjects: true, DiscoverBuckets: true, Checksums: true,
		Limitations: []string{"The S3 protocol does not expose a portable account quota; capacity is configured and usage is reconciled from object inventory."},
	}
}

func (a *S3CompatAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	started := time.Now().UTC()
	if account.Endpoint == "" {
		return unhealthy(account, started, "endpoint is required")
	}
	if account.Bucket == "" {
		return unhealthy(account, started, "bucket is required")
	}
	if account.AccessKey == "" || account.SecretKey == "" {
		return degraded(account, started, "access key or secret key is empty")
	}
	endpoint, err := bucketURL(account, account.Bucket)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	signRequest(req, account, emptyPayloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return unhealthy(account, started, "head bucket failed: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return healthy(account, started, "bucket responded to HeadBucket")
	case res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusUnauthorized:
		return unhealthy(account, started, "credentials rejected: status=%d", res.StatusCode)
	case res.StatusCode == http.StatusNotFound:
		return unhealthy(account, started, "bucket not found: status=%d", res.StatusCode)
	default:
		return degraded(account, started, fmt.Sprintf("unexpected HeadBucket status=%d", res.StatusCode))
	}
}

type s3ListBucketsResult struct {
	Buckets struct {
		Bucket []struct {
			Name         string `xml:"Name"`
			CreationDate string `xml:"CreationDate"`
		} `xml:"Bucket"`
	} `xml:"Buckets"`
}

type s3ListObjectsResult struct {
	Contents []struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
	} `xml:"Contents"`
	NextContinuationToken string `xml:"NextContinuationToken"`
}

func (a *S3CompatAdapter) DiscoverBuckets(ctx context.Context, account domain.ProviderAccount) ([]domain.ProviderBucket, error) {
	endpoint, err := rootURL(account)
	if err != nil {
		return nil, err
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	signRequest(req, account, emptyPayloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: "discover s3-compatible buckets", Kind: FailureUnavailable, Err: err}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return nil, HTTPError("discover s3-compatible buckets", res, string(body))
	}
	var decoded s3ListBucketsResult
	if err := xml.NewDecoder(res.Body).Decode(&decoded); err != nil {
		return nil, fmt.Errorf("decode s3-compatible bucket list: %w", err)
	}
	result := make([]domain.ProviderBucket, 0, len(decoded.Buckets.Bucket))
	for _, bucket := range decoded.Buckets.Bucket {
		created, _ := time.Parse(time.RFC3339, bucket.CreationDate)
		result = append(result, domain.ProviderBucket{Name: bucket.Name, CreatedAt: created})
	}
	return result, nil
}

func (a *S3CompatAdapter) ListObjects(ctx context.Context, account domain.ProviderAccount, bucket, prefix, continuationToken string, limit int) (domain.ProviderObjectPage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	endpoint, err := bucketURL(account, bucket)
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	query := parsed.Query()
	query.Set("list-type", "2")
	query.Set("max-keys", strconv.Itoa(limit))
	if prefix != "" {
		query.Set("prefix", prefix)
	}
	if continuationToken != "" {
		query.Set("continuation-token", continuationToken)
	}
	parsed.RawQuery = query.Encode()
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	signRequest(req, account, emptyPayloadHash)
	res, err := do(a.client, req, account)
	if err != nil {
		return domain.ProviderObjectPage{}, &Error{Op: "list s3-compatible objects", Kind: FailureUnavailable, Err: err}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return domain.ProviderObjectPage{}, HTTPError("list s3-compatible objects", res, string(body))
	}
	var decoded s3ListObjectsResult
	if err := xml.NewDecoder(res.Body).Decode(&decoded); err != nil {
		return domain.ProviderObjectPage{}, fmt.Errorf("decode s3-compatible object list: %w", err)
	}
	page := domain.ProviderObjectPage{NextContinuationToken: decoded.NextContinuationToken}
	for _, object := range decoded.Contents {
		modified, _ := time.Parse(time.RFC3339, object.LastModified)
		page.Objects = append(page.Objects, domain.ProviderObject{Key: object.Key, Size: object.Size, ETag: object.ETag, LastModified: modified})
	}
	return page, nil
}

func rootURL(account domain.ProviderAccount) (string, error) {
	if account.Endpoint == "" {
		return "", fmt.Errorf("provider %s endpoint is required", account.ID)
	}
	base, err := url.Parse(account.Endpoint)
	if err != nil {
		return "", redactError(fmt.Errorf("parse provider endpoint: %w", err))
	}
	if base.Scheme == "" || base.Host == "" {
		return "", fmt.Errorf("provider %s endpoint must be an absolute URL", account.ID)
	}
	return base.String(), nil
}

func bucketURL(account domain.ProviderAccount, bucket string) (string, error) {
	if account.Endpoint == "" {
		return "", fmt.Errorf("provider %s endpoint is required", account.ID)
	}
	base, err := url.Parse(account.Endpoint)
	if err != nil {
		return "", redactError(fmt.Errorf("parse provider endpoint: %w", err))
	}
	base.Path = path.Join(base.Path, bucket)
	return base.String(), nil
}

func objectURL(account domain.ProviderAccount, bucket, key string) (string, error) {
	if account.Endpoint == "" {
		return "", fmt.Errorf("provider %s endpoint is required", account.ID)
	}
	base, err := url.Parse(account.Endpoint)
	if err != nil {
		return "", redactError(fmt.Errorf("parse provider endpoint: %w", err))
	}
	if err := confinedBlobPath(bucket, key); err != nil {
		return "", err
	}
	base.Path = path.Join(base.Path, bucket, key)
	return base.String(), nil
}

func (a *S3CompatAdapter) BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	return objectURL(account, obj.RemoteBucket, obj.RemoteKey)
}

const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
const unsignedPayloadHash = "UNSIGNED-PAYLOAD"

func signRequest(req *http.Request, account domain.ProviderAccount, payloadHash string) {
	signRequestAt(req, account, payloadHash, time.Now().UTC())
}

func signRequestAt(req *http.Request, account domain.ProviderAccount, payloadHash string, now time.Time) {
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	region := account.Region
	if region == "" {
		region = "auto"
	}
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	canonicalHeaders, signedHeaders := canonicalHeaders(req)
	// The request is sent with exactly the encoding that is signed.
	if req.URL.Path == "" {
		req.URL.Path = "/"
	}
	canonicalPath := awsURIEncode(req.URL.Path, true)
	req.URL.RawPath = canonicalPath
	canonicalQuery := canonicalQuery(req.URL.Query())
	req.URL.RawQuery = canonicalQuery
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalPath,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")
	scope := dateStamp + "/" + region + "/s3/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hexSHA256(canonicalRequest),
	}, "\n")
	signingKey := deriveSigningKey(account.SecretKey, dateStamp, region, "s3")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s", account.AccessKey, scope, signedHeaders, signature))
}

func canonicalHeaders(req *http.Request) (string, string) {
	headers := map[string]string{"host": req.URL.Host}
	for name, values := range req.Header {
		lower := strings.ToLower(name)
		var cleaned []string
		for _, value := range values {
			cleaned = append(cleaned, strings.Join(strings.Fields(value), " "))
		}
		headers[lower] = strings.Join(cleaned, ",")
	}
	keys := make([]string, 0, len(headers))
	for key := range headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var lines strings.Builder
	for _, key := range keys {
		lines.WriteString(key)
		lines.WriteByte(':')
		lines.WriteString(headers[key])
		lines.WriteByte('\n')
	}
	return lines.String(), strings.Join(keys, ";")
}

func canonicalQuery(values url.Values) string {
	pairs := make([][2]string, 0, len(values))
	for key, vals := range values {
		for _, value := range vals {
			pairs = append(pairs, [2]string{awsURIEncode(key, false), awsURIEncode(value, false)})
		}
	}
	slices.SortFunc(pairs, func(a, b [2]string) int {
		return cmp.Or(strings.Compare(a[0], b[0]), strings.Compare(a[1], b[1]))
	})
	parts := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		parts = append(parts, pair[0]+"="+pair[1])
	}
	return strings.Join(parts, "&")
}

// awsURIEncode encodes every byte but the unreserved characters, as Signature
// Version 4 requires: a space becomes %20, and a slash is kept only in paths.
func awsURIEncode(value string, keepSlash bool) string {
	const digits = "0123456789ABCDEF"
	var out strings.Builder
	for _, b := range []byte(value) {
		switch {
		case 'a' <= b && b <= 'z', 'A' <= b && b <= 'Z', '0' <= b && b <= '9', b == '-', b == '_', b == '.', b == '~', b == '/' && keepSlash:
			out.WriteByte(b)
		default:
			out.Write([]byte{'%', digits[b>>4], digits[b&15]})
		}
	}
	return out.String()
}

func hexSHA256(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func deriveSigningKey(secret, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}
