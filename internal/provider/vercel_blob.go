package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// The wire protocol follows the official @vercel/blob SDK, version 2.9.0.
const (
	defaultVercelBlobAPIURL = "https://vercel.com/api/blob"
	vercelBlobAPIVersion    = "13"
	maxVercelBlobPathLength = 950
	vercelBlobHostSuffix    = ".blob.vercel-storage.com"

	vercelAccessPrivate = "private"
	vercelAccessPublic  = "public"
)

// vercelMultipart uses the 8 MiB parts of the SDK; parts but the last are at
// least 5 MiB.
var vercelMultipart = multipartPlan{defaultThreshold: 100 << 20, maxSingle: 4 << 30, defaultPartSize: 8 << 20, maxPartSize: 4 << 30, maxParts: 10000}

type VercelBlobAdapter struct {
	client *http.Client
}

func NewVercelBlobAdapter() *VercelBlobAdapter {
	return &VercelBlobAdapter{client: &http.Client{Transport: newTransport()}}
}

func (a *VercelBlobAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	remoteKey, err := vercelBlobPath(input.StorageKey())
	if err != nil {
		return domain.StoredObject{}, err
	}
	access, err := vercelBlobAccess(account)
	if err != nil {
		return domain.StoredObject{}, &Error{Op: "put vercel blob object", Kind: FailurePermanent, Err: err}
	}
	headers := map[string]string{
		"X-Vercel-Blob-Access": access,
		"X-Add-Random-Suffix":  "0",
		"X-Allow-Overwrite":    "1",
	}
	if input.ContentType != "" {
		headers["X-Content-Type"] = input.ContentType
	}
	if cacheMaxAge := strings.TrimSpace(account.Settings["cache_control_max_age"]); cacheMaxAge != "" {
		headers["X-Cache-Control-Max-Age"] = cacheMaxAge
	}
	partSize, err := vercelMultipart.partSize(account, input.Size)
	if err != nil {
		return domain.StoredObject{}, err
	}
	var decoded vercelBlobPutResponse
	if partSize > 0 {
		err = a.putMultipart(ctx, account, remoteKey, headers, input.Size, partSize, body, &decoded)
	} else {
		err = a.putSingle(ctx, account, remoteKey, headers, input.Size, body, &decoded)
	}
	if err != nil {
		return domain.StoredObject{}, err
	}
	if decoded.Pathname != "" {
		remoteKey = decoded.Pathname
	}
	return domain.StoredObject{
		ProviderAccountID: account.ID,
		RemoteBucket:      account.Bucket,
		RemoteKey:         remoteKey,
		Size:              input.Size,
		ContentType:       firstNonEmpty(decoded.ContentType, input.ContentType),
		ETag:              firstNonEmpty(decoded.ETag, `"vercel-blob"`),
	}, nil
}

// apiRequest builds a Blob API request for pathname.
func (a *VercelBlobAdapter) apiRequest(ctx context.Context, account domain.ProviderAccount, method, suffix string, query url.Values, headers map[string]string) (*http.Request, error) {
	endpoint, err := vercelBlobAPIURL(account, suffix)
	if err != nil {
		return nil, err
	}
	endpoint.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	setVercelBlobAuthHeaders(req, account)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	return req, nil
}

// decodeVercelResponse consumes the response of a Blob API request.
func decodeVercelResponse(op string, res *http.Response, result any) error {
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return vercelBlobError(op, res)
	}
	if result == nil {
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(result); err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: fmt.Errorf("decode response: %w", err)}
	}
	return nil
}

// upload sends object content to the Blob API.
func (a *VercelBlobAdapter) upload(account domain.ProviderAccount, op string, req *http.Request, body io.Reader, size int64, result any) error {
	setUploadBody(req, body, size)
	if size >= 0 {
		req.Header.Set("X-Content-Length", strconv.FormatInt(size, 10))
	}
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return decodeVercelResponse(op, res, result)
}

// control performs a request without object content, within a deadline.
func (a *VercelBlobAdapter) control(account domain.ProviderAccount, op string, req *http.Request, result any) error {
	ctx, cancel := controlContext(req.Context(), account)
	defer cancel()
	res, err := do(a.client, req.WithContext(ctx), account)
	if err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return decodeVercelResponse(op, res, result)
}

func (a *VercelBlobAdapter) putSingle(ctx context.Context, account domain.ProviderAccount, pathname string, headers map[string]string, size int64, body io.Reader, result *vercelBlobPutResponse) error {
	req, err := a.apiRequest(ctx, account, http.MethodPut, "/", url.Values{"pathname": {pathname}}, headers)
	if err != nil {
		return err
	}
	return a.upload(account, "put vercel blob object", req, body, size, result)
}

type vercelCompletedPart struct {
	ETag       string `json:"etag"`
	PartNumber int    `json:"partNumber"`
}

// putMultipart uploads one blob in parts. The protocol has no abort request, so
// an upload that is never completed is left for Vercel to expire.
func (a *VercelBlobAdapter) putMultipart(ctx context.Context, account domain.ProviderAccount, pathname string, headers map[string]string, size, partSize int64, body io.Reader, result *vercelBlobPutResponse) error {
	request := func(action string, extra map[string]string) (*http.Request, error) {
		merged := maps.Clone(headers)
		merged["X-Mpu-Action"] = action
		maps.Copy(merged, extra)
		return a.apiRequest(ctx, account, http.MethodPost, "/mpu", url.Values{"pathname": {pathname}}, merged)
	}
	create, err := request("create", nil)
	if err != nil {
		return err
	}
	var created struct {
		Key      string `json:"key"`
		UploadID string `json:"uploadId"`
	}
	if err := a.control(account, "create vercel blob multipart upload", create, &created); err != nil {
		return err
	}
	if created.Key == "" || created.UploadID == "" {
		return &Error{Op: "create vercel blob multipart upload", Kind: FailureUnavailable, Err: errors.New("response has no upload ID")}
	}
	// The key may hold any character, so it is sent encoded as the SDK does
	// with encodeURIComponent.
	session := map[string]string{"X-Mpu-Upload-Id": created.UploadID, "X-Mpu-Key": strings.ReplaceAll(url.QueryEscape(created.Key), "+", "%20")}
	var parts []vercelCompletedPart
	err = eachPart(body, size, partSize, func(number int, part io.Reader, length int64) error {
		extra := maps.Clone(session)
		extra["X-Mpu-Part-Number"] = strconv.Itoa(number)
		req, err := request("upload", extra)
		if err != nil {
			return err
		}
		var uploaded struct {
			ETag string `json:"etag"`
		}
		if err := a.upload(account, "upload vercel blob part", req, part, length, &uploaded); err != nil {
			return err
		}
		parts = append(parts, vercelCompletedPart{ETag: uploaded.ETag, PartNumber: number})
		return nil
	})
	if err != nil {
		return err
	}
	payload, err := json.Marshal(parts)
	if err != nil {
		return err
	}
	extra := maps.Clone(session)
	extra["Content-Type"] = "application/json"
	complete, err := request("complete", extra)
	if err != nil {
		return err
	}
	return a.upload(account, "complete vercel blob multipart upload", complete, bytes.NewReader(payload), int64(len(payload)), result)
}

// vercelBlobError classifies a failed response using the error code of the
// Blob API.
func vercelBlobError(op string, res *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	var decoded struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &decoded)
	failure := &Error{Op: op, StatusCode: res.StatusCode, RetryAfter: retryAfter(res.Header.Get("Retry-After")), Err: errors.New(strings.TrimSpace(string(body)))}
	switch decoded.Error.Code {
	case "forbidden", "store_suspended":
		failure.Kind = FailureCredentials
	case "store_not_found":
		// Not a statement about one blob: it must not count as proof that a
		// blob is missing.
		failure.Kind, failure.StatusCode = FailureCredentials, http.StatusForbidden
	case "not_found":
		failure.Kind, failure.StatusCode = FailurePermanent, http.StatusNotFound
	case "rate_limited":
		failure.Kind = FailureThrottled
	case "service_unavailable", "internal_server_error":
		failure.Kind = FailureUnavailable
	case "bad_request", "file_too_large", "content_type_not_allowed", "precondition_failed", "not_allowed":
		failure.Kind = FailurePermanent
	default:
		return HTTPError(op, res, string(body))
	}
	return failure
}

func (a *VercelBlobAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	const op = "get vercel blob object"
	targets, err := vercelBlobReadTargets(account, obj.RemoteKey)
	if err != nil {
		return nil, obj, err
	}
	var failure error
	for _, target := range targets {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.url, nil)
		if err != nil {
			return nil, obj, err
		}
		if target.sendToken {
			setVercelBlobDownloadHeaders(req, account)
		}
		res, err := sendTransfer(a.client, req, account)
		if err != nil {
			return nil, obj, &Error{Op: op, Kind: FailureUnavailable, Err: err}
		}
		if res.StatusCode == http.StatusOK {
			obj.ContentType = firstNonEmpty(res.Header.Get("Content-Type"), obj.ContentType)
			if res.ContentLength >= 0 {
				obj.Size = res.ContentLength
			}
			obj.ETag = firstNonEmpty(res.Header.Get("ETag"), obj.ETag)
			return res.Body, obj, nil
		}
		attempt := vercelBlobError(op, res)
		_ = res.Body.Close()
		// Only agreement that the blob is missing may report it as missing.
		if failure == nil || IsNotFound(failure) {
			failure = attempt
		}
	}
	return nil, obj, failure
}

func (a *VercelBlobAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	req, err := a.apiRequest(ctx, account, http.MethodGet, "/", url.Values{"url": {obj.RemoteKey}}, nil)
	if err != nil {
		return obj, err
	}
	var decoded vercelBlobHeadResponse
	if err := a.control(account, "head vercel blob object", req, &decoded); err != nil {
		return obj, err
	}
	if decoded.Size > 0 {
		obj.Size = decoded.Size
	}
	obj.ContentType = firstNonEmpty(decoded.ContentType, obj.ContentType)
	obj.ETag = firstNonEmpty(decoded.ETag, obj.ETag)
	return obj, nil
}

func (a *VercelBlobAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	payload, err := json.Marshal(map[string][]string{"urls": {obj.RemoteKey}})
	if err != nil {
		return err
	}
	req, err := a.apiRequest(ctx, account, http.MethodPost, "/delete", nil, map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return err
	}
	req.Body, req.ContentLength = io.NopCloser(bytes.NewReader(payload)), int64(len(payload))
	if err := a.control(account, "delete vercel blob object", req, nil); err != nil && !IsNotFound(err) {
		return err
	}
	return nil
}

func (a *VercelBlobAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	started := time.Now().UTC()
	if vercelBlobToken(account) == "" {
		return degraded(account, started, "Vercel Blob read-write token is empty")
	}
	access, err := vercelBlobAccess(account)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	req, err := a.apiRequest(ctx, account, http.MethodGet, "/", url.Values{"limit": {"1"}}, nil)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	res, err := do(a.client, req, account)
	if err != nil {
		return unhealthy(account, started, "Vercel Blob list probe failed: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		if store := vercelListedAccess(res.Body); store != "" && store != access {
			return unhealthy(account, started, "the Blob store is %s but this account uploads %s blobs, which Vercel refuses; set settings.access to %s", store, access, store)
		}
		return healthy(account, started, "Vercel Blob API responded")
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		return unhealthy(account, started, "Vercel Blob token rejected: status=%d", res.StatusCode)
	default:
		return degraded(account, started, fmt.Sprintf("unexpected Vercel Blob API status=%d", res.StatusCode))
	}
}

// vercelListedAccess reads the access of the store from the delivery host of a
// listed blob. It is empty when the listing does not tell, as for an empty
// store.
func vercelListedAccess(body io.Reader) string {
	var listing struct {
		Blobs []struct {
			URL string `json:"url"`
		} `json:"blobs"`
	}
	if err := json.NewDecoder(io.LimitReader(body, 1<<20)).Decode(&listing); err != nil || len(listing.Blobs) == 0 {
		return ""
	}
	parsed, err := url.Parse(listing.Blobs[0].URL)
	if err != nil {
		return ""
	}
	for _, access := range []string{vercelAccessPrivate, vercelAccessPublic} {
		if strings.HasSuffix(strings.ToLower(parsed.Hostname()), "."+access+vercelBlobHostSuffix) {
			return access
		}
	}
	return ""
}

type vercelBlobPutResponse struct {
	URL                string `json:"url"`
	DownloadURL        string `json:"downloadUrl"`
	Pathname           string `json:"pathname"`
	ContentType        string `json:"contentType"`
	ContentDisposition string `json:"contentDisposition"`
	ETag               string `json:"etag"`
}

type vercelBlobHeadResponse struct {
	URL                string `json:"url"`
	DownloadURL        string `json:"downloadUrl"`
	Pathname           string `json:"pathname"`
	Size               int64  `json:"size"`
	ContentType        string `json:"contentType"`
	ContentDisposition string `json:"contentDisposition"`
	CacheControl       string `json:"cacheControl"`
	UploadedAt         string `json:"uploadedAt"`
	ETag               string `json:"etag"`
}

func vercelBlobAPIURL(account domain.ProviderAccount, suffix string) (*url.URL, error) {
	base := strings.TrimSpace(account.Endpoint)
	if base == "" && account.Settings != nil {
		base = strings.TrimSpace(account.Settings["api_url"])
	}
	if base == "" {
		base = defaultVercelBlobAPIURL
	}
	parsed, err := url.Parse(base)
	if err != nil {
		return nil, redactError(fmt.Errorf("parse vercel blob api url: %w", err))
	}
	if suffix != "" && suffix != "/" {
		parsed.Path = strings.TrimRight(parsed.Path, "/") + suffix
	}
	return parsed, nil
}

// vercelStoreID keeps a store ID from changing the host it is placed in.
var vercelStoreID = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

type vercelReadTarget struct {
	url       string
	sendToken bool
}

// vercelBlobReadTargets lists the delivery URLs of a blob in the order to try.
// Accounts configured before private became the default have no access setting
// and may hold a public store, so the public host is tried after the private
// one for them.
func vercelBlobReadTargets(account domain.ProviderAccount, pathname string) ([]vercelReadTarget, error) {
	configured := strings.ToLower(strings.TrimSpace(account.Settings["access"]))
	// Writes reject an invalid value; reads keep treating it as unset.
	explicit := configured == vercelAccessPrivate || configured == vercelAccessPublic
	// Blobs under generated keys are never overwritten. Older keys were, so a
	// private read of one must not be served from the CDN cache.
	cacheBypass := ""
	if !IsGeneratedBlobKey(pathname) {
		cacheBypass = "?cache=0"
	}
	if base := strings.TrimSpace(account.Settings["blob_base_url"]); base != "" {
		parsed, err := url.Parse(strings.TrimRight(base, "/") + "/" + escapeBlobPath(pathname))
		if err != nil {
			return nil, redactError(fmt.Errorf("parse vercel blob base url: %w", err))
		}
		allowed := vercelTokenAllowed(account, parsed)
		if configured == vercelAccessPrivate {
			if !allowed {
				return nil, &Error{Op: "get vercel blob object", Kind: FailurePermanent, Err: fmt.Errorf("blob_base_url host %q may not receive the token that private blobs require", parsed.Host)}
			}
			return []vercelReadTarget{{url: parsed.String() + cacheBypass, sendToken: true}}, nil
		}
		return []vercelReadTarget{{url: parsed.String(), sendToken: allowed}}, nil
	}
	storeID := vercelBlobStoreID(account)
	if !vercelStoreID.MatchString(storeID) {
		return nil, fmt.Errorf("vercel blob provider %s requires settings.store_id or a token containing the store id", account.ID)
	}
	target := func(access string) vercelReadTarget {
		address := "https://" + storeID + "." + access + vercelBlobHostSuffix + "/" + escapeBlobPath(pathname)
		if access == vercelAccessPrivate {
			address += cacheBypass
		}
		return vercelReadTarget{url: address, sendToken: true}
	}
	if explicit {
		return []vercelReadTarget{target(configured)}, nil
	}
	return []vercelReadTarget{target(vercelAccessPrivate), target(vercelAccessPublic)}, nil
}

// vercelTokenAllowed reports whether a delivery URL may receive the token: an
// HTTPS store host, or the origin of the configured API endpoint.
func vercelTokenAllowed(account domain.ProviderAccount, target *url.URL) bool {
	if target.User != nil {
		return false
	}
	if target.Scheme == "https" && strings.HasSuffix(strings.ToLower(target.Hostname()), vercelBlobHostSuffix) {
		return true
	}
	api, err := vercelBlobAPIURL(account, "/")
	return err == nil && target.Scheme == api.Scheme && strings.EqualFold(target.Host, api.Host)
}

func (a *VercelBlobAdapter) Capabilities(domain.ProviderAccount) domain.ProviderCapabilities {
	return domain.ProviderCapabilities{Limitations: []string{
		"Verified against simulated Blob API responses only; the protocol follows the @vercel/blob SDK, which is not a published HTTP contract.",
		"Multipart uploads cannot be aborted; incomplete uploads are left to expire.",
		"Access must match the access of the Blob store. New uploads are private unless settings.access is public.",
	}}
}

func (a *VercelBlobAdapter) BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	store := vercelBlobStoreID(account)
	if store == "" {
		store = account.ID
	}
	return "vercel://" + store + "/" + strings.Trim(obj.RemoteKey, "/"), nil
}

func vercelBlobPath(value string) (string, error) {
	value = strings.Trim(strings.TrimSpace(value), "/")
	if value == "" || len(value) > maxVercelBlobPathLength || strings.Contains(value, "//") {
		return "", fmt.Errorf("invalid Vercel Blob pathname %q", value)
	}
	parts := strings.SplitSeq(value, "/")
	for part := range parts {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("vercel blob pathname %q contains unsafe segment", value)
		}
	}
	return value, nil
}

func escapeBlobPath(pathname string) string {
	parts := strings.Split(strings.Trim(pathname, "/"), "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

// vercelBlobAccess is the access of new blobs. It is private unless the
// account says otherwise.
func vercelBlobAccess(account domain.ProviderAccount) (string, error) {
	switch value := strings.ToLower(strings.TrimSpace(account.Settings["access"])); value {
	case "":
		return vercelAccessPrivate, nil
	case vercelAccessPrivate, vercelAccessPublic:
		return value, nil
	default:
		return "", fmt.Errorf("vercel blob access must be private or public, not %q", value)
	}
}

func vercelBlobToken(account domain.ProviderAccount) string {
	if strings.TrimSpace(account.SecretKey) != "" {
		return strings.TrimSpace(account.SecretKey)
	}
	if strings.TrimSpace(account.AccessKey) != "" {
		return strings.TrimSpace(account.AccessKey)
	}
	return ""
}

func vercelBlobStoreID(account domain.ProviderAccount) string {
	if account.Settings != nil && strings.TrimSpace(account.Settings["store_id"]) != "" {
		return strings.TrimSpace(account.Settings["store_id"])
	}
	parts := strings.Split(vercelBlobToken(account), "_")
	if len(parts) >= 4 {
		return parts[3]
	}
	return ""
}

func setVercelBlobAuthHeaders(req *http.Request, account domain.ProviderAccount) {
	req.Header.Set("Authorization", "Bearer "+vercelBlobToken(account))
	req.Header.Set("X-Api-Version", vercelBlobAPIVersion)
	if storeID := vercelBlobStoreID(account); storeID != "" {
		req.Header.Set("X-Vercel-Blob-Store-Id", storeID)
	}
}

func setVercelBlobDownloadHeaders(req *http.Request, account domain.ProviderAccount) {
	if token := vercelBlobToken(account); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
