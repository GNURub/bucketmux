package provider

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gnurub/bucketmux/internal/domain"
)

type CloudinaryAdapter struct {
	client *http.Client
}

func NewCloudinaryAdapter() *CloudinaryAdapter {
	return NewCloudinaryAdapterWithClient(&http.Client{Transport: newTransport()})
}

// NewCloudinaryAdapterWithClient uses client for every request. The API host is
// fixed, so tests redirect requests through it.
func NewCloudinaryAdapterWithClient(client *http.Client) *CloudinaryAdapter {
	return &CloudinaryAdapter{client: client}
}

// New objects are uploaded as raw assets, which Cloudinary stores and delivers
// byte for byte. Image assets, which earlier releases used for everything, are
// still read and deleted.
const (
	cloudinaryRaw   = "raw"
	cloudinaryImage = "image"

	cloudinaryUpload        = "upload"
	cloudinaryAuthenticated = "authenticated"

	maxCloudinaryPublicID = 255
)

// cloudinaryDeliveryType is the delivery type of new assets. Authenticated
// assets are only served through signed URLs.
func cloudinaryDeliveryType(account domain.ProviderAccount) (string, error) {
	switch value := strings.ToLower(strings.TrimSpace(account.Settings["delivery_type"])); value {
	case "", cloudinaryUpload:
		return cloudinaryUpload, nil
	case cloudinaryAuthenticated:
		return value, nil
	default:
		return "", fmt.Errorf("cloudinary delivery_type must be upload or authenticated, not %q", value)
	}
}

func cloudinaryPublicID(value string) (string, error) {
	if value == "" || utf8.RuneCountInString(value) > maxCloudinaryPublicID || value != strings.Trim(value, " /") || strings.ContainsAny(value, "?&#\\%<>+") {
		return "", fmt.Errorf("%q is not a valid Cloudinary public ID", value)
	}
	return value, nil
}

func (a *CloudinaryAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	const op = "upload cloudinary object"
	permanent := func(err error) (domain.StoredObject, error) {
		return domain.StoredObject{}, &Error{Op: op, Kind: FailurePermanent, Err: err}
	}
	cloudName := cloudinaryCloudName(account)
	if cloudName == "" {
		return permanent(fmt.Errorf("cloudinary provider %s requires settings.cloud_name", account.ID))
	}
	publicID, err := cloudinaryPublicID(strings.TrimPrefix(input.StorageKey(), "/"))
	if err != nil {
		return permanent(err)
	}
	deliveryType, err := cloudinaryDeliveryType(account)
	if err != nil {
		return permanent(err)
	}
	params := map[string]string{"public_id": publicID, "overwrite": "true"}
	if deliveryType != cloudinaryUpload {
		params["type"] = deliveryType
	}
	signCloudinaryRequest(params, account)

	pipeReader, pipeWriter := io.Pipe()
	writer := multipart.NewWriter(pipeWriter)
	written := make(chan struct{})
	go func() {
		defer close(written)
		_ = pipeWriter.CloseWithError(writeCloudinaryForm(writer, params, publicID, body))
	}()
	// The writer must be done with body before the caller may reuse it.
	defer func() {
		_ = pipeReader.Close()
		<-written
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cloudinaryAPIURL(cloudName, cloudinaryRaw+"/upload"), pipeReader)
	if err != nil {
		return domain.StoredObject{}, err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return domain.StoredObject{}, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	var decoded struct {
		PublicID  string `json:"public_id"`
		SecureURL string `json:"secure_url"`
		Bytes     int64  `json:"bytes"`
	}
	if err := decodeCloudinaryResponse(op, res, &decoded); err != nil {
		return domain.StoredObject{}, err
	}
	if decoded.PublicID != publicID || !strings.HasPrefix(decoded.SecureURL, "http") {
		return domain.StoredObject{}, &Error{Op: op, Kind: FailureUnavailable, Err: errors.New("response does not describe the uploaded asset")}
	}
	if input.Size >= 0 && decoded.Bytes != input.Size {
		return permanent(fmt.Errorf("cloudinary stored %d of %d bytes", decoded.Bytes, input.Size))
	}
	return domain.StoredObject{
		ProviderAccountID: account.ID,
		RemoteBucket:      cloudName,
		RemoteKey:         decoded.PublicID,
		Size:              decoded.Bytes,
		ContentType:       input.ContentType,
		// The provider ETag holds the delivery URL. Clients are shown the
		// ETag BucketMux computes.
		ETag: decoded.SecureURL,
	}, nil
}

func writeCloudinaryForm(writer *multipart.Writer, params map[string]string, filename string, body io.Reader) error {
	for name, value := range params {
		if err := writer.WriteField(name, value); err != nil {
			return err
		}
	}
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		return err
	}
	if _, err := io.Copy(part, body); err != nil {
		return err
	}
	return writer.Close()
}

// signCloudinaryRequest completes the parameters of a signed API request.
func signCloudinaryRequest(params map[string]string, account domain.ProviderAccount) {
	params["timestamp"] = strconv.FormatInt(time.Now().Unix(), 10)
	params["signature"] = signCloudinary(params, account.SecretKey)
	params["api_key"] = account.AccessKey
}

func cloudinaryAPIURL(cloudName, suffix string) string {
	return "https://api.cloudinary.com/v1_1/" + url.PathEscape(cloudName) + "/" + suffix
}

func decodeCloudinaryResponse(op string, res *http.Response, result any) error {
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return HTTPError(op, res, string(body))
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(result); err != nil {
		return &Error{Op: op, Kind: FailureUnavailable, Err: fmt.Errorf("decode response: %w", err)}
	}
	return nil
}

// cloudinaryAsset identifies one asset: the same public ID may name different
// assets of different resource and delivery types.
type cloudinaryAsset struct{ resourceType, deliveryType string }

// parseCloudinaryURL reads the asset types from a delivery URL of the form
// .../<resource type>/<delivery type>/...
func parseCloudinaryURL(value string) (cloudinaryAsset, bool) {
	parsed, err := url.Parse(value)
	if err != nil || !parsed.IsAbs() {
		return cloudinaryAsset{}, false
	}
	segments := strings.Split(parsed.Path, "/")
	for index := 0; index+1 < len(segments); index++ {
		resourceType, deliveryType := segments[index], segments[index+1]
		if (resourceType == cloudinaryRaw || resourceType == cloudinaryImage) && (deliveryType == cloudinaryUpload || deliveryType == cloudinaryAuthenticated) {
			return cloudinaryAsset{resourceType, deliveryType}, true
		}
	}
	return cloudinaryAsset{}, false
}

// cloudinaryDeliveryURL returns the URL that serves a record. Authenticated
// assets need the signature the official SDKs compute: the first eight
// characters of the URL-safe base64 SHA-1 of the public ID and the API secret.
func cloudinaryDeliveryURL(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	asset, ok := parseCloudinaryURL(obj.ETag)
	if !strings.HasPrefix(obj.ETag, "http") {
		return "", fmt.Errorf("cloudinary object has no delivery URL")
	}
	if !ok || asset.deliveryType != cloudinaryAuthenticated {
		return obj.ETag, nil
	}
	marker := "/" + asset.resourceType + "/" + cloudinaryAuthenticated + "/"
	prefix, rest, _ := strings.Cut(obj.ETag, marker)
	if strings.HasPrefix(rest, "s--") {
		return obj.ETag, nil
	}
	sum := sha1.Sum([]byte(obj.RemoteKey + account.SecretKey))
	return prefix + marker + "s--" + base64.URLEncoding.EncodeToString(sum[:])[:8] + "--/" + rest, nil
}

func (a *CloudinaryAdapter) deliver(ctx context.Context, account domain.ProviderAccount, op, method string, obj domain.ObjectRecord) (*http.Response, error) {
	address, err := cloudinaryDeliveryURL(account, obj)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, address, nil)
	if err != nil {
		return nil, err
	}
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	if res.StatusCode != http.StatusOK {
		defer func() { _ = res.Body.Close() }()
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return nil, HTTPError(op, res, string(body))
	}
	return res, nil
}

func (a *CloudinaryAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	res, err := a.deliver(ctx, account, "get cloudinary object", http.MethodGet, obj)
	if err != nil {
		return nil, obj, err
	}
	return res.Body, obj, nil
}

func (a *CloudinaryAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	res, err := a.deliver(ctx, account, "head cloudinary object", http.MethodHead, obj)
	if err != nil {
		return obj, err
	}
	defer func() { _ = res.Body.Close() }()
	obj.Size = res.ContentLength
	obj.ContentType = res.Header.Get("Content-Type")
	return obj, nil
}

// deleteCandidates lists the assets a record may stand for. A delivery URL names
// the asset exactly. Cleanup records have none: generated keys are raw assets,
// and older releases uploaded image assets.
func cloudinaryDeleteCandidates(account domain.ProviderAccount, obj domain.ObjectRecord) []cloudinaryAsset {
	if asset, ok := parseCloudinaryURL(obj.ETag); ok {
		return []cloudinaryAsset{asset}
	}
	raw := []cloudinaryAsset{{cloudinaryRaw, cloudinaryUpload}, {cloudinaryRaw, cloudinaryAuthenticated}}
	if deliveryType, err := cloudinaryDeliveryType(account); err == nil && deliveryType == cloudinaryAuthenticated {
		slices.Reverse(raw)
	}
	image := cloudinaryAsset{cloudinaryImage, cloudinaryUpload}
	if IsGeneratedBlobKey(obj.RemoteKey) {
		return append(raw, image)
	}
	return append([]cloudinaryAsset{image}, raw...)
}

func (a *CloudinaryAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	for _, asset := range cloudinaryDeleteCandidates(account, obj) {
		deleted, err := a.destroy(ctx, account, asset, obj.RemoteKey)
		if err != nil || deleted {
			return err
		}
	}
	return nil
}

// destroy deletes one asset and invalidates its CDN copies. It reports false
// when there is no such asset.
func (a *CloudinaryAdapter) destroy(ctx context.Context, account domain.ProviderAccount, asset cloudinaryAsset, publicID string) (bool, error) {
	const op = "delete cloudinary object"
	params := map[string]string{"public_id": publicID, "invalidate": "true"}
	if asset.deliveryType != cloudinaryUpload {
		params["type"] = asset.deliveryType
	}
	signCloudinaryRequest(params, account)
	form := url.Values{}
	for name, value := range params {
		form.Set(name, value)
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cloudinaryAPIURL(cloudinaryCloudName(account), asset.resourceType+"/destroy"), strings.NewReader(form.Encode()))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := do(a.client, req, account)
	if err != nil {
		return false, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	var decoded struct {
		Result string `json:"result"`
	}
	if err := decodeCloudinaryResponse(op, res, &decoded); err != nil {
		return false, err
	}
	switch decoded.Result {
	case "ok":
		return true, nil
	case "not found":
		return false, nil
	default:
		return false, &Error{Op: op, Kind: FailureUnavailable, Err: fmt.Errorf("unexpected result %q", decoded.Result)}
	}
}

func (a *CloudinaryAdapter) Capabilities(domain.ProviderAccount) domain.ProviderCapabilities {
	return domain.ProviderCapabilities{Limitations: []string{
		"Verified against simulated Cloudinary API responses only.",
		"Objects are stored as raw assets in one request; chunked upload is not implemented, so objects above 100 MB are not placed here unless max_object_size_bytes says otherwise. Your plan may set a lower limit.",
		"Assets are publicly deliverable by anyone who knows their random URL unless settings.delivery_type is authenticated.",
	}}
}

func (a *CloudinaryAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	started := time.Now().UTC()
	cloudName := cloudinaryCloudName(account)
	if cloudName == "" {
		return unhealthy(account, started, "cloudinary cloud_name is required")
	}
	if account.AccessKey == "" || account.SecretKey == "" {
		return degraded(account, started, "api key or api secret is empty")
	}
	endpoint := fmt.Sprintf("https://api.cloudinary.com/v1_1/%s/resources/image?max_results=1", url.PathEscape(cloudName))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	req.SetBasicAuth(account.AccessKey, account.SecretKey)
	res, err := do(a.client, req, account)
	if err != nil {
		return unhealthy(account, started, "cloudinary api probe failed: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return healthy(account, started, "Cloudinary API responded")
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		return unhealthy(account, started, "Cloudinary credentials rejected: status=%d", res.StatusCode)
	default:
		return degraded(account, started, fmt.Sprintf("unexpected Cloudinary API status=%d", res.StatusCode))
	}
}

func (a *CloudinaryAdapter) BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	return "cloudinary://" + cloudinaryCloudName(account) + "/" + obj.RemoteKey, nil
}

func (a *CloudinaryAdapter) RemoteBucketFor(account domain.ProviderAccount) string {
	return cloudinaryCloudName(account)
}

func cloudinaryCloudName(account domain.ProviderAccount) string {
	if account.Settings != nil && account.Settings["cloud_name"] != "" {
		return account.Settings["cloud_name"]
	}
	return account.Bucket
}

func signCloudinary(params map[string]string, secret string) string {
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		// Signature version 2 escapes ampersands so that a value cannot pose as
		// another parameter.
		parts = append(parts, strings.ReplaceAll(key+"="+params[key], "&", "%26"))
	}
	sum := sha1.Sum([]byte(strings.Join(parts, "&") + secret))
	return hex.EncodeToString(sum[:])
}
