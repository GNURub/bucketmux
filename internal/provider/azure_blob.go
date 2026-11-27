package provider

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

const azureStorageVersion = "2023-11-03"

const (
	// Metadata names must be C# identifiers, so they cannot contain a hyphen.
	azureChecksumHeader = "x-ms-meta-bucketmux_sha256"
	// azureLegacyChecksumHeader is the name earlier releases sent.
	azureLegacyChecksumHeader = "x-ms-meta-bucketmux-sha256"
)

// azureMultipart follows the limits of service version 2019-12-12 and later:
// 5,000 MiB for Put Blob and 4,000 MiB per block, up to 50,000 blocks.
var azureMultipart = multipartPlan{defaultThreshold: 256 << 20, maxSingle: 5000 << 20, defaultPartSize: defaultPartSize, maxPartSize: 4000 << 20, maxParts: 50000}

func azureChecksum(header http.Header) string {
	return firstNonEmpty(header.Get(azureChecksumHeader), header.Get(azureLegacyChecksumHeader))
}

type AzureBlobAdapter struct {
	client *http.Client
}

func NewAzureBlobAdapter() *AzureBlobAdapter {
	return &AzureBlobAdapter{client: &http.Client{Transport: newTransport()}}
}

func (a *AzureBlobAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	remoteKey := strings.TrimPrefix(input.StorageKey(), "/")
	endpoint, err := azureBlobURL(account, account.Bucket, remoteKey)
	if err != nil {
		return domain.StoredObject{}, err
	}
	blockSize, err := azureMultipart.partSize(account, input.Size)
	if err != nil {
		return domain.StoredObject{}, err
	}
	hash := sha256.New()
	source := io.TeeReader(body, hash)
	var etag string
	if blockSize > 0 {
		etag, err = a.putBlocks(ctx, account, endpoint, input, source, blockSize)
	} else {
		etag, err = a.upload(ctx, account, "put azure blob", endpoint, source, input.Size, func(header http.Header) {
			header.Set("x-ms-blob-type", "BlockBlob")
			if input.ContentType != "" {
				header.Set("Content-Type", input.ContentType)
			}
			if input.ChecksumSHA256 != "" {
				header.Set(azureChecksumHeader, input.ChecksumSHA256)
			}
		})
	}
	if err != nil {
		return domain.StoredObject{}, err
	}
	checksum := input.ChecksumSHA256
	if checksum == "" {
		checksum = hex.EncodeToString(hash.Sum(nil))
	}
	return domain.StoredObject{ProviderAccountID: account.ID, RemoteBucket: account.Bucket, RemoteKey: remoteKey, Size: input.Size, ContentType: input.ContentType, ETag: etag, ChecksumSHA256: checksum}, nil
}

// upload sends one PUT request carrying size bytes and returns its ETag.
func (a *AzureBlobAdapter) upload(ctx context.Context, account domain.ProviderAccount, op, endpoint string, body io.Reader, size int64, setHeaders func(http.Header)) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, nil)
	if err != nil {
		return "", err
	}
	setUploadBody(req, body, size)
	setHeaders(req.Header)
	if err := signAzureRequest(req, account); err != nil {
		return "", err
	}
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return "", &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "", azureResponseError(op, res)
	}
	return res.Header.Get("ETag"), nil
}

// putBlocks stages the blob in blocks and then commits them. Nothing is visible
// before the commit. Azure discards uncommitted blocks after a week, and
// deleting the blob name discards them sooner.
func (a *AzureBlobAdapter) putBlocks(ctx context.Context, account domain.ProviderAccount, endpoint string, input domain.PutObjectInput, body io.Reader, blockSize int64) (string, error) {
	var blockList struct {
		XMLName xml.Name `xml:"BlockList"`
		Latest  []string `xml:"Latest"`
	}
	err := eachPart(body, input.Size, blockSize, func(number int, block io.Reader, length int64) error {
		// The IDs of one blob must all have the same length.
		id := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "bucketmux-%08d", number))
		blockList.Latest = append(blockList.Latest, id)
		target := endpoint + "?" + url.Values{"comp": {"block"}, "blockid": {id}}.Encode()
		_, err := a.upload(ctx, account, "put azure block", target, block, length, func(http.Header) {})
		return err
	})
	if err != nil {
		return "", err
	}
	payload, err := xml.Marshal(blockList)
	if err != nil {
		return "", err
	}
	return a.upload(ctx, account, "commit azure block list", endpoint+"?comp=blocklist", bytes.NewReader(payload), int64(len(payload)), func(header http.Header) {
		header.Set("Content-Type", "application/xml")
		if input.ContentType != "" {
			header.Set("x-ms-blob-content-type", input.ContentType)
		}
		if input.ChecksumSHA256 != "" {
			header.Set(azureChecksumHeader, input.ChecksumSHA256)
		}
	})
}

func (a *AzureBlobAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	const op = "get azure blob"
	res, err := a.download(ctx, account, op, obj, "")
	if err != nil {
		return nil, obj, err
	}
	if res.StatusCode != http.StatusOK {
		defer func() { _ = res.Body.Close() }()
		return nil, obj, azureResponseError(op, res)
	}
	obj.Size = res.ContentLength
	obj.ETag = res.Header.Get("ETag")
	obj.ContentType = res.Header.Get("Content-Type")
	obj.ChecksumSHA256 = azureChecksum(res.Header)
	return res.Body, obj, nil
}

func (a *AzureBlobAdapter) GetRange(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord, offset, length int64) (io.ReadCloser, domain.ObjectRecord, error) {
	const op = "get azure blob range"
	res, err := a.download(ctx, account, op, obj, fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	if err != nil {
		return nil, obj, err
	}
	body, err := rangedBody(op, res, offset, length)
	return body, obj, err
}

func (a *AzureBlobAdapter) download(ctx context.Context, account domain.ProviderAccount, op string, obj domain.ObjectRecord, byteRange string) (*http.Response, error) {
	endpoint, err := azureBlobURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	if err := signAzureRequest(req, account); err != nil {
		return nil, err
	}
	res, err := sendTransfer(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return res, nil
}

func (a *AzureBlobAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	endpoint, err := azureBlobURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return obj, err
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return obj, err
	}
	res, err := a.do(req, account)
	if err != nil {
		return obj, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return obj, azureResponseError("head azure blob", res)
	}
	obj.Size = res.ContentLength
	obj.ETag = res.Header.Get("ETag")
	obj.ContentType = res.Header.Get("Content-Type")
	obj.ChecksumSHA256 = azureChecksum(res.Header)
	return obj, nil
}

func (a *AzureBlobAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	endpoint, err := azureBlobURL(account, obj.RemoteBucket, obj.RemoteKey)
	if err != nil {
		return err
	}
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	// A blob with snapshots is only deleted together with them.
	req.Header.Set("x-ms-delete-snapshots", "include")
	res, err := a.do(req, account)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 200 && res.StatusCode <= 299 {
		return nil
	}
	err = azureResponseError("delete azure blob", res)
	// A blob that is already gone is deleted. A missing container is not: it
	// usually means the provider is misconfigured.
	if res.StatusCode == http.StatusNotFound && res.Header.Get("x-ms-error-code") == "BlobNotFound" {
		return nil
	}
	return err
}

// azureResponseError classifies a failure. HEAD responses have no body, so the
// error code header stands in for it.
func azureResponseError(op string, res *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return HTTPError(op, res, firstNonEmpty(string(body), res.Header.Get("x-ms-error-code")))
}

func (a *AzureBlobAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	started := time.Now().UTC()
	if account.AccessKey == "" || account.SecretKey == "" {
		return degraded(account, started, "storage account name or account key is empty")
	}
	endpoint, err := azureContainerURL(account, account.Bucket)
	if err != nil {
		return unhealthy(account, started, "%s", err)
	}
	parsed, _ := url.Parse(endpoint)
	query := parsed.Query()
	query.Set("restype", "container")
	parsed.RawQuery = query.Encode()
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, parsed.String(), nil)
	res, err := a.do(req, account)
	if err != nil {
		return unhealthy(account, started, "%s", err)
	}
	defer func() { _ = res.Body.Close() }()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return healthy(account, started, "Azure Blob container is reachable")
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		return unhealthy(account, started, "credentials rejected: status=%d", res.StatusCode)
	case res.StatusCode == http.StatusNotFound:
		return unhealthy(account, started, "container not found")
	default:
		return degraded(account, started, fmt.Sprintf("unexpected container status=%d", res.StatusCode))
	}
}

func (a *AzureBlobAdapter) Capabilities(domain.ProviderAccount) domain.ProviderCapabilities {
	return domain.ProviderCapabilities{ListObjects: true, DiscoverBuckets: true, Checksums: true, Limitations: []string{"Azure Blob does not expose an account storage quota through the data-plane API; capacity is configured and usage is reconciled from blob inventory."}}
}

type azureListContainersResult struct {
	Containers struct {
		Items []struct {
			Name       string `xml:"Name"`
			Properties struct {
				LastModified string `xml:"Last-Modified"`
			} `xml:"Properties"`
		} `xml:"Container"`
	} `xml:"Containers"`
}

func (a *AzureBlobAdapter) DiscoverBuckets(ctx context.Context, account domain.ProviderAccount) ([]domain.ProviderBucket, error) {
	root, err := azureRootURL(account)
	if err != nil {
		return nil, err
	}
	parsed, _ := url.Parse(root)
	query := parsed.Query()
	query.Set("comp", "list")
	parsed.RawQuery = query.Encode()
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	res, err := a.do(req, account)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		responseBody, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return nil, HTTPError("list azure containers", res, string(responseBody))
	}
	var decoded azureListContainersResult
	if err := xml.NewDecoder(res.Body).Decode(&decoded); err != nil {
		return nil, fmt.Errorf("decode azure container list: %w", err)
	}
	out := make([]domain.ProviderBucket, 0, len(decoded.Containers.Items))
	for _, item := range decoded.Containers.Items {
		created, _ := http.ParseTime(item.Properties.LastModified)
		out = append(out, domain.ProviderBucket{Name: item.Name, CreatedAt: created})
	}
	return out, nil
}

type azureListBlobsResult struct {
	Blobs struct {
		Items []struct {
			Name       string `xml:"Name"`
			Properties struct {
				LastModified  string `xml:"Last-Modified"`
				ContentLength int64  `xml:"Content-Length"`
				ContentType   string `xml:"Content-Type"`
				ETag          string `xml:"Etag"`
			} `xml:"Properties"`
		} `xml:"Blob"`
	} `xml:"Blobs"`
	NextMarker string `xml:"NextMarker"`
}

func (a *AzureBlobAdapter) ListObjects(ctx context.Context, account domain.ProviderAccount, bucket, prefix, continuationToken string, limit int) (domain.ProviderObjectPage, error) {
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	endpoint, err := azureContainerURL(account, bucket)
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	parsed, _ := url.Parse(endpoint)
	query := parsed.Query()
	query.Set("restype", "container")
	query.Set("comp", "list")
	query.Set("maxresults", strconv.Itoa(limit))
	if prefix != "" {
		query.Set("prefix", prefix)
	}
	if continuationToken != "" {
		query.Set("marker", continuationToken)
	}
	parsed.RawQuery = query.Encode()
	ctx, cancel := controlContext(ctx, account)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	res, err := a.do(req, account)
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		responseBody, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return domain.ProviderObjectPage{}, HTTPError("list azure blobs", res, string(responseBody))
	}
	var decoded azureListBlobsResult
	if err := xml.NewDecoder(res.Body).Decode(&decoded); err != nil {
		return domain.ProviderObjectPage{}, fmt.Errorf("decode azure blob list: %w", err)
	}
	page := domain.ProviderObjectPage{NextContinuationToken: decoded.NextMarker}
	for _, item := range decoded.Blobs.Items {
		modified, _ := http.ParseTime(item.Properties.LastModified)
		page.Objects = append(page.Objects, domain.ProviderObject{Key: item.Name, Size: item.Properties.ContentLength, ETag: item.Properties.ETag, ContentType: item.Properties.ContentType, LastModified: modified})
	}
	return page, nil
}

func (a *AzureBlobAdapter) do(req *http.Request, account domain.ProviderAccount) (*http.Response, error) {
	if err := signAzureRequest(req, account); err != nil {
		return nil, err
	}
	res, err := do(a.client, req, account)
	if err != nil {
		return nil, &Error{Op: strings.ToLower(req.Method) + " azure blob", Kind: FailureUnavailable, Err: err}
	}
	return res, nil
}

func azureRootURL(account domain.ProviderAccount) (string, error) {
	endpoint := strings.TrimSpace(account.Endpoint)
	if endpoint == "" && account.AccessKey != "" {
		endpoint = "https://" + account.AccessKey + ".blob.core.windows.net"
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("provider %s Azure endpoint must be an absolute URL", account.ID)
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), nil
}

func azureContainerURL(account domain.ProviderAccount, container string) (string, error) {
	root, err := azureRootURL(account)
	if err != nil {
		return "", err
	}
	parsed, _ := url.Parse(root)
	parsed.Path = path.Join(parsed.Path, container)
	return parsed.String(), nil
}

func (a *AzureBlobAdapter) BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	return azureBlobURL(account, obj.RemoteBucket, obj.RemoteKey)
}

func azureBlobURL(account domain.ProviderAccount, container, key string) (string, error) {
	if err := confinedBlobPath(container, key); err != nil {
		return "", err
	}
	root, err := azureContainerURL(account, container)
	if err != nil {
		return "", err
	}
	parsed, _ := url.Parse(root)
	parsed.Path = path.Join(parsed.Path, strings.TrimPrefix(key, "/"))
	return parsed.String(), nil
}

func signAzureRequest(req *http.Request, account domain.ProviderAccount) error {
	if account.AccessKey == "" || account.SecretKey == "" {
		return &Error{Op: "sign azure request", Kind: FailureCredentials, Err: fmt.Errorf("storage account name and account key are required")}
	}
	key, err := base64.StdEncoding.DecodeString(account.SecretKey)
	if err != nil {
		return &Error{Op: "sign azure request", Kind: FailureCredentials, Err: fmt.Errorf("decode Azure account key: %w", err)}
	}
	req.Header.Set("x-ms-date", time.Now().UTC().Format(http.TimeFormat))
	req.Header.Set("x-ms-version", azureStorageVersion)
	contentLength := ""
	if req.ContentLength > 0 {
		contentLength = strconv.FormatInt(req.ContentLength, 10)
	}
	stringToSign := strings.Join([]string{
		req.Method,
		req.Header.Get("Content-Encoding"), req.Header.Get("Content-Language"), contentLength,
		req.Header.Get("Content-MD5"), req.Header.Get("Content-Type"), "",
		req.Header.Get("If-Modified-Since"), req.Header.Get("If-Match"), req.Header.Get("If-None-Match"),
		req.Header.Get("If-Unmodified-Since"), req.Header.Get("Range"),
	}, "\n") + "\n" + azureCanonicalHeaders(req.Header) + azureCanonicalResource(req.URL, account.AccessKey)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(stringToSign))
	req.Header.Set("Authorization", "SharedKey "+account.AccessKey+":"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return nil
}

func azureCanonicalHeaders(headers http.Header) string {
	values := map[string]string{}
	var names []string
	for name, entries := range headers {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-ms-") {
			continue
		}
		if _, exists := values[lower]; !exists {
			names = append(names, lower)
		}
		cleaned := make([]string, 0, len(entries))
		for _, entry := range entries {
			cleaned = append(cleaned, strings.Join(strings.Fields(entry), " "))
		}
		values[lower] = strings.Join(cleaned, ",")
	}
	sort.Strings(names)
	var result strings.Builder
	for _, name := range names {
		result.WriteString(name)
		result.WriteByte(':')
		result.WriteString(values[name])
		result.WriteByte('\n')
	}
	return result.String()
}

func azureCanonicalResource(resource *url.URL, accountName string) string {
	result := "/" + accountName + resource.EscapedPath()
	query := resource.Query()
	names := make([]string, 0, len(query))
	for name := range query {
		names = append(names, strings.ToLower(name))
	}
	sort.Strings(names)
	for _, name := range names {
		values := append([]string(nil), query[name]...)
		sort.Strings(values)
		result += "\n" + name + ":" + strings.Join(values, ",")
	}
	return result
}
