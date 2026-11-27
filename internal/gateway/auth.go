package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
)

type CredentialResolver interface {
	ResolveS3Credential(context.Context, string) (domain.AccessCredential, error)
}

type Principal struct {
	ID             string
	AccessKey      string
	Role           string
	Permissions    []string
	BucketPatterns []string
	PrefixPatterns []string
	// signing is set only for SigV4 header authentication.
	signing *signingContext
}

type postPolicyDocument struct {
	Expiration time.Time `json:"expiration"`
	Conditions []any     `json:"conditions"`
}

func (p Principal) Allows(permission, bucket, key string) bool {
	return principalAllows(p, permission, bucket, key)
}

type Authenticator struct {
	accessKey string
	secretKey string
	region    string
	resolver  CredentialResolver
	now       func() time.Time
}

func NewAuthenticator(cfg config.S3Config) *Authenticator {
	region := cfg.Region
	if region == "" {
		region = "auto"
	}
	return &Authenticator{accessKey: cfg.AccessKey, secretKey: cfg.SecretKey, region: region, now: time.Now}
}

func NewAuthenticatorWithResolver(cfg config.S3Config, resolver CredentialResolver) *Authenticator {
	auth := NewAuthenticator(cfg)
	auth.resolver = resolver
	return auth
}

func (a *Authenticator) Authorize(r *http.Request) bool {
	_, ok := a.Authenticate(r)
	return ok
}

func (a *Authenticator) Authenticate(r *http.Request) (Principal, bool) {
	accessKey := requestAccessKey(r)
	credential, ok := a.resolveCredential(r.Context(), accessKey)
	if !ok {
		return Principal{}, false
	}
	if customSecret := r.Header.Get("X-S3LS-Secret-Key"); customSecret != "" {
		if !hmac.Equal([]byte(customSecret), []byte(credential.SecretKey)) {
			return Principal{}, false
		}
		return principalFromCredential(credential), true
	}
	if r.URL.Query().Get("X-Amz-Signature") != "" {
		if !a.authorizePresignedURL(r, credential) {
			return Principal{}, false
		}
		return principalFromCredential(credential), true
	}
	signing, ok := a.authorizeHeaderCredential(r, credential)
	if !ok {
		return Principal{}, false
	}
	principal := principalFromCredential(credential)
	principal.signing = signing
	return principal, true
}

func (a *Authenticator) AuthorizeAction(r *http.Request, permission, bucket, key string) (Principal, bool) {
	principal, ok := a.Authenticate(r)
	return principal, ok && principalAllows(principal, permission, bucket, key)
}

// AuthorizePostPolicy verifies the signature and policy of a POST upload from
// its form fields alone, so that it runs before the file is read. The caller
// must hold the file to the returned size range.
func (a *Authenticator) AuthorizePostPolicy(ctx context.Context, fields map[string]string) (postSizeRange, error) {
	sizes := unboundedPostSize()
	credentialParts := strings.Split(fields["x-amz-credential"], "/")
	if fields["x-amz-algorithm"] != "AWS4-HMAC-SHA256" || len(credentialParts) != 5 || credentialParts[3] != "s3" || credentialParts[4] != "aws4_request" {
		return sizes, fmt.Errorf("invalid POST policy credential scope")
	}
	credential, ok := a.resolveCredential(ctx, credentialParts[0])
	if !ok {
		return sizes, fmt.Errorf("unknown or disabled access key")
	}
	encodedPolicy := fields["policy"]
	decodedPolicy, err := base64.StdEncoding.DecodeString(encodedPolicy)
	if err != nil {
		return sizes, fmt.Errorf("decode POST policy: %w", err)
	}
	var policy postPolicyDocument
	if err := json.Unmarshal(decodedPolicy, &policy); err != nil {
		return sizes, fmt.Errorf("decode POST policy JSON: %w", err)
	}
	if policy.Expiration.IsZero() || a.now().UTC().After(policy.Expiration.UTC()) {
		return sizes, fmt.Errorf("POST policy has expired")
	}
	dateStamp := credentialParts[1]
	region := credentialParts[2]
	signedAt, err := time.Parse("20060102T150405Z", fields["x-amz-date"])
	if err != nil || signedAt.Format("20060102") != dateStamp || a.now().UTC().Before(signedAt.Add(-15*time.Minute)) || a.now().UTC().After(policy.Expiration.UTC()) {
		return sizes, fmt.Errorf("invalid POST policy signing date")
	}
	signingKey := deriveSigningKey(credential.SecretKey, dateStamp, region, "s3")
	expected := hex.EncodeToString(hmacSHA256(signingKey, encodedPolicy))
	if !hmac.Equal([]byte(strings.ToLower(fields["x-amz-signature"])), []byte(expected)) {
		return sizes, fmt.Errorf("invalid POST policy signature")
	}
	sizes, err = validatePostPolicyConditions(policy.Conditions, fields)
	if err != nil {
		return sizes, err
	}
	principal := principalFromCredential(credential)
	if !principal.Allows("s3:PutObject", fields["bucket"], fields["key"]) {
		return sizes, fmt.Errorf("credential cannot upload this object")
	}
	return sizes, nil
}

// validatePostPolicyConditions checks every condition and, following the AWS
// POST policy rules, requires each submitted form field to be constrained by at
// least one of them.
func validatePostPolicyConditions(conditions []any, fields map[string]string) (postSizeRange, error) {
	sizes := unboundedPostSize()
	covered := map[string]bool{}
	for _, raw := range conditions {
		switch condition := raw.(type) {
		case map[string]any:
			for key, expected := range condition {
				field := strings.ToLower(key)
				if fields[field] != fmt.Sprint(expected) {
					return sizes, fmt.Errorf("POST policy condition for %s was not met", key)
				}
				covered[field] = true
			}
		case []any:
			if len(condition) < 3 {
				return sizes, fmt.Errorf("invalid POST policy condition")
			}
			operator := fmt.Sprint(condition[0])
			switch operator {
			case "starts-with", "eq":
				field := strings.TrimPrefix(strings.ToLower(fmt.Sprint(condition[1])), "$")
				expected := fmt.Sprint(condition[2])
				if field == "bucket" && operator != "eq" {
					return sizes, fmt.Errorf("POST policy bucket condition only supports exact matching")
				}
				actual := fields[field]
				if (operator == "starts-with" && !strings.HasPrefix(actual, expected)) || (operator == "eq" && actual != expected) {
					return sizes, fmt.Errorf("POST policy %s condition for %s was not met", operator, field)
				}
				covered[field] = true
			case "content-length-range":
				min, minOK := jsonNumberInt64(condition[1])
				max, maxOK := jsonNumberInt64(condition[2])
				if !minOK || !maxOK || min < 0 || max < min {
					return sizes, fmt.Errorf("invalid POST policy content-length-range")
				}
				sizes.narrow(min, max)
			default:
				return sizes, fmt.Errorf("unsupported POST policy condition %q", operator)
			}
		default:
			return sizes, fmt.Errorf("invalid POST policy condition")
		}
	}
	for _, field := range []string{"bucket", "key"} {
		if !covered[field] {
			return sizes, fmt.Errorf("POST policy must include a condition for %s", field)
		}
	}
	var uncovered []string
	for field := range fields {
		if !covered[field] && !postPolicyExemptField(field) {
			uncovered = append(uncovered, field)
		}
	}
	if len(uncovered) > 0 {
		sort.Strings(uncovered)
		return sizes, fmt.Errorf("form fields are not covered by the POST policy: %s", strings.Join(uncovered, ", "))
	}
	return sizes, nil
}

// postPolicyExemptField reports the form fields AWS does not require a policy
// condition for. The file part is not included in the field map.
func postPolicyExemptField(field string) bool {
	return field == "x-amz-signature" || field == "file" || field == "policy" || strings.HasPrefix(field, "x-ignore-")
}

func jsonNumberInt64(value any) (int64, bool) {
	switch number := value.(type) {
	case float64:
		return int64(number), number == float64(int64(number))
	case json.Number:
		parsed, err := number.Int64()
		return parsed, err == nil
	default:
		parsed, err := strconv.ParseInt(fmt.Sprint(value), 10, 64)
		return parsed, err == nil
	}
}

func (a *Authenticator) authorizeHeaderCredential(r *http.Request, credential domain.AccessCredential) (*signingContext, bool) {
	parsed, ok := parseAuthorizationHeader(r.Header.Get("Authorization"))
	if !ok {
		return nil, false
	}
	credentialParts := strings.Split(parsed.Credential, "/")
	if len(credentialParts) != 5 || credentialParts[0] != credential.AccessKey || credentialParts[3] != "s3" || credentialParts[4] != "aws4_request" {
		return nil, false
	}
	dateStamp := credentialParts[1]
	region := credentialParts[2]
	if region == "" {
		region = a.region
	}
	amzDate := r.Header.Get("X-Amz-Date")
	if amzDate == "" {
		amzDate = r.Header.Get("Date")
	}
	signedAt, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil || signedAt.Format("20060102") != dateStamp {
		return nil, false
	}
	now := a.now().UTC()
	if now.Before(signedAt.Add(-15*time.Minute)) || now.After(signedAt.Add(15*time.Minute)) {
		return nil, false
	}
	if !signedHeadersCoverRequest(r, parsed.SignedHeaders) {
		return nil, false
	}
	canonicalRequest, ok := a.headerCanonicalRequest(r, parsed.SignedHeaders)
	if !ok {
		return nil, false
	}
	scope := strings.Join(credentialParts[1:], "/")
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hexSHA256(canonicalRequest),
	}, "\n")
	signingKey := deriveSigningKey(credential.SecretKey, dateStamp, region, "s3")
	expected := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	if !hmac.Equal([]byte(strings.ToLower(parsed.Signature)), []byte(expected)) {
		return nil, false
	}
	return &signingContext{key: signingKey, date: amzDate, scope: scope, signature: expected}, true
}

func (a *Authenticator) headerCanonicalRequest(r *http.Request, signedHeaders string) (string, bool) {
	canonicalHeaders, ok := canonicalHeadersForSignedList(r, signedHeaders)
	if !ok {
		return "", false
	}
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = emptyPayloadHash
	}
	return strings.Join([]string{
		r.Method,
		canonicalURI(r.URL.EscapedPath()),
		canonicalQueryString(r.URL.Query()),
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n"), true
}

type authorizationHeader struct {
	Credential    string
	SignedHeaders string
	Signature     string
}

func parseAuthorizationHeader(header string) (authorizationHeader, bool) {
	const prefix = "AWS4-HMAC-SHA256 "
	if !strings.HasPrefix(header, prefix) {
		return authorizationHeader{}, false
	}
	fields := strings.Split(strings.TrimPrefix(header, prefix), ",")
	parsed := map[string]string{}
	for _, field := range fields {
		key, value, ok := strings.Cut(strings.TrimSpace(field), "=")
		if !ok || key == "" || value == "" {
			return authorizationHeader{}, false
		}
		parsed[key] = value
	}
	out := authorizationHeader{Credential: parsed["Credential"], SignedHeaders: parsed["SignedHeaders"], Signature: parsed["Signature"]}
	if out.Credential == "" || out.SignedHeaders == "" || out.Signature == "" {
		return authorizationHeader{}, false
	}
	return out, true
}

func (a *Authenticator) authorizePresignedURL(r *http.Request, resolved domain.AccessCredential) bool {
	query := r.URL.Query()
	algorithm := query.Get("X-Amz-Algorithm")
	credential := query.Get("X-Amz-Credential")
	amzDate := query.Get("X-Amz-Date")
	expiresRaw := query.Get("X-Amz-Expires")
	signedHeaders := query.Get("X-Amz-SignedHeaders")
	givenSignature := query.Get("X-Amz-Signature")
	if algorithm != "AWS4-HMAC-SHA256" || credential == "" || amzDate == "" || expiresRaw == "" || signedHeaders == "" || givenSignature == "" {
		return false
	}
	credentialParts := strings.Split(credential, "/")
	if len(credentialParts) != 5 || credentialParts[0] != resolved.AccessKey || credentialParts[3] != "s3" || credentialParts[4] != "aws4_request" {
		return false
	}
	dateStamp := credentialParts[1]
	region := credentialParts[2]
	if region == "" {
		region = a.region
	}
	expires, err := strconv.Atoi(expiresRaw)
	if err != nil || expires < 1 || expires > 604800 {
		return false
	}
	signedAt, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil || signedAt.Format("20060102") != dateStamp {
		return false
	}
	now := a.now().UTC()
	if now.Before(signedAt.Add(-15*time.Minute)) || now.After(signedAt.Add(time.Duration(expires)*time.Second)) {
		return false
	}
	if !signedHeadersCoverRequest(r, signedHeaders) {
		return false
	}
	canonicalRequest, ok := a.presignedCanonicalRequest(r, query, signedHeaders)
	if !ok {
		return false
	}
	scope := strings.Join(credentialParts[1:], "/")
	stringToSign := strings.Join([]string{
		algorithm,
		amzDate,
		scope,
		hexSHA256(canonicalRequest),
	}, "\n")
	signingKey := deriveSigningKey(resolved.SecretKey, dateStamp, region, "s3")
	expected := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	return hmac.Equal([]byte(strings.ToLower(givenSignature)), []byte(expected))
}

func requestAccessKey(r *http.Request) string {
	if accessKey := strings.TrimSpace(r.Header.Get("X-S3LS-Access-Key")); accessKey != "" {
		return accessKey
	}
	if credential := r.URL.Query().Get("X-Amz-Credential"); credential != "" {
		return strings.SplitN(credential, "/", 2)[0]
	}
	parsed, ok := parseAuthorizationHeader(r.Header.Get("Authorization"))
	if !ok {
		return ""
	}
	return strings.SplitN(parsed.Credential, "/", 2)[0]
}

func (a *Authenticator) resolveCredential(ctx context.Context, accessKey string) (domain.AccessCredential, bool) {
	if accessKey == "" {
		return domain.AccessCredential{}, false
	}
	if hmac.Equal([]byte(accessKey), []byte(a.accessKey)) {
		return domain.AccessCredential{ID: "config-root", AccessKey: a.accessKey, SecretKey: a.secretKey, Role: domain.AccessRoleAdmin, Enabled: true, BucketPatterns: []string{"*"}, PrefixPatterns: []string{"*"}}, true
	}
	if a.resolver == nil {
		return domain.AccessCredential{}, false
	}
	credential, err := a.resolver.ResolveS3Credential(ctx, accessKey)
	if err != nil || !credential.Enabled || credential.SecretKey == "" || (!credential.ExpiresAt.IsZero() && time.Now().UTC().After(credential.ExpiresAt)) {
		return domain.AccessCredential{}, false
	}
	return credential, true
}

func principalFromCredential(credential domain.AccessCredential) Principal {
	return Principal{ID: credential.ID, AccessKey: credential.AccessKey, Role: credential.Role, Permissions: credential.Permissions, BucketPatterns: credential.BucketPatterns, PrefixPatterns: credential.PrefixPatterns}
}

func principalAllows(principal Principal, permission, bucket, key string) bool {
	if principal.Role == domain.AccessRoleAdmin {
		return true
	}
	if principal.Role == domain.AccessRoleReadOnly && !strings.HasPrefix(permission, "s3:Get") && permission != "s3:ListBucket" && permission != "s3:ListAllMyBuckets" && permission != permissionListUploads {
		return false
	}
	if len(principal.Permissions) > 0 && !matchesAny(principal.Permissions, permission) {
		return false
	}
	// A credential without a permission list is limited by its role only, which
	// must not silently include the powers over object lock or the removal of
	// whole buckets.
	if len(principal.Permissions) == 0 && slices.Contains(explicitPermissions, permission) {
		return false
	}
	if bucket != "" && !matchesAny(defaultPatterns(principal.BucketPatterns), bucket) {
		return false
	}
	if key != "" && !matchesAny(defaultPatterns(principal.PrefixPatterns), key) {
		return false
	}
	return true
}

const (
	permissionBypassGovernance = "s3:BypassGovernanceRetention"
	permissionPutRetention     = "s3:PutObjectRetention"
	permissionPutLegalHold     = "s3:PutObjectLegalHold"
	permissionDeleteBucket     = "s3:DeleteBucket"
	permissionPutVersioning    = "s3:PutBucketVersioning"
	permissionPutObjectLock    = "s3:PutBucketObjectLockConfiguration"
	// permissionPutNotification replaces every event destination of a bucket.
	permissionPutNotification = "s3:PutBucketNotification"
	permissionListUploads     = "s3:ListBucketMultipartUploads"
)

// explicitPermissions are granted only by a permission list that names them,
// directly or with a wildcard, and to administrators.
// Suspending versioning makes later writes destructive, object lock can never
// be disabled and a notification change drops the destinations it omits.
var explicitPermissions = []string{permissionBypassGovernance, permissionPutRetention, permissionPutLegalHold, permissionDeleteBucket, permissionPutVersioning, permissionPutObjectLock, permissionPutNotification}

// seesBucket reports whether ListBuckets may reveal a bucket to the principal.
func (p Principal) seesBucket(bucket string) bool {
	return p.Role == domain.AccessRoleAdmin || matchesAny(defaultPatterns(p.BucketPatterns), bucket)
}

// coversPrefix reports whether every key starting with prefix is within the
// principal's prefix patterns, so that listing it reveals nothing else. Only
// "*" and literal "stem*" patterns can prove that; others deny the listing.
func (p Principal) coversPrefix(prefix string) bool {
	if p.Role == domain.AccessRoleAdmin {
		return true
	}
	for _, pattern := range defaultPatterns(p.PrefixPatterns) {
		stem, wildcard := strings.CutSuffix(pattern, "*")
		if pattern == "*" || (wildcard && !strings.ContainsAny(stem, `*?[\`) && strings.HasPrefix(prefix, stem)) {
			return true
		}
	}
	return false
}

func defaultPatterns(patterns []string) []string {
	if len(patterns) == 0 {
		return []string{"*"}
	}
	return patterns
}

func matchesAny(patterns []string, value string) bool {
	for _, pattern := range patterns {
		if pattern == "*" || pattern == value {
			return true
		}
		if matched, err := path.Match(pattern, value); err == nil && matched {
			return true
		}
		if strings.HasSuffix(pattern, "*") && strings.HasPrefix(value, strings.TrimSuffix(pattern, "*")) {
			return true
		}
	}
	return false
}

func (a *Authenticator) presignedCanonicalRequest(r *http.Request, query url.Values, signedHeaders string) (string, bool) {
	canonicalQuery := cloneQueryWithoutSignature(query)
	canonicalHeaders, ok := canonicalHeadersForSignedList(r, signedHeaders)
	if !ok {
		return "", false
	}
	return strings.Join([]string{
		r.Method,
		canonicalURI(r.URL.EscapedPath()),
		canonicalQueryString(canonicalQuery),
		canonicalHeaders,
		signedHeaders,
		"UNSIGNED-PAYLOAD",
	}, "\n"), true
}

func cloneQueryWithoutSignature(query url.Values) url.Values {
	cloned := url.Values{}
	for key, values := range query {
		if key == "X-Amz-Signature" {
			continue
		}
		for _, value := range values {
			cloned.Add(key, value)
		}
	}
	return cloned
}

// payloadHashHeader is the only x-amz-* header accepted without being listed in
// SignedHeaders. With header authentication its value is the payload hash line
// of the canonical request, so the signature already covers it. Presigned
// requests are signed as UNSIGNED-PAYLOAD and the gateway never reads it.
const payloadHashHeader = "x-amz-content-sha256"

// ignoredAmzHeaders are x-amz-* headers that edge proxies add on their own and
// that the gateway never reads, so they neither need to be signed nor change
// what an operation does. Keep this list minimal: never add headers that
// affect behavior (copy-source, metadata-directive, tagging, x-amz-meta-*,
// object-lock-*, bypass-governance-retention, acl, security-token).
var ignoredAmzHeaders = map[string]bool{
	"x-amz-cf-id": true, // CloudFront request id
}

// signedHeadersCoverRequest reports whether host is signed and every x-amz-*
// header on the request is signed. These headers change what an operation does,
// so whoever holds a signed request must not be able to add them.
func signedHeadersCoverRequest(r *http.Request, signedHeaders string) bool {
	signed := map[string]bool{}
	for _, name := range strings.Split(signedHeaders, ";") {
		signed[name] = true
	}
	if !signed["host"] {
		return false
	}
	for name := range r.Header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amz-") || ignoredAmzHeaders[lower] {
			continue
		}
		// Handlers read only the first value while the signature covers all
		// of them, so a repeated header could hide a different effective value.
		if len(r.Header[name]) > 1 {
			return false
		}
		if lower != payloadHashHeader && !signed[lower] {
			return false
		}
	}
	return true
}

func canonicalHeadersForSignedList(r *http.Request, signedHeaders string) (string, bool) {
	parts := strings.Split(signedHeaders, ";")
	if len(parts) == 0 {
		return "", false
	}
	for i := 1; i < len(parts); i++ {
		if parts[i-1] > parts[i] {
			return "", false
		}
	}
	values := map[string]string{"host": r.Host}
	for name, headers := range r.Header {
		lower := strings.ToLower(name)
		cleaned := make([]string, 0, len(headers))
		for _, header := range headers {
			cleaned = append(cleaned, strings.Join(strings.Fields(header), " "))
		}
		values[lower] = strings.Join(cleaned, ",")
	}
	var builder strings.Builder
	for _, part := range parts {
		if part == "" {
			return "", false
		}
		value, ok := values[part]
		if !ok {
			return "", false
		}
		builder.WriteString(part)
		builder.WriteByte(':')
		builder.WriteString(value)
		builder.WriteByte('\n')
	}
	return builder.String(), true
}

func canonicalURI(path string) string {
	if path == "" {
		return "/"
	}
	return path
}

func canonicalQueryString(values url.Values) string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0)
	for _, key := range keys {
		vals := append([]string(nil), values[key]...)
		sort.Strings(vals)
		for _, value := range vals {
			parts = append(parts, awsQueryEscape(key)+"="+awsQueryEscape(value))
		}
	}
	return strings.Join(parts, "&")
}

func awsQueryEscape(value string) string {
	escaped := url.QueryEscape(value)
	escaped = strings.ReplaceAll(escaped, "+", "%20")
	escaped = strings.ReplaceAll(escaped, "%7E", "~")
	return escaped
}

const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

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
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}
