package gateway

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
)

func presignForTest(t *testing.T, auth *Authenticator, method, rawURL string) string {
	t.Helper()
	target, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	signed, ok := auth.PresignURL(method, *target, time.Minute)
	if !ok {
		t.Fatal("PresignURL() failed")
	}
	return signed
}

// presignListForTest signs a presigned request with an explicit signed header
// list, using the header values already present on the request.
func presignListForTest(t *testing.T, auth *Authenticator, request *http.Request, signedHeaders string) {
	t.Helper()
	now := time.Now().UTC()
	date := now.Format("20060102")
	query := request.URL.Query()
	query.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	query.Set("X-Amz-Credential", "ak/"+date+"/auto/s3/aws4_request")
	query.Set("X-Amz-Date", now.Format("20060102T150405Z"))
	query.Set("X-Amz-Expires", "60")
	query.Set("X-Amz-SignedHeaders", signedHeaders)
	canonical, ok := auth.presignedCanonicalRequest(request, query, signedHeaders)
	if !ok {
		t.Fatal("could not build canonical request")
	}
	stringToSign := strings.Join([]string{"AWS4-HMAC-SHA256", now.Format("20060102T150405Z"), date + "/auto/s3/aws4_request", hexSHA256(canonical)}, "\n")
	query.Set("X-Amz-Signature", hex.EncodeToString(hmacSHA256(deriveSigningKey("sk", date, "auto", "s3"), stringToSign)))
	request.URL.RawQuery = query.Encode()
}

// headerSignListForTest applies header SigV4 with an explicit signed header list.
func headerSignListForTest(t *testing.T, auth *Authenticator, request *http.Request, signedHeaders, payloadHash string) {
	t.Helper()
	now := time.Now().UTC()
	date := now.Format("20060102")
	canonical, ok := auth.headerCanonicalRequest(request, signedHeaders)
	if !ok {
		t.Fatal("could not build canonical request")
	}
	scope := date + "/auto/s3/aws4_request"
	stringToSign := strings.Join([]string{"AWS4-HMAC-SHA256", request.Header.Get("X-Amz-Date"), scope, hexSHA256(canonical)}, "\n")
	signature := hex.EncodeToString(hmacSHA256(deriveSigningKey("sk", date, "auto", "s3"), stringToSign))
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=ak/"+scope+", SignedHeaders="+signedHeaders+", Signature="+signature)
	if payloadHash != "" && request.Header.Get("X-Amz-Content-Sha256") != payloadHash {
		t.Fatal("payload hash header must be set before signing")
	}
}

var injectedHeaders = map[string]string{
	"X-Amz-Copy-Source":                   "/images/secret.txt",
	"X-Amz-Metadata-Directive":            "REPLACE",
	"X-Amz-Tagging":                       "a=b",
	"X-Amz-Meta-Owner":                    "mallory",
	"X-Amz-Object-Lock-Mode":              "COMPLIANCE",
	"X-Amz-Object-Lock-Retain-Until-Date": "2099-01-01T00:00:00Z",
	"X-Amz-Object-Lock-Legal-Hold":        "ON",
	"X-Amz-Bypass-Governance-Retention":   "true",
	"X-Amz-Security-Token":                "token",
	"X-Amz-Acl":                           "public-read",
	"X-Amz-Date":                          "20200101T000000Z",
}

func TestPresignedRequestRejectsUnsignedAmzHeaders(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	signed := presignForTest(t, auth, http.MethodPut, "http://bucketmux.local/images/upload.txt")
	for name, value := range injectedHeaders {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPut, signed, nil)
			request.Header.Set(name, value)
			if auth.Authorize(request) {
				t.Errorf("presigned request with unsigned %s was authorized", name)
			}
		})
	}
	t.Run("non canonical header name casing", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPut, signed, nil)
		request.Header["x-AMZ-copy-source"] = []string{"/images/secret.txt"}
		if auth.Authorize(request) {
			t.Error("unsigned header with unusual casing was authorized")
		}
	})
}

func TestPresignedRequestAllowsLegitimateHeaders(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	for name, headers := range map[string]map[string]string{
		"no extra headers":        {},
		"browser headers":         {"Content-Type": "text/plain", "Origin": "http://app.local", "Content-MD5": "x", "X-Amzn-Trace-Id": "Root=1", "Amz-Sdk-Request": "attempt=1"},
		"unsigned payload header": {"X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD"},
		"payload digest header":   {"X-Amz-Content-Sha256": emptyPayloadHash},
	} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPut, presignForTest(t, auth, http.MethodPut, "http://bucketmux.local/images/upload.txt"), nil)
			for header, value := range headers {
				request.Header.Set(header, value)
			}
			if !auth.Authorize(request) {
				t.Error("legitimate presigned request was rejected")
			}
		})
	}
	t.Run("signed amz header", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPut, "http://bucketmux.local/images/upload.txt", nil)
		request.Header.Set("X-Amz-Meta-Owner", "alice")
		presignListForTest(t, auth, request, "host;x-amz-meta-owner")
		if !auth.Authorize(request) {
			t.Error("presigned request with signed x-amz header was rejected")
		}
		request.Header.Set("X-Amz-Meta-Owner", "mallory")
		if auth.Authorize(request) {
			t.Error("tampered signed header was authorized")
		}
	})
}

func TestSigV4RequiresSignedHost(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	t.Run("presigned", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "http://bucketmux.local/images/a.txt", nil)
		request.Header.Set("Content-Type", "text/plain")
		presignListForTest(t, auth, request, "content-type")
		if auth.Authorize(request) {
			t.Error("presigned request without signed host was authorized")
		}
	})
	t.Run("header", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "http://bucketmux.local/images/a.txt", nil)
		request.Header.Set("X-Amz-Date", time.Now().UTC().Format("20060102T150405Z"))
		headerSignListForTest(t, auth, request, "x-amz-date", "")
		if auth.Authorize(request) {
			t.Error("header request without signed host was authorized")
		}
	})
}

func TestHeaderSigV4UnsignedAmzHeaders(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	newRequest := func(t *testing.T) *http.Request {
		t.Helper()
		request := httptest.NewRequest(http.MethodPut, "http://bucketmux.local/images/upload.txt", nil)
		request.Header.Set("X-Amz-Date", time.Now().UTC().Format("20060102T150405Z"))
		request.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		return request
	}
	for name, value := range injectedHeaders {
		if name == "X-Amz-Date" {
			continue // part of the signed set below
		}
		t.Run("injected "+name, func(t *testing.T) {
			request := newRequest(t)
			headerSignListForTest(t, auth, request, "host;x-amz-content-sha256;x-amz-date", "UNSIGNED-PAYLOAD")
			request.Header.Set(name, value)
			if auth.Authorize(request) {
				t.Errorf("request with unsigned %s was authorized", name)
			}
		})
	}
	t.Run("all amz headers signed", func(t *testing.T) {
		request := newRequest(t)
		request.Header.Set("X-Amz-Copy-Source", "/images/source.txt")
		request.Header.Set("X-Amz-User-Agent", "aws-sdk-js/3")
		headerSignListForTest(t, auth, request, "host;x-amz-content-sha256;x-amz-copy-source;x-amz-date;x-amz-user-agent", "UNSIGNED-PAYLOAD")
		if !auth.Authorize(request) {
			t.Error("fully signed request was rejected")
		}
	})
	t.Run("unlisted payload hash stays bound to the signature", func(t *testing.T) {
		request := newRequest(t)
		headerSignListForTest(t, auth, request, "host;x-amz-date", "UNSIGNED-PAYLOAD")
		if !auth.Authorize(request) {
			t.Error("request listing no payload hash header was rejected")
		}
		request.Header.Set("X-Amz-Content-Sha256", emptyPayloadHash)
		if auth.Authorize(request) {
			t.Error("tampered payload hash was authorized")
		}
	})
}

func TestPresignedPUTCannotBeTurnedIntoPrivilegedOperation(t *testing.T) {
	handler, cleanup := newGatewayTestHandler(t)
	defer cleanup()
	serve := func(request *http.Request) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	secret := httptest.NewRequest(http.MethodPut, "/images/secret.txt", strings.NewReader("top-secret"))
	addAuth(secret)
	if response := serve(secret); response.Code != http.StatusOK {
		t.Fatalf("seed status=%d body=%s", response.Code, response.Body.String())
	}
	signed := presignForTest(t, handler.auth, http.MethodPut, "http://bucketmux.local/images/upload.txt")
	for _, header := range []string{"X-Amz-Copy-Source", "X-Amz-Object-Lock-Legal-Hold"} {
		request := httptest.NewRequest(http.MethodPut, signed, strings.NewReader("mine"))
		request.Header.Set(header, injectedHeaders[header])
		if response := serve(request); response.Code != http.StatusForbidden {
			t.Errorf("%s: status=%d body=%s, want 403", header, response.Code, response.Body.String())
		}
		if objectExists(t, handler, "images", "upload.txt") {
			t.Errorf("%s: object was written", header)
		}
	}
	if response := serve(httptest.NewRequest(http.MethodPut, signed, strings.NewReader("mine"))); response.Code != http.StatusOK {
		t.Fatalf("plain presigned PUT status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestRepeatedAmzHeadersAreRejected(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	newRequest := func() *http.Request {
		request := httptest.NewRequest(http.MethodPut, "http://bucketmux.local/images/upload.txt", nil)
		request.Header.Set("X-Amz-Date", time.Now().UTC().Format("20060102T150405Z"))
		request.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		return request
	}
	const signedList = "host;x-amz-content-sha256;x-amz-copy-source;x-amz-date"
	t.Run("header auth, two copy sources", func(t *testing.T) {
		request := newRequest()
		request.Header.Add("X-Amz-Copy-Source", "/images/a.txt")
		request.Header.Add("X-Amz-Copy-Source", "/images/secret.txt")
		headerSignListForTest(t, auth, request, signedList, "UNSIGNED-PAYLOAD")
		if auth.Authorize(request) {
			t.Error("request with repeated X-Amz-Copy-Source was authorized")
		}
	})
	t.Run("presigned, two copy sources", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPut, "http://bucketmux.local/images/upload.txt", nil)
		request.Header.Add("X-Amz-Copy-Source", "/images/a.txt")
		request.Header.Add("X-Amz-Copy-Source", "/images/secret.txt")
		presignListForTest(t, auth, request, "host;x-amz-copy-source")
		if auth.Authorize(request) {
			t.Error("presigned request with repeated X-Amz-Copy-Source was authorized")
		}
	})
	t.Run("single value still works", func(t *testing.T) {
		request := newRequest()
		request.Header.Set("X-Amz-Copy-Source", "/images/a.txt")
		headerSignListForTest(t, auth, request, signedList, "UNSIGNED-PAYLOAD")
		if !auth.Authorize(request) {
			t.Error("request with a single signed X-Amz-Copy-Source was rejected")
		}
	})
}

func TestEdgeProxyAmzHeadersAllowlist(t *testing.T) {
	auth := NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"})
	signed := presignForTest(t, auth, http.MethodGet, "http://bucketmux.local/images/a.txt")
	t.Run("x-amz-cf-id is ignored", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, signed, nil)
		request.Header.Set("X-Amz-Cf-Id", "abc123")
		if !auth.Authorize(request) {
			t.Error("presigned request with CloudFront X-Amz-Cf-Id was rejected")
		}
	})
	t.Run("copy source is still refused", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, signed, nil)
		request.Header.Set("X-Amz-Cf-Id", "abc123")
		request.Header.Set("X-Amz-Copy-Source", "/images/secret.txt")
		if auth.Authorize(request) {
			t.Error("unsigned X-Amz-Copy-Source was authorized")
		}
	})
}
