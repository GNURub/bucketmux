package gateway

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
)

type s3ErrorBody struct {
	Code, Message, Resource, RequestId string
}

func decodeError(t *testing.T, response *httptest.ResponseRecorder) s3ErrorBody {
	t.Helper()
	var body s3ErrorBody
	if err := xml.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("status=%d body=%s: %v", response.Code, response.Body.String(), err)
	}
	return body
}

func TestErrorsCarryRequestIDAndResource(t *testing.T) {
	handler := newSafetyHandler(t)
	first := serve(handler, http.MethodGet, "/images/no%20such", "")
	body := decodeError(t, first)
	if body.Resource != "/images/no such" || body.RequestId == "" || body.RequestId != first.Header().Get("X-Amz-Request-Id") {
		t.Fatalf("%+v header=%q", body, first.Header().Get("X-Amz-Request-Id"))
	}
	ok := mustPut(t, handler, "/images/a", "x")
	if id := ok.Header().Get("X-Amz-Request-Id"); id == "" || id == body.RequestId {
		t.Fatalf("request id of a success=%q", id)
	}
}

func TestAuthenticationErrorCodes(t *testing.T) {
	handler := newSafetyHandler(t)
	signedBy := func(access, secret string, at time.Time, expires time.Duration) *httptest.ResponseRecorder {
		signer := NewAuthenticator(config.S3Config{AccessKey: access, SecretKey: secret, Region: "auto"})
		signer.now = func() time.Time { return at }
		target, _ := url.Parse("http://example.com/images/a")
		signed, _ := signer.PresignURL(http.MethodGet, *target, expires)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, signed, nil))
		return response
	}
	header := func(access, date string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodGet, "/images/a", nil)
		request.Header.Set("X-Amz-Date", date)
		request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+access+"/"+date[:8]+"/auto/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=00")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	now := time.Now().UTC()
	stamp := now.Format("20060102T150405Z")
	for name, tt := range map[string]struct {
		response *httptest.ResponseRecorder
		code     string
	}{
		"unknown key presigned":  {signedBy("nobody", "sk", now, time.Minute), "InvalidAccessKeyId"},
		"wrong secret presigned": {signedBy("ak", "wrong", now, time.Minute), "SignatureDoesNotMatch"},
		"expired presigned":      {signedBy("ak", "sk", now.Add(-time.Hour), time.Minute), "AccessDenied"},
		"unknown key header":     {header("nobody", stamp), "InvalidAccessKeyId"},
		"wrong signature":        {header("ak", stamp), "SignatureDoesNotMatch"},
		"clock skew":             {header("ak", now.Add(-time.Hour).Format("20060102T150405Z")), "RequestTimeTooSkewed"},
		"wrong simple secret":    {serve(handler, http.MethodGet, "/images/a", "", headerMap{"X-S3LS-Secret-Key": "no"}), "AccessDenied"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := decodeError(t, tt.response); tt.response.Code != http.StatusForbidden || got.Code != tt.code {
				t.Fatalf("status=%d code=%s, want %s", tt.response.Code, got.Code, tt.code)
			}
		})
	}
	anonymous := httptest.NewRecorder()
	handler.ServeHTTP(anonymous, httptest.NewRequest(http.MethodGet, "/images/a", nil))
	if decodeError(t, anonymous).Code != "AccessDenied" {
		t.Fatal(anonymous.Body.String())
	}
}

// Server failures must not describe the file system or the provider.
func TestErrorsHideInternals(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/lost", "x")
	dataDir := handler.svc.Config.Server.DataDir
	if err := filepath.WalkDir(filepath.Join(dataDir, "objects"), func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		return os.Remove(path)
	}); err != nil {
		t.Fatal(err)
	}
	for _, response := range []*httptest.ResponseRecorder{
		serve(handler, http.MethodGet, "/images/lost", ""),
		serve(handler, http.MethodPut, "/images/copy", "", headerMap{"X-Amz-Copy-Source": "/images/lost"}),
	} {
		body := decodeError(t, response)
		if response.Code != http.StatusInternalServerError || body.Code != "InternalError" || strings.Contains(response.Body.String(), dataDir) || strings.Contains(response.Body.String(), "local") || body.RequestId == "" {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
	}
}

func TestClientMistakesAreClientErrors(t *testing.T) {
	handler := newSafetyHandler(t)
	uploadID := startUpload(t, handler, "/images/a")
	for _, target := range []string{"/images/a?partNumber=0&uploadId=" + uploadID, "/images/a?partNumber=10001&uploadId=" + uploadID} {
		expectStatus(t, serve(handler, http.MethodPut, target, "x"), http.StatusBadRequest, "<Code>InvalidArgument</Code>")
	}
	expectStatus(t, serve(handler, http.MethodPut, "/images/bad", "x", headerMap{"X-Amz-Tagging": "%zz"}), http.StatusBadRequest, "<Code>InvalidArgument</Code>")
}

func TestCORSAllowsSDKHeadersAndExposesValidators(t *testing.T) {
	handler := newSafetyHandler(t)
	requested := "authorization,amz-sdk-invocation-id,amz-sdk-request,x-amz-user-agent,x-amz-meta-owner,x-amz-checksum-crc32,cache-control,content-disposition,range"
	preflight := httptest.NewRequest(http.MethodOptions, "/images/a", nil)
	preflight.Header.Set("Origin", "https://app.example")
	preflight.Header.Set("Access-Control-Request-Method", "PUT")
	preflight.Header.Set("Access-Control-Request-Headers", requested)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, preflight)
	allowed := strings.ToLower(response.Header().Get("Access-Control-Allow-Headers"))
	for _, name := range strings.Split(requested, ",") {
		if !strings.Contains(allowed, name) {
			t.Fatalf("preflight does not allow %s: %s", name, allowed)
		}
	}
	exposed := response.Header().Get("Access-Control-Expose-Headers")
	for _, name := range []string{"ETag", "Last-Modified", "X-Amz-Request-Id", "X-Amz-Delete-Marker", "X-Amz-Tagging-Count", "Content-Disposition", "Accept-Ranges", "X-Amz-Checksum-Crc32", "X-Amz-Version-Id"} {
		if !strings.Contains(exposed, name) {
			t.Fatalf("not exposed: %s in %s", name, exposed)
		}
	}
}
