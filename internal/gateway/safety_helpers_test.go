package gateway

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

type headerMap = map[string]string

// exactHeader returns the values stored under exactly this spelling. User
// metadata is sent in lower case, which Header.Get cannot tell apart.
func exactHeader(header http.Header, spelling string) []string {
	for name, values := range header {
		if name == spelling {
			return values
		}
	}
	return nil
}

func newSafetyHandler(t *testing.T) *Handler {
	t.Helper()
	handler, cleanup := newGatewayTestHandler(t)
	t.Cleanup(cleanup)
	return handler
}

func serve(handler http.Handler, method, target, body string, headers ...headerMap) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	addAuth(request)
	for _, set := range headers {
		for name, value := range set {
			request.Header.Set(name, value)
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func expectStatus(t *testing.T, response *httptest.ResponseRecorder, status int, fragments ...string) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("status=%d, want %d; body=%.600s", response.Code, status, response.Body.String())
	}
	for _, fragment := range fragments {
		if !strings.Contains(response.Body.String(), fragment) {
			t.Fatalf("body does not contain %q: %.600s", fragment, response.Body.String())
		}
	}
}

// drainCleanups runs the physical deletes that requests leave to the cleanup
// worker, so that what is read afterwards survived them.
func drainCleanups(t *testing.T, handler *Handler) {
	t.Helper()
	if err := handler.svc.RunDueBlobCleanups(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
}

func expectObject(t *testing.T, handler http.Handler, target, body string) {
	t.Helper()
	response := serve(handler, http.MethodGet, target, "")
	if response.Code != http.StatusOK || response.Body.String() != body {
		t.Fatalf("GET %s status=%d body=%.200q, want %.200q", target, response.Code, response.Body.String(), body)
	}
}

func mustPut(t *testing.T, handler http.Handler, target, body string, headers ...headerMap) *httptest.ResponseRecorder {
	t.Helper()
	response := serve(handler, http.MethodPut, target, body, headers...)
	expectStatus(t, response, http.StatusOK)
	return response
}

func credentialHeaders(t *testing.T, handler *Handler, input app.AccessCredentialInput) headerMap {
	t.Helper()
	if input.Name == "" {
		input.Name = "scoped"
	}
	if input.Role == "" {
		input.Role = domain.AccessRoleReadWrite
	}
	input.Enabled = true
	created, err := handler.svc.CreateAccessCredential(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	return headerMap{"X-S3LS-Access-Key": created.Credential.AccessKey, "X-S3LS-Secret-Key": created.SecretKey}
}

func startUpload(t *testing.T, handler http.Handler, target string) string {
	t.Helper()
	response := serve(handler, http.MethodPost, target+"?uploads", "")
	var created initiateMultipartUploadResult
	if err := xml.Unmarshal(response.Body.Bytes(), &created); err != nil || created.UploadID == "" {
		t.Fatalf("create upload status=%d body=%s err=%v", response.Code, response.Body.String(), err)
	}
	return created.UploadID
}
