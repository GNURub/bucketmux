package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

type postUpload struct {
	accessKey, secretKey string
	// conditions are added after the three signing field conditions.
	conditions []any
	// omitSigningConditions drops the named signing field conditions.
	omitSigningConditions []string
	fields                [][2]string
	// fileContentType is the Content-Type of the multipart file part itself.
	fileContentType string
}

func (u postUpload) send(t *testing.T, handler http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	now := time.Now().UTC()
	date := now.Format("20060102")
	signing := [][2]string{
		{"x-amz-algorithm", "AWS4-HMAC-SHA256"},
		{"x-amz-credential", u.accessKey + "/" + date + "/auto/s3/aws4_request"},
		{"x-amz-date", now.Format("20060102T150405Z")},
	}
	conditions := []any{}
	for _, field := range signing {
		omitted := false
		for _, name := range u.omitSigningConditions {
			omitted = omitted || name == field[0]
		}
		if !omitted {
			conditions = append(conditions, map[string]string{field[0]: field[1]})
		}
	}
	conditions = append(conditions, u.conditions...)
	document, err := json.Marshal(map[string]any{"expiration": now.Add(10 * time.Minute).Format(time.RFC3339), "conditions": conditions})
	if err != nil {
		t.Fatal(err)
	}
	policy := base64.StdEncoding.EncodeToString(document)
	signature := hex.EncodeToString(hmacSHA256(deriveSigningKey(u.secretKey, date, "auto", "s3"), policy))
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	all := append(append([][2]string{}, signing...), u.fields...)
	all = append(all, [2]string{"policy", policy}, [2]string{"x-amz-signature", signature})
	for _, field := range all {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			t.Fatal(err)
		}
	}
	partHeader := textproto.MIMEHeader{}
	partHeader.Set("Content-Disposition", `form-data; name="file"; filename="photo.txt"`)
	if u.fileContentType != "" {
		partHeader.Set("Content-Type", u.fileContentType)
	} else {
		partHeader.Set("Content-Type", "application/octet-stream")
	}
	file, err := writer.CreatePart(partHeader)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte("posted"))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, target, &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func objectExists(t *testing.T, handler *Handler, bucket, key string) bool {
	t.Helper()
	_, err := handler.svc.HeadObject(t.Context(), bucket, key)
	return err == nil
}

func newDocumentsWriter(t *testing.T) (*Handler, app.CreatedAccessCredential) {
	t.Helper()
	handler, cleanup := newGatewayTestHandler(t)
	t.Cleanup(cleanup)
	if err := handler.svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "documents"}); err != nil {
		t.Fatal(err)
	}
	created, err := handler.svc.CreateAccessCredential(t.Context(), app.AccessCredentialInput{Name: "Documents writer", Role: domain.AccessRoleReadWrite, BucketPatterns: []string{"documents"}, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return handler, created
}

func TestPostPolicyAuthorizesTheBucketActuallyWritten(t *testing.T) {
	handler, writer := newDocumentsWriter(t)
	scoped := postUpload{
		accessKey: writer.Credential.AccessKey, secretKey: writer.SecretKey,
		conditions: []any{map[string]string{"bucket": "documents"}, map[string]string{"key": "stolen.txt"}},
		fields:     [][2]string{{"key", "stolen.txt"}, {"bucket", "documents"}},
	}
	for _, name := range []string{"bucket", "Bucket", "BUCKET"} {
		t.Run(name, func(t *testing.T) {
			upload := scoped
			upload.fields = [][2]string{{"key", "stolen.txt"}, {name, "documents"}}
			response := upload.send(t, handler, "/images")
			if response.Code != http.StatusForbidden {
				t.Errorf("status=%d body=%s, want 403", response.Code, response.Body.String())
			}
			if objectExists(t, handler, "images", "stolen.txt") {
				t.Error("a credential scoped to documents wrote into images")
			}
		})
	}
	t.Run("legitimate scoped upload", func(t *testing.T) {
		response := scoped.send(t, handler, "/documents")
		if response.Code != http.StatusNoContent || !objectExists(t, handler, "documents", "stolen.txt") {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
	})
}

func TestPostPolicyConditionCoverage(t *testing.T) {
	bucket := map[string]string{"bucket": "images"}
	key := []any{"starts-with", "$key", "browser/"}
	base := [][2]string{{"key", "browser/${filename}"}}
	with := func(extra ...[2]string) [][2]string { return append(append([][2]string{}, base...), extra...) }
	root := postUpload{accessKey: "ak", secretKey: "sk", conditions: []any{bucket, key}, fields: base}

	type testCase struct {
		name   string
		change func(*postUpload)
		status int
	}
	cases := []testCase{
		{name: "no bucket or key conditions", change: func(u *postUpload) { u.conditions = nil }},
		{name: "empty conditions", change: func(u *postUpload) {
			u.conditions, u.omitSigningConditions = nil, []string{"x-amz-algorithm", "x-amz-credential", "x-amz-date"}
		}},
		{name: "missing bucket condition", change: func(u *postUpload) { u.conditions = []any{key} }},
		{name: "missing key condition", change: func(u *postUpload) { u.conditions = []any{bucket} }},
		{name: "empty condition object", change: func(u *postUpload) { u.conditions = []any{map[string]string{}, key} }},
		{name: "bucket prefix match is not supported", change: func(u *postUpload) { u.conditions = []any{[]any{"starts-with", "$bucket", ""}, key} }},
		{name: "bucket condition for another bucket", change: func(u *postUpload) { u.conditions = []any{map[string]string{"bucket": "documents"}, key} }},
		{name: "content-length-range covers no field", change: func(u *postUpload) { u.conditions = []any{bucket, []any{"content-length-range", 1, 100}} }},
	}
	for _, name := range []string{"x-amz-algorithm", "x-amz-credential", "x-amz-date"} {
		cases = append(cases, testCase{name: "uncovered " + name, change: func(u *postUpload) { u.omitSigningConditions = []string{name} }})
	}
	for _, field := range [][2]string{
		{"Content-Type", "text/html"}, {"x-amz-meta-owner", "mallory"}, {"x-amz-tagging", "a=b"},
		{"success_action_status", "201"}, {"success_action_redirect", "http://evil.test/"}, {"acl", "public-read"},
		{"x-amz-security-token", "token"}, {"x-ignore", "almost the exempt prefix"},
	} {
		cases = append(cases, testCase{name: "uncovered field " + field[0], change: func(u *postUpload) { u.fields = with(field) }})
	}
	cases = append(cases,
		testCase{name: "repeated field", status: http.StatusBadRequest, change: func(u *postUpload) { u.fields = with([2]string{"key", "private/other.txt"}) }},
		testCase{name: "field repeated in another case", status: http.StatusBadRequest, change: func(u *postUpload) { u.fields = with([2]string{"Key", "private/other.txt"}) }},

		testCase{name: "boto3 shape without bucket field", status: http.StatusNoContent, change: func(*postUpload) {}},
		testCase{name: "AWS JS SDK shape with bucket field", status: http.StatusNoContent, change: func(u *postUpload) { u.fields = with([2]string{"bucket", "images"}) }},
		testCase{name: "eq operator for bucket and exact key", status: http.StatusNoContent, change: func(u *postUpload) {
			u.conditions = []any{[]any{"eq", "$bucket", "images"}, map[string]string{"key": "browser/photo.txt"}}
		}},
		testCase{name: "x-ignore fields are exempt", status: http.StatusNoContent, change: func(u *postUpload) { u.fields = with([2]string{"X-Ignore-Tracking", "1"}) }},
		testCase{name: "covered optional fields", status: http.StatusCreated, change: func(u *postUpload) {
			u.conditions = []any{bucket, key, []any{"starts-with", "$Content-Type", ""}, map[string]string{"X-Amz-Meta-Owner": "alice"}, map[string]string{"success_action_status": "201"}, []any{"content-length-range", 1, 100}}
			u.fields = with([2]string{"Content-Type", "text/plain"}, [2]string{"x-amz-meta-owner", "alice"}, [2]string{"success_action_status", "201"})
		}},
	)
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			handler, cleanup := newGatewayTestHandler(t)
			defer cleanup()
			upload := root
			test.change(&upload)
			want := test.status
			if want == 0 {
				want = http.StatusForbidden
			}
			response := upload.send(t, handler, "/images")
			if response.Code != want {
				t.Errorf("status=%d body=%s, want %d", response.Code, response.Body.String(), want)
			}
			if stored := objectExists(t, handler, "images", "browser/photo.txt"); stored != (want < 300) {
				t.Errorf("object stored=%v with expected status %d", stored, want)
			}
		})
	}
}

func TestPostPolicyIgnoresFilePartContentType(t *testing.T) {
	bucket := map[string]string{"bucket": "images"}
	key := map[string]string{"key": "browser/photo.txt"}
	base := [][2]string{{"key", "browser/photo.txt"}}
	stored := func(t *testing.T, upload postUpload) string {
		t.Helper()
		handler, cleanup := newGatewayTestHandler(t)
		defer cleanup()
		response := upload.send(t, handler, "/images")
		if response.Code != http.StatusNoContent {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
		object, err := handler.svc.HeadObject(t.Context(), "images", "browser/photo.txt")
		if err != nil {
			t.Fatal(err)
		}
		return object.ContentType
	}
	t.Run("part header is not trusted without a content-type condition", func(t *testing.T) {
		got := stored(t, postUpload{accessKey: "ak", secretKey: "sk", conditions: []any{bucket, key}, fields: base, fileContentType: "text/html"})
		if got != "application/octet-stream" {
			t.Errorf("stored content type = %q, want application/octet-stream", got)
		}
	})
	t.Run("covered content-type form field is honored", func(t *testing.T) {
		got := stored(t, postUpload{accessKey: "ak", secretKey: "sk",
			conditions: []any{bucket, key, map[string]string{"Content-Type": "image/png"}},
			fields:     append(append([][2]string{}, base...), [2]string{"Content-Type", "image/png"}), fileContentType: "text/html"})
		if got != "image/png" {
			t.Errorf("stored content type = %q, want image/png", got)
		}
	})
}
