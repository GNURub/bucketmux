package provider

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func vercelAccount(settings map[string]string) domain.ProviderAccount {
	return domain.ProviderAccount{ID: "vercel", Kind: domain.ProviderKindVercelBlob, Bucket: "vercel", SecretKey: "vercel_blob_rw_store123_secret", Enabled: true, Settings: settings}
}

type recordedRequest struct {
	method, host, path string
	query              url.Values
	header             http.Header
	length             int64
	body               []byte
}

// recordingVercel answers like the Blob API and delivery hosts and keeps every
// request, so tests can check where the token went.
type recordingVercel struct {
	requests []recordedRequest
	respond  func(recordedRequest) *http.Response
}

func (v *recordingVercel) adapter() *VercelBlobAdapter {
	adapter := NewVercelBlobAdapter()
	adapter.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var body []byte
		if r.Body != nil {
			var err error
			if body, err = io.ReadAll(r.Body); err != nil {
				return nil, err
			}
		}
		recorded := recordedRequest{method: r.Method, host: r.URL.Host, path: r.URL.Path, query: r.URL.Query(), header: r.Header.Clone(), length: r.ContentLength, body: body}
		v.requests = append(v.requests, recorded)
		return v.respond(recorded), nil
	})}
	return adapter
}

func vercelOK(recordedRequest) *http.Response {
	return jsonResponse(http.StatusOK, map[string]string{"etag": `"e"`})
}

func vercelError(status int, code string) *http.Response {
	return jsonResponse(status, map[string]any{"error": map[string]string{"code": code, "message": code}})
}

func TestVercelBlobDefaultsToPrivateAccess(t *testing.T) {
	fake := &recordingVercel{respond: vercelOK}
	if _, err := fake.adapter().Put(t.Context(), vercelAccount(nil), domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	put := fake.requests[0]
	if got := put.header.Get("X-Vercel-Blob-Access"); got != "private" {
		t.Errorf("access = %q", got)
	}
	if got := put.header.Get("X-Api-Version"); got != "13" {
		t.Errorf("api version = %q", got)
	}
	if got := put.header.Get("X-Vercel-Blob-Store-Id"); got != "store123" {
		t.Errorf("store id = %q", got)
	}
}

func TestVercelBlobRejectsAnInvalidAccessValue(t *testing.T) {
	fake := &recordingVercel{respond: vercelOK}
	adapter := fake.adapter()
	account := vercelAccount(map[string]string{"access": "pubic"})
	if _, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x")); err == nil {
		t.Error("expected the upload to be refused")
	}
	if health := adapter.Health(t.Context(), account); health.Status != domain.ProviderHealthUnhealthy {
		t.Errorf("health = %+v", health)
	}
	if len(fake.requests) != 0 {
		t.Errorf("requests = %+v", fake.requests)
	}
}

// Accounts configured before private became the default have no access setting
// and a public store. Their blobs must stay readable.
func TestVercelBlobWithoutAnAccessSettingStillReadsPublicBlobs(t *testing.T) {
	respond := func(r recordedRequest) *http.Response {
		if r.host == "store123.public.blob.vercel-storage.com" {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, ContentLength: 3, Body: io.NopCloser(strings.NewReader("cat"))}
		}
		return vercelError(http.StatusNotFound, "not_found")
	}
	record := domain.ObjectRecord{RemoteKey: "folder/cat.txt", Size: 3}
	t.Run("implicit", func(t *testing.T) {
		fake := &recordingVercel{respond: respond}
		body, _, err := fake.adapter().Get(t.Context(), vercelAccount(nil), record)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(body)
		_ = body.Close()
		if string(data) != "cat" || fake.requests[0].host != "store123.private.blob.vercel-storage.com" {
			t.Fatalf("data = %q, requests = %+v", data, fake.requests)
		}
	})
	t.Run("explicit private never falls back", func(t *testing.T) {
		fake := &recordingVercel{respond: respond}
		_, _, err := fake.adapter().Get(t.Context(), vercelAccount(map[string]string{"access": "private"}), record)
		if !IsNotFound(err) || len(fake.requests) != 1 {
			t.Fatalf("err = %v, requests = %d", err, len(fake.requests))
		}
	})
}

func TestVercelBlobSendsTheTokenOnlyToAllowedHosts(t *testing.T) {
	serve := func(recordedRequest) *http.Response {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("x"))}
	}
	for name, tt := range map[string]struct {
		settings  map[string]string
		endpoint  string
		requested bool
		token     bool
	}{
		"store host":                 {settings: map[string]string{"access": "private", "blob_base_url": "https://store123.private.blob.vercel-storage.com"}, requested: true, token: true},
		"api origin override":        {settings: map[string]string{"access": "private", "blob_base_url": "https://api.test/blob"}, endpoint: "https://api.test/api/blob", requested: true, token: true},
		"public custom domain":       {settings: map[string]string{"access": "public", "blob_base_url": "https://cdn.example.com"}, requested: true},
		"implicit custom domain":     {settings: map[string]string{"blob_base_url": "https://cdn.example.com"}, requested: true},
		"suffix lookalike":           {settings: map[string]string{"access": "public", "blob_base_url": "https://evilblob.vercel-storage.com.example.com"}, requested: true},
		"plain http store host":      {settings: map[string]string{"access": "public", "blob_base_url": "http://store123.public.blob.vercel-storage.com"}, requested: true},
		"private on a foreign host":  {settings: map[string]string{"access": "private", "blob_base_url": "https://cdn.example.com"}},
		"userinfo spoofs the suffix": {settings: map[string]string{"access": "private", "blob_base_url": "https://x.blob.vercel-storage.com@evil.example.com"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &recordingVercel{respond: serve}
			account := vercelAccount(tt.settings)
			account.Endpoint = tt.endpoint
			body, _, err := fake.adapter().Get(t.Context(), account, domain.ObjectRecord{RemoteKey: "k"})
			if err == nil {
				_ = body.Close()
			}
			if !tt.requested {
				if err == nil || len(fake.requests) != 0 {
					t.Fatalf("err = %v, requests = %+v", err, fake.requests)
				}
				return
			}
			if err != nil || len(fake.requests) != 1 {
				t.Fatalf("err = %v, requests = %d", err, len(fake.requests))
			}
			if got := fake.requests[0].header.Get("Authorization") != ""; got != tt.token {
				t.Errorf("token sent = %v, want %v", got, tt.token)
			}
		})
	}
}

// Blobs under generated keys are never overwritten. Older keys were, so a
// private read of one must skip the CDN cache.
func TestVercelBlobPrivateReadsSkipTheCacheOnlyForMutableKeys(t *testing.T) {
	generated, err := NewBlobKey("images")
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct{ access, key, cache string }{
		"private legacy key":    {"private", "folder/cat.txt", "0"},
		"private generated key": {"private", generated, ""},
		"public legacy key":     {"public", "folder/cat.txt", ""},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &recordingVercel{respond: vercelOK}
			body, _, err := fake.adapter().Get(t.Context(), vercelAccount(map[string]string{"access": tt.access}), domain.ObjectRecord{RemoteKey: tt.key})
			if err != nil {
				t.Fatal(err)
			}
			_ = body.Close()
			if got := fake.requests[0].query.Get("cache"); got != tt.cache {
				t.Errorf("cache = %q, want %q", got, tt.cache)
			}
		})
	}
}

func TestVercelBlobErrorsAreTyped(t *testing.T) {
	record := domain.ObjectRecord{RemoteKey: "k"}
	for name, tt := range map[string]struct {
		status   int
		code     string
		kind     FailureKind
		notFound bool
	}{
		"forbidden":     {403, "forbidden", FailureCredentials, false},
		"suspended":     {403, "store_suspended", FailureCredentials, false},
		"missing store": {404, "store_not_found", FailureCredentials, false},
		"rate limited":  {429, "rate_limited", FailureThrottled, false},
		"unavailable":   {503, "service_unavailable", FailureUnavailable, false},
		"server error":  {500, "unknown_error", FailureUnavailable, false},
		"missing blob":  {404, "not_found", FailurePermanent, true},
		"rejected":      {400, "bad_request", FailurePermanent, false},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &recordingVercel{respond: func(recordedRequest) *http.Response { return vercelError(tt.status, tt.code) }}
			adapter := fake.adapter()
			account := vercelAccount(map[string]string{"access": "private"})
			_, putErr := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x"))
			_, headErr := adapter.Head(t.Context(), account, record)
			for operation, err := range map[string]error{"put": putErr, "head": headErr} {
				if kind, _, ok := Failure(err); !ok || kind != tt.kind {
					t.Errorf("%s kind = %q (%v), want %q", operation, kind, err, tt.kind)
				}
				if IsNotFound(err) != tt.notFound {
					t.Errorf("%s IsNotFound = %v: %v", operation, !tt.notFound, err)
				}
			}
			deleteErr := adapter.Delete(t.Context(), account, record)
			if (deleteErr == nil) != tt.notFound {
				t.Errorf("delete error = %v", deleteErr)
			}
		})
	}
}

func TestVercelBlobTransportFailureIsUnavailable(t *testing.T) {
	adapter := NewVercelBlobAdapter()
	adapter.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF })}
	_, err := adapter.Put(t.Context(), vercelAccount(nil), domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x"))
	if kind, _, ok := Failure(err); !ok || kind != FailureUnavailable {
		t.Fatalf("err = %v", err)
	}
}

func TestVercelBlobUsesNoWholeRequestTimeout(t *testing.T) {
	if timeout := NewVercelBlobAdapter().client.Timeout; timeout != 0 {
		t.Errorf("vercel client timeout %s cuts long transfers", timeout)
	}
	if timeout := NewCloudinaryAdapter().client.Timeout; timeout != 0 {
		t.Errorf("cloudinary client timeout %s cuts long transfers", timeout)
	}
}

func TestVercelBlobUploadsLargeFilesInParts(t *testing.T) {
	const part = 5 << 20
	var uploaded bytes.Buffer
	var completed []map[string]any
	fake := &recordingVercel{}
	fake.respond = func(r recordedRequest) *http.Response {
		switch r.header.Get("X-Mpu-Action") {
		case "create":
			return jsonResponse(http.StatusOK, map[string]string{"key": "internal key/ñ", "uploadId": "up-1"})
		case "upload":
			if r.length != int64(len(r.body)) {
				return vercelError(http.StatusBadRequest, "bad_request")
			}
			uploaded.Write(r.body)
			return jsonResponse(http.StatusOK, map[string]string{"etag": "p" + r.header.Get("X-Mpu-Part-Number")})
		case "complete":
			_ = json.Unmarshal(r.body, &completed)
			return jsonResponse(http.StatusOK, map[string]string{"pathname": r.query.Get("pathname"), "etag": "whole"})
		}
		return vercelError(http.StatusBadRequest, "bad_request")
	}
	account := vercelAccount(map[string]string{"access": "private", "multipart_threshold_bytes": strconv.Itoa(part), "multipart_part_size_bytes": strconv.Itoa(part)})
	data := patterned(2*part + 1)
	stored, err := fake.adapter().Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: int64(len(data)), ContentType: "video/mp4"}, opaqueReader{bytes.NewReader(data)})
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, request := range fake.requests {
		actions = append(actions, request.header.Get("X-Mpu-Action"))
		if request.method != http.MethodPost || !strings.HasSuffix(request.path, "/mpu") || request.query.Get("pathname") != "big" || request.header.Get("X-Vercel-Blob-Access") != "private" {
			t.Fatalf("request = %+v", request)
		}
		if action := request.header.Get("X-Mpu-Action"); action != "create" {
			if request.header.Get("X-Mpu-Upload-Id") != "up-1" || request.header.Get("X-Mpu-Key") != "internal%20key%2F%C3%B1" {
				t.Fatalf("%s headers = %v", action, request.header)
			}
		}
	}
	if !slices.Equal(actions, []string{"create", "upload", "upload", "upload", "complete"}) {
		t.Fatalf("actions = %v", actions)
	}
	if !bytes.Equal(uploaded.Bytes(), data) || len(completed) != 3 || completed[2]["etag"] != "p3" || completed[2]["partNumber"] != float64(3) || stored.ETag != "whole" || stored.Size != int64(len(data)) {
		t.Fatalf("completed = %v, stored = %+v", completed, stored)
	}
}

func TestVercelBlobFailedPartDoesNotComplete(t *testing.T) {
	fake := &recordingVercel{}
	fake.respond = func(r recordedRequest) *http.Response {
		if r.header.Get("X-Mpu-Action") == "create" {
			return jsonResponse(http.StatusOK, map[string]string{"key": "k", "uploadId": "u"})
		}
		return vercelError(http.StatusTooManyRequests, "rate_limited")
	}
	account := vercelAccount(map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"})
	_, err := fake.adapter().Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: 6 << 20}, bytes.NewReader(patterned(6<<20)))
	if kind, _, _ := Failure(err); kind != FailureThrottled || len(fake.requests) != 2 {
		t.Fatalf("err = %v, requests = %d", err, len(fake.requests))
	}
}

func TestVercelBlobControlRequestsTimeOut(t *testing.T) {
	adapter := NewVercelBlobAdapter()
	adapter.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-time.After(4 * time.Second):
			return jsonResponse(http.StatusOK, map[string]string{}), nil
		}
	})}
	err := adapter.Delete(t.Context(), vercelAccount(map[string]string{"request_timeout_seconds": "1"}), domain.ObjectRecord{RemoteKey: "k"})
	if kind, _, ok := Failure(err); !ok || kind != FailureUnavailable {
		t.Fatalf("err = %v", err)
	}
}
