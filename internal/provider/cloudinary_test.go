package provider

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func cloudinaryAccount(settings map[string]string) domain.ProviderAccount {
	return domain.ProviderAccount{ID: "cld", Kind: domain.ProviderKindCloudinary, Bucket: "demo", AccessKey: "key", SecretKey: "secret", Enabled: true, Settings: settings}
}

type cloudinaryCall struct {
	method, url string
	fields      map[string]string
	file        []byte
}

// fakeCloudinary verifies upload API signatures the way the official SDK builds
// them and keeps assets per resource type: image and raw assets with the same
// public ID are different assets.
type fakeCloudinary struct {
	t      *testing.T
	assets map[string][]byte
	calls  []cloudinaryCall
	fail   func(cloudinaryCall) *http.Response
}

func (f *fakeCloudinary) adapter() *CloudinaryAdapter {
	adapter := NewCloudinaryAdapter()
	adapter.client = &http.Client{Transport: roundTripFunc(f.roundTrip)}
	return adapter
}

func (f *fakeCloudinary) roundTrip(r *http.Request) (*http.Response, error) {
	call := cloudinaryCall{method: r.Method, url: r.URL.String(), fields: map[string]string{}}
	if r.Method == http.MethodPost {
		mediaType, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if mediaType == "multipart/form-data" {
			reader := multipart.NewReader(r.Body, params["boundary"])
			for {
				part, err := reader.NextPart()
				if err == io.EOF {
					break
				}
				if err != nil {
					return nil, err
				}
				data, err := io.ReadAll(part)
				if err != nil {
					return nil, err
				}
				if part.FormName() == "file" {
					call.file = data
				} else {
					call.fields[part.FormName()] = string(data)
				}
			}
		} else {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			values, err := url.ParseQuery(string(data))
			if err != nil {
				return nil, err
			}
			for name := range values {
				call.fields[name] = values.Get(name)
			}
		}
	}
	f.calls = append(f.calls, call)
	if f.fail != nil {
		if response := f.fail(call); response != nil {
			return response, nil
		}
	}
	segments := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if r.Method != http.MethodPost {
		// Delivery: /<cloud>/<resource type>/<type>/...
		for key, data := range f.assets {
			resource, publicID, _ := strings.Cut(key, "|")
			kind, id, _ := strings.Cut(publicID, "|")
			if segments[1] == resource && segments[2] == kind && strings.HasSuffix(r.URL.Path, "/"+id) {
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, ContentLength: int64(len(data)), Body: io.NopCloser(strings.NewReader(string(data)))}, nil
			}
		}
		return jsonResponse(http.StatusNotFound, nil), nil
	}
	var signed []string
	for name, value := range call.fields {
		if name != "api_key" && name != "signature" {
			signed = append(signed, name+"="+strings.ReplaceAll(value, "&", "%26"))
		}
	}
	sort.Strings(signed)
	sum := sha1.Sum([]byte(strings.Join(signed, "&") + "secret"))
	if call.fields["signature"] != hex.EncodeToString(sum[:]) || call.fields["api_key"] != "key" {
		return jsonResponse(http.StatusUnauthorized, map[string]any{"error": map[string]string{"message": "Invalid Signature"}}), nil
	}
	resource, action := segments[2], segments[3]
	kind := call.fields["type"]
	if kind == "" {
		kind = "upload"
	}
	publicID := call.fields["public_id"]
	key := resource + "|" + kind + "|" + publicID
	if action == "destroy" {
		if _, ok := f.assets[key]; !ok {
			return jsonResponse(http.StatusOK, map[string]string{"result": "not found"}), nil
		}
		delete(f.assets, key)
		return jsonResponse(http.StatusOK, map[string]string{"result": "ok"}), nil
	}
	if resource == "image" && !strings.HasPrefix(string(call.file), "\x89PNG") {
		return jsonResponse(http.StatusBadRequest, map[string]any{"error": map[string]string{"message": "Invalid image file"}}), nil
	}
	f.assets[key] = call.file
	return jsonResponse(http.StatusOK, map[string]any{"public_id": publicID, "resource_type": resource, "type": kind, "bytes": len(call.file), "version": 17,
		"secure_url": "https://res.cloudinary.com/demo/" + resource + "/" + kind + "/v17/" + publicID}), nil
}

func newFakeCloudinary(t *testing.T) *fakeCloudinary {
	return &fakeCloudinary{t: t, assets: map[string][]byte{}}
}

func cloudinaryRecord(stored domain.StoredObject) domain.ObjectRecord {
	record := s3Record(stored)
	record.ETag = stored.ETag
	return record
}

func TestCloudinaryStoresGenericObjectsAsRawAssets(t *testing.T) {
	fake := newFakeCloudinary(t)
	adapter, account := fake.adapter(), cloudinaryAccount(nil)
	key, err := NewBlobKey("docs")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "a.txt", RemoteKey: key, Size: 5, ContentType: "text/plain"}, strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if !strings.Contains(fake.calls[0].url, "/v1_1/demo/raw/upload") || stored.RemoteKey != key || stored.Size != 5 {
		t.Fatalf("url = %s, stored = %+v", fake.calls[0].url, stored)
	}
	if got := readAll(t, adapter, account, cloudinaryRecord(stored)); string(got) != "hello" {
		t.Fatalf("body = %q", got)
	}
	// Cleanup records carry no delivery URL.
	if err := adapter.Delete(t.Context(), account, domain.ObjectRecord{RemoteBucket: "demo", RemoteKey: key}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	destroy := fake.calls[len(fake.calls)-1]
	if len(fake.assets) != 0 || !strings.HasSuffix(destroy.url, "/raw/destroy") || destroy.fields["invalidate"] != "true" {
		t.Fatalf("assets = %d, destroy = %+v", len(fake.assets), destroy)
	}
	if err := adapter.Delete(t.Context(), account, domain.ObjectRecord{RemoteBucket: "demo", RemoteKey: key}); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
}

// Assets uploaded by earlier releases are image assets and must stay readable
// and deletable, with or without their delivery URL.
func TestCloudinaryKeepsExistingImageAssets(t *testing.T) {
	for name, delivery := range map[string]string{
		"with delivery url": "https://res.cloudinary.com/demo/image/upload/v1/cats/one",
		"cleanup record":    "",
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeCloudinary(t)
			fake.assets["image|upload|cats/one"] = []byte("\x89PNG")
			adapter, account := fake.adapter(), cloudinaryAccount(nil)
			record := domain.ObjectRecord{RemoteBucket: "demo", RemoteKey: "cats/one", ETag: delivery}
			if delivery != "" {
				if got := readAll(t, adapter, account, record); string(got) != "\x89PNG" {
					t.Fatalf("body = %q", got)
				}
			}
			if err := adapter.Delete(t.Context(), account, record); err != nil || len(fake.assets) != 0 {
				t.Fatalf("Delete = %v, assets = %d", err, len(fake.assets))
			}
		})
	}
}

func TestCloudinaryAuthenticatedDelivery(t *testing.T) {
	fake := newFakeCloudinary(t)
	adapter, account := fake.adapter(), cloudinaryAccount(map[string]string{"delivery_type": "authenticated"})
	stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "k", RemoteKey: "dir/secret", Size: 1}, strings.NewReader("x"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if fake.calls[0].fields["type"] != "authenticated" {
		t.Fatalf("fields = %v", fake.calls[0].fields)
	}
	if got := readAll(t, adapter, account, cloudinaryRecord(stored)); string(got) != "x" {
		t.Fatalf("body = %q", got)
	}
	// Signed delivery URL as built by the official SDK: the first eight
	// characters of base64(sha1(public_id + secret)), URL safe.
	sum := sha1.Sum([]byte("dir/secretsecret"))
	signature := "s--" + base64.URLEncoding.EncodeToString(sum[:])[:8] + "--"
	want := "https://res.cloudinary.com/demo/raw/authenticated/" + signature + "/v17/dir/secret"
	if got := fake.calls[len(fake.calls)-1].url; got != want {
		t.Fatalf("delivery url = %s, want %s", got, want)
	}
	if err := adapter.Delete(t.Context(), account, domain.ObjectRecord{RemoteBucket: "demo", RemoteKey: "dir/secret"}); err != nil || len(fake.assets) != 0 {
		t.Fatalf("Delete = %v, assets = %d", err, len(fake.assets))
	}
}

func TestCloudinaryRefusesWhatItCannotStoreFaithfully(t *testing.T) {
	for name, tt := range map[string]struct {
		key      string
		settings map[string]string
	}{
		"too long":         {key: strings.Repeat("a", 256)},
		"reserved":         {key: "what?"},
		"ampersand":        {key: "a&type=upload"},
		"trailing slash":   {key: "a/ "},
		"unknown delivery": {key: "fine", settings: map[string]string{"delivery_type": "secret"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeCloudinary(t)
			_, err := fake.adapter().Put(t.Context(), cloudinaryAccount(tt.settings), domain.PutObjectInput{Key: "k", RemoteKey: tt.key, Size: 1}, strings.NewReader("x"))
			if err == nil || len(fake.calls) != 0 {
				t.Fatalf("err = %v, calls = %d", err, len(fake.calls))
			}
		})
	}
	t.Run("size reported differs", func(t *testing.T) {
		fake := newFakeCloudinary(t)
		fake.fail = func(cloudinaryCall) *http.Response {
			return jsonResponse(http.StatusOK, map[string]any{"public_id": "k", "bytes": 3, "secure_url": "https://res.cloudinary.com/demo/raw/upload/v1/k"})
		}
		if _, err := fake.adapter().Put(t.Context(), cloudinaryAccount(nil), domain.PutObjectInput{Key: "k", Size: 5}, strings.NewReader("hello")); err == nil {
			t.Fatal("expected an error")
		}
	})
}

func TestCloudinaryErrorsAreTyped(t *testing.T) {
	for status, kind := range map[int]FailureKind{401: FailureCredentials, 420: FailureThrottled, 429: FailureThrottled, 500: FailureUnavailable, 400: FailurePermanent} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			fake := newFakeCloudinary(t)
			fake.fail = func(cloudinaryCall) *http.Response {
				return jsonResponse(status, map[string]any{"error": map[string]string{"message": "nope"}})
			}
			adapter, account := fake.adapter(), cloudinaryAccount(nil)
			record := domain.ObjectRecord{RemoteKey: "k", ETag: "https://res.cloudinary.com/demo/raw/upload/v1/k"}
			_, putErr := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x"))
			_, _, getErr := adapter.Get(t.Context(), account, record)
			_, headErr := adapter.Head(t.Context(), account, record)
			for operation, err := range map[string]error{"put": putErr, "get": getErr, "head": headErr, "delete": adapter.Delete(t.Context(), account, record)} {
				if got, _, _ := Failure(err); got != kind {
					t.Errorf("%s kind = %q (%v), want %q", operation, got, err, kind)
				}
			}
		})
	}
	t.Run("transport", func(t *testing.T) {
		adapter := NewCloudinaryAdapter()
		adapter.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF })}
		err := adapter.Delete(t.Context(), cloudinaryAccount(nil), domain.ObjectRecord{RemoteKey: "k"})
		if got, _, _ := Failure(err); got != FailureUnavailable {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("destroy reports another result", func(t *testing.T) {
		fake := newFakeCloudinary(t)
		fake.fail = func(cloudinaryCall) *http.Response {
			return jsonResponse(http.StatusOK, map[string]string{"result": "error"})
		}
		if err := fake.adapter().Delete(t.Context(), cloudinaryAccount(nil), domain.ObjectRecord{RemoteKey: "k"}); err == nil || !slices.ContainsFunc(fake.calls, func(c cloudinaryCall) bool { return strings.HasSuffix(c.url, "destroy") }) {
			t.Fatalf("err = %v", err)
		}
	})
}
