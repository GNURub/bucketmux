package gateway

import (
	"net/http"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestCreateExistingBucketKeepsSettings(t *testing.T) {
	handler := newSafetyHandler(t)
	settings := domain.Bucket{Name: "images", VersioningEnabled: true, ObjectLockEnabled: true, DefaultRetentionMode: "GOVERNANCE", DefaultRetentionDays: 3, TrashEnabled: true, TrashRetentionDays: 9}
	if err := handler.svc.Store.UpsertBucket(t.Context(), settings); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, serve(handler, http.MethodPut, "/images", ""), http.StatusConflict, "<Code>BucketAlreadyOwnedByYou</Code>")
	got, err := handler.svc.Store.GetBucket(t.Context(), "images")
	if err != nil {
		t.Fatal(err)
	}
	if !got.VersioningEnabled || !got.ObjectLockEnabled || got.DefaultRetentionDays != 3 || !got.TrashEnabled || got.TrashRetentionDays != 9 {
		t.Fatalf("bucket settings were reset: %+v", got)
	}
}

func TestCreateBucketIsAtomic(t *testing.T) {
	handler := newSafetyHandler(t)
	var wait sync.WaitGroup
	codes := make([]int, 16)
	for i := range codes {
		wait.Go(func() { codes[i] = serve(handler, http.MethodPut, "/racing", "").Code })
	}
	wait.Wait()
	created := 0
	for _, code := range codes {
		switch code {
		case http.StatusOK:
			created++
		case http.StatusConflict:
		default:
			t.Errorf("unexpected status %d", code)
		}
	}
	if created != 1 {
		t.Fatalf("created %d times, codes=%v", created, codes)
	}
}

func TestCreateBucketRejectsBodiesThatAreNotABucketConfiguration(t *testing.T) {
	rejected := map[string]struct {
		body    string
		headers headerMap
	}{
		"object bytes":        {body: "this is a virtual-host style object upload"},
		"other xml":           {body: "<Tagging></Tagging>"},
		"truncated":           {body: "<CreateBucketConfiguration>"},
		"trailing data":       {body: "<CreateBucketConfiguration></CreateBucketConfiguration>payload"},
		"leading data":        {body: "payload<CreateBucketConfiguration></CreateBucketConfiguration>"},
		"second document":     {body: "<CreateBucketConfiguration/><CreateBucketConfiguration/>"},
		"oversized":           {body: "<CreateBucketConfiguration><LocationConstraint>" + string(make([]byte, 70000)) + "</LocationConstraint></CreateBucketConfiguration>"},
		"copy source header":  {headers: headerMap{"X-Amz-Copy-Source": "/images/a"}},
		"object meta headers": {headers: headerMap{"X-Amz-Meta-Owner": "me"}},
	}
	for name, tt := range rejected {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			response := serve(handler, http.MethodPut, "/obj.txt", tt.body, tt.headers)
			if response.Code < 400 || response.Code == http.StatusConflict {
				t.Errorf("status=%d body=%s, want rejection", response.Code, response.Body.String())
			}
			if _, err := handler.svc.Store.GetBucket(t.Context(), "obj.txt"); err == nil {
				t.Error("bucket was created")
			}
		})
	}
	for name, body := range map[string]string{
		"empty": "",
		"sdk":   "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>eu-west-1</LocationConstraint></CreateBucketConfiguration>\n",
		"bare":  "<CreateBucketConfiguration/>",
	} {
		t.Run("accepts "+name, func(t *testing.T) {
			expectStatus(t, serve(newSafetyHandler(t), http.MethodPut, "/fresh", body), http.StatusOK)
		})
	}
	t.Run("object lock header", func(t *testing.T) {
		handler := newSafetyHandler(t)
		expectStatus(t, serve(handler, http.MethodPut, "/vault", "", headerMap{"X-Amz-Bucket-Object-Lock-Enabled": "true"}), http.StatusOK)
		got, err := handler.svc.Store.GetBucket(t.Context(), "vault")
		if err != nil || !got.ObjectLockEnabled || !got.VersioningEnabled {
			t.Fatalf("bucket=%+v err=%v, want object lock and versioning", got, err)
		}
	})
}
