package provider

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

func s3Record(stored domain.StoredObject) domain.ObjectRecord {
	return domain.ObjectRecord{ProviderAccountID: stored.ProviderAccountID, RemoteBucket: stored.RemoteBucket, RemoteKey: stored.RemoteKey, Size: stored.Size}
}

func patterned(size int) []byte {
	data := make([]byte, size)
	for index := range data {
		data[index] = byte(index % 251)
	}
	return data
}

// opaqueReader hides every capability of a reader, as a replication stream does.
type opaqueReader struct{ io.Reader }

func readAll(t *testing.T, adapter Adapter, account domain.ProviderAccount, record domain.ObjectRecord) []byte {
	t.Helper()
	body, _, err := adapter.Get(t.Context(), account, record)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestS3CompatRoundTripsKeysThatNeedStrictEncoding(t *testing.T) {
	_, server := newFakeS3(t)
	account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", nil)
	adapter := NewS3CompatAdapter()
	for _, key := range []string{"folder/a b+c$d.txt", "x=1&y=(2)!*'.bin", "ñ/@:;,[]"} {
		t.Run(key, func(t *testing.T) {
			stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: key, Size: 5}, strings.NewReader("hello"))
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if got := readAll(t, adapter, account, s3Record(stored)); string(got) != "hello" {
				t.Fatalf("body = %q", got)
			}
			if err := adapter.Delete(t.Context(), account, s3Record(stored)); err != nil {
				t.Fatalf("Delete: %v", err)
			}
		})
	}
	t.Run("listing prefix with a space and a plus", func(t *testing.T) {
		if _, err := adapter.ListObjects(t.Context(), account, "bucket", "a b+c/", "t+k =", 10); err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
	})
}

func TestS3CompatUploadsAnEmptyObjectWithAContentLength(t *testing.T) {
	fake, server := newFakeS3(t)
	account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", nil)
	adapter := NewS3CompatAdapter()
	stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "empty", Size: 0}, opaqueReader{strings.NewReader("")})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if data, ok := fake.objects["/bucket/empty"]; !ok || len(data) != 0 || stored.Size != 0 {
		t.Fatalf("object = %q stored = %+v", data, stored)
	}
}

func TestS3CompatMultipartAboveTheThreshold(t *testing.T) {
	const part = 5 << 20
	settings := map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}
	for name, tt := range map[string]struct{ size, parts int }{
		"at the threshold stays single": {part, 0},
		"two full parts and a tail":     {2*part + 17, 3},
		"exact multiple":                {2 * part, 2},
	} {
		t.Run(name, func(t *testing.T) {
			fake, server := newFakeS3(t)
			account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", settings)
			adapter := NewS3CompatAdapter()
			data := patterned(tt.size)
			stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: int64(tt.size), ContentType: "video/mp4", ChecksumSHA256: "sum"}, opaqueReader{bytes.NewReader(data)})
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			if got := fake.count("part"); got != tt.parts {
				t.Fatalf("parts = %d, want %d (calls %v)", got, tt.parts, fake.calls)
			}
			if !bytes.Equal(fake.objects["/bucket/big"], data) || stored.Size != int64(tt.size) || stored.ChecksumSHA256 != "sum" || stored.ETag == "" {
				t.Fatalf("stored = %+v, %d bytes", stored, len(fake.objects["/bucket/big"]))
			}
			if got := fake.metadata["/bucket/big"].Get("Content-Type"); got != "video/mp4" {
				t.Fatalf("content type = %q", got)
			}
			if got := fake.metadata["/bucket/big"].Get("X-Amz-Meta-Bucketmux-Sha256"); got != "sum" {
				t.Fatalf("checksum metadata = %q", got)
			}
		})
	}
}

func TestS3CompatMultipartIsAbortedOnFailure(t *testing.T) {
	const part = 5 << 20
	settings := map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}
	for name, tt := range map[string]struct {
		size int
		body int
		fail func(http.ResponseWriter, *http.Request) bool
		kind FailureKind
	}{
		"part rejected": {size: part + 1, body: part + 1, kind: FailureThrottled, fail: func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Get("partNumber") != "2" {
				return false
			}
			s3Fail(w, http.StatusServiceUnavailable, "SlowDown")
			return true
		}},
		"error inside a 200 completion": {size: part + 1, body: part + 1, kind: FailureUnavailable, fail: func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method != http.MethodPost || !r.URL.Query().Has("uploadId") {
				return false
			}
			s3Fail(w, http.StatusOK, "InternalError")
			return true
		}},
		"body shorter than declared": {size: 2 * part, body: part + 9},
		"body longer than declared":  {size: part + 1, body: part + 2},
	} {
		t.Run(name, func(t *testing.T) {
			fake, server := newFakeS3(t)
			fake.fail = tt.fail
			account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", settings)
			_, err := NewS3CompatAdapter().Put(t.Context(), account, domain.PutObjectInput{Key: "big", Size: int64(tt.size)}, opaqueReader{bytes.NewReader(patterned(tt.body))})
			if err == nil {
				t.Fatal("expected the upload to fail")
			}
			if kind, _, _ := Failure(err); tt.kind != "" && kind != tt.kind {
				t.Errorf("kind = %q, want %q: %v", kind, tt.kind, err)
			}
			calls, pending, exists := fake.state("/bucket/big")
			if fake.count("create") != 1 || fake.count("abort") != 1 || pending != 0 {
				t.Errorf("calls = %v, pending uploads = %d", calls, pending)
			}
			if exists {
				t.Error("a failed upload must not create the object")
			}
		})
	}
}

func TestS3CompatAccountsOfTheSameKindStayIndependent(t *testing.T) {
	_, serverA := newFakeS3(t)
	fakeB, serverB := newFakeS3(t)
	adapter := NewS3CompatAdapter()
	a := fakeS3Account(serverA.URL, "key-a", "secret-a", "one", nil)
	b := fakeS3Account(serverB.URL, "key-b", "secret-b", "two", nil)
	var wg sync.WaitGroup
	for _, account := range []domain.ProviderAccount{a, b, a, b} {
		wg.Go(func() {
			if _, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "k", Size: 1}, strings.NewReader("x")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, ok := fakeB.objects["/two/k"]; !ok {
		t.Fatal("second account did not receive its own object")
	}
}

func TestS3CompatControlRequestsTimeOut(t *testing.T) {
	fake, server := newFakeS3(t)
	release := make(chan struct{})
	defer close(release)
	fake.fail = func(_ http.ResponseWriter, r *http.Request) bool {
		select {
		case <-release:
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
		return true
	}
	account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", map[string]string{"request_timeout_seconds": "1"})
	started := time.Now()
	err := NewS3CompatAdapter().Delete(t.Context(), account, domain.ObjectRecord{RemoteBucket: "bucket", RemoteKey: "k"})
	if kind, _, ok := Failure(err); !ok || kind != FailureUnavailable {
		t.Fatalf("error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("delete took %s", elapsed)
	}
}

type pacedReader struct {
	chunks int
	pause  time.Duration
}

func (r *pacedReader) Read(p []byte) (int, error) {
	if r.chunks == 0 {
		return 0, io.EOF
	}
	time.Sleep(r.pause)
	r.chunks--
	p[0] = 'x'
	return 1, nil
}

// A transfer that keeps making progress may take longer than every timeout.
func TestS3CompatTimeoutsDoNotCutLongTransfers(t *testing.T) {
	fake, server := newFakeS3(t)
	account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", map[string]string{"request_timeout_seconds": "1", "stall_timeout_seconds": "1"})
	adapter := NewS3CompatAdapter()
	if _, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "slow", Size: 4}, &pacedReader{chunks: 4, pause: 400 * time.Millisecond}); err != nil {
		t.Fatalf("slow but progressing upload: %v", err)
	}
	if string(fake.objects["/bucket/slow"]) != "xxxx" {
		t.Fatalf("object = %q", fake.objects["/bucket/slow"])
	}
	body, _, err := adapter.Get(t.Context(), account, domain.ObjectRecord{RemoteBucket: "bucket", RemoteKey: "slow"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	// A reader that pauses between reads is a slow client, not a stalled provider.
	buffer := make([]byte, 2)
	if _, err := io.ReadFull(body, buffer); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	rest, err := io.ReadAll(body)
	if err != nil || string(rest) != "xx" {
		t.Fatalf("rest = %q, %v", rest, err)
	}
}

func TestS3CompatStalledDownloadFails(t *testing.T) {
	fake, server := newFakeS3(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fake.fail = func(w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, "begin")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		case <-time.After(6 * time.Second):
		}
		return true
	}
	account := fakeS3Account(server.URL, "key-a", "secret-a", "bucket", map[string]string{"stall_timeout_seconds": "1"})
	body, _, err := NewS3CompatAdapter().Get(t.Context(), account, domain.ObjectRecord{RemoteBucket: "bucket", RemoteKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	started := time.Now()
	if _, err := io.ReadAll(body); err == nil {
		t.Fatal("expected a stalled download to fail")
	}
	if elapsed := time.Since(started); elapsed > 4*time.Second {
		t.Fatalf("stall detected after %s", elapsed)
	}
}
