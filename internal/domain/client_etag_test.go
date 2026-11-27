package domain

import (
	"strings"
	"testing"
)

// Older releases stored a delivery URL as the provider ETag of Cloudinary
// objects. It must never reach S3 clients.
func TestClientETagNeverExposesADeliveryURL(t *testing.T) {
	url := "https://res.cloudinary.com/demo/image/upload/v1/cats/one.jpg"
	legacy := ObjectRecord{ETag: url}
	got := legacy.ClientETag()
	if strings.Contains(got, "http") || strings.Contains(got, "cats") || len(got) < 3 || got[0] != '"' || got[len(got)-1] != '"' {
		t.Fatalf("client etag = %q", got)
	}
	if again := (ObjectRecord{ETag: url}).ClientETag(); again != got {
		t.Fatalf("client etag is not stable: %q and %q", got, again)
	}
	// A 32 digit hexadecimal value would be taken for the MD5 of the content.
	if len(got) == 34 {
		t.Fatalf("client etag %q looks like an MD5", got)
	}
	for etag, want := range map[string]string{`"abc"`: `"abc"`, "": ""} {
		if got := (ObjectRecord{ETag: etag}).ClientETag(); got != want {
			t.Errorf("ClientETag(%q) = %q", etag, got)
		}
	}
	if got := (ObjectRecord{ETag: url, S3ETag: `"md5"`}).ClientETag(); got != `"md5"` {
		t.Errorf("client etag = %q", got)
	}
}
