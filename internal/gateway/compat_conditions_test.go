package gateway

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestConditionalReadPrecedence(t *testing.T) {
	handler := newSafetyHandler(t)
	etag := mustPut(t, handler, "/images/c", "0123456789").Header().Get("ETag")
	modified := serve(handler, http.MethodHead, "/images/c", "").Header().Get("Last-Modified")
	at, err := http.ParseTime(modified)
	if err != nil {
		t.Fatal(err)
	}
	past, future := at.Add(-time.Hour).Format(http.TimeFormat), at.Add(time.Hour).Format(http.TimeFormat)
	for name, tt := range map[string]struct {
		headers headerMap
		status  int
	}{
		"if-match wins over unmodified-since": {headerMap{"If-Match": etag, "If-Unmodified-Since": past}, 200},
		"if-match unquoted":                   {headerMap{"If-Match": strings.Trim(etag, `"`)}, 200},
		"if-match star":                       {headerMap{"If-Match": "*"}, 200},
		"if-match mismatch":                   {headerMap{"If-Match": `"other"`, "If-Unmodified-Since": future}, 412},
		"if-match is a strong comparison":     {headerMap{"If-Match": "W/" + etag}, 412},
		"unmodified since the exact date":     {headerMap{"If-Unmodified-Since": modified}, 200},
		"modified after unmodified-since":     {headerMap{"If-Unmodified-Since": past}, 412},
		"none-match wins over modified-since": {headerMap{"If-None-Match": `"other"`, "If-Modified-Since": future}, 200},
		"none-match hit despite modification": {headerMap{"If-None-Match": etag, "If-Modified-Since": past}, 304},
		"none-match weak and in a list":       {headerMap{"If-None-Match": `"x", W/` + etag}, 304},
		"none-match unquoted":                 {headerMap{"If-None-Match": strings.Trim(etag, `"`)}, 304},
		"none-match star":                     {headerMap{"If-None-Match": "*"}, 304},
		"not modified since the exact date":   {headerMap{"If-Modified-Since": modified}, 304},
		"modified since":                      {headerMap{"If-Modified-Since": past}, 200},
		"invalid dates are ignored":           {headerMap{"If-Modified-Since": "yesterday", "If-Unmodified-Since": "x"}, 200},
		"preconditions come before the range": {headerMap{"If-Match": `"other"`, "Range": "bytes=100-"}, 412},
		"not modified comes before the range": {headerMap{"If-None-Match": etag, "Range": "bytes=0-1"}, 304},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(method+" "+name, func(t *testing.T) {
				response := serve(handler, method, "/images/c", "", tt.headers)
				if response.Code != tt.status {
					t.Fatalf("status=%d, want %d", response.Code, tt.status)
				}
				if tt.status == 304 && (response.Header().Get("ETag") != etag || response.Header().Get("Last-Modified") != modified || response.Body.Len() != 0) {
					t.Fatalf("304 headers=%v", response.Header())
				}
				if tt.status == 412 && method == http.MethodGet && !strings.Contains(response.Body.String(), "<Code>PreconditionFailed</Code>") {
					t.Fatalf("412 body=%s", response.Body.String())
				}
			})
		}
	}
}

func TestRangeRequests(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/r", "0123456789")
	mustPut(t, handler, "/images/zero", "")
	for name, tt := range map[string]struct {
		header, body, contentRange string
		status                     int
	}{
		"first bytes":     {"bytes=0-3", "0123", "bytes 0-3/10", 206},
		"suffix":          {"bytes=-3", "789", "bytes 7-9/10", 206},
		"open end":        {"bytes=8-", "89", "bytes 8-9/10", 206},
		"clamped end":     {"bytes=8-100", "89", "bytes 8-9/10", 206},
		"another unit":    {"items=0-1", "0123456789", "", 200},
		"garbage":         {"bytes=abc", "0123456789", "", 200},
		"reversed":        {"bytes=5-2", "0123456789", "", 200},
		"multiple ranges": {"bytes=0-1,3-4", "0123456789", "", 200},
		"past the end":    {"bytes=10-", "", "bytes */10", 416},
		"empty suffix":    {"bytes=-0", "", "bytes */10", 416},
	} {
		t.Run(name, func(t *testing.T) {
			response := serve(handler, http.MethodGet, "/images/r", "", headerMap{"Range": tt.header})
			if response.Code != tt.status || response.Header().Get("Content-Range") != tt.contentRange {
				t.Fatalf("status=%d range=%q body=%s", response.Code, response.Header().Get("Content-Range"), response.Body.String())
			}
			if tt.status < 300 && response.Body.String() != tt.body {
				t.Fatalf("body=%q", response.Body.String())
			}
			if tt.status == 416 && (!strings.Contains(response.Body.String(), "InvalidRange") || response.Header().Get("Content-Type") != "application/xml") {
				t.Fatalf("416 body=%s headers=%v", response.Body.String(), response.Header())
			}
			head := serve(handler, http.MethodHead, "/images/r", "", headerMap{"Range": tt.header})
			if head.Code != tt.status || head.Header().Get("Content-Range") != tt.contentRange {
				t.Fatalf("HEAD status=%d range=%q", head.Code, head.Header().Get("Content-Range"))
			}
		})
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/zero", "", headerMap{"Range": "bytes=0-"}), http.StatusRequestedRangeNotSatisfiable)
}
