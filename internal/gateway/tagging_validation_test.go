package gateway

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// Presigned query parameters and POST form fields become object tags, so they
// have the limits of the x-amz-tagging header.
func TestTagsOutsideTheLimitsAreRefusedHoweverTheyArrive(t *testing.T) {
	var many []string
	for i := range 11 {
		many = append(many, "k"+strconv.Itoa(i)+"=v")
	}
	tests := map[string]string{
		"eleven tags":    strings.Join(many, "&"),
		"duplicate key":  "a=1&a=2",
		"empty key":      "=v",
		"long key":       strings.Repeat("k", 129) + "=v",
		"long value":     "k=" + strings.Repeat("v", 257),
		"broken escape":  "k=%zz",
		"semicolon pair": "a=1;b=2",
	}
	for name, tagging := range tests {
		t.Run(name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			response := presigned(t, handler, http.MethodPut, "/images/presigned", url.Values{"x-amz-tagging": {tagging}}, "data")
			expectStatus(t, response, http.StatusBadRequest, "InvalidArgument")
			body, contentType := postUploadBody(t, map[string]string{"key": "posted", "x-amz-tagging": tagging}, "data")
			posted, _ := postForm(handler, body, contentType)
			expectStatus(t, posted, http.StatusBadRequest, "InvalidArgument")
			for _, key := range []string{"presigned", "posted"} {
				expectStatus(t, serve(handler, http.MethodGet, "/images/"+key, ""), http.StatusNotFound)
			}
		})
	}
	t.Run("valid tags are stored", func(t *testing.T) {
		handler := newSafetyHandler(t)
		expectStatus(t, presigned(t, handler, http.MethodPut, "/images/presigned", url.Values{"x-amz-tagging": {"a=1&b=two%20words"}}, "data"), http.StatusOK)
		body, contentType := postUploadBody(t, map[string]string{"key": "posted", "x-amz-tagging": "a=1&b=two%20words"}, "data")
		if posted, _ := postForm(handler, body, contentType); posted.Code >= 300 {
			t.Fatalf("status=%d %s", posted.Code, posted.Body.String())
		}
		for _, key := range []string{"presigned", "posted"} {
			expectStatus(t, serve(handler, http.MethodGet, "/images/"+key+"?tagging", ""), http.StatusOK, "<Value>two words</Value>")
		}
	})
}
