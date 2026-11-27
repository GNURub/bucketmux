package provider

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestS3CompatDeleteTreatsOnlyAMissingKeyAsDone(t *testing.T) {
	for name, tt := range map[string]struct {
		status int
		body   string
		ok     bool
	}{
		"deleted":                           {http.StatusNoContent, "", true},
		"missing key":                       {http.StatusNotFound, "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>", true},
		"missing bucket":                    {http.StatusNotFound, "<Error><Code>NoSuchBucket</Code><Message>gone</Message></Error>", false},
		"bare not found":                    {http.StatusNotFound, "", false},
		"key named in an unrelated message": {http.StatusNotFound, "<Error><Code>NoSuchBucket</Code><Message>NoSuchKey</Message></Error>", false},
		"denied":                            {http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer server.Close()
			account := domain.ProviderAccount{Endpoint: server.URL, Bucket: "rb", AccessKey: "a", SecretKey: "b"}
			err := NewS3CompatAdapter().Delete(t.Context(), account, domain.ObjectRecord{RemoteBucket: "rb", RemoteKey: "k"})
			if (err == nil) != tt.ok {
				t.Errorf("Delete() error = %v, want success=%v", err, tt.ok)
			}
		})
	}
}
