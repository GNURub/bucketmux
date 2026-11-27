package provider

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// The vectors are the header-based authentication examples of the Amazon S3 API
// reference ("Signature Calculations for the Authorization Header").
func TestS3SignatureMatchesAWSExamples(t *testing.T) {
	account := domain.ProviderAccount{AccessKey: "AKIAIOSFODNN7EXAMPLE", SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", Region: "us-east-1"}
	signedAt := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	for name, tt := range map[string]struct {
		method, url, payloadHash string
		headers                  map[string]string
		signature                string
	}{
		"get object with range": {http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", emptyPayloadHash,
			map[string]string{"Range": "bytes=0-9"}, "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"},
		"put object with a reserved character": {http.MethodPut, "https://examplebucket.s3.amazonaws.com/test$file.text", "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
			map[string]string{"Date": "Fri, 24 May 2013 00:00:00 GMT", "X-Amz-Storage-Class": "REDUCED_REDUNDANCY"}, "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"},
		"get bucket lifecycle": {http.MethodGet, "https://examplebucket.s3.amazonaws.com/?lifecycle", emptyPayloadHash,
			nil, "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"},
		"list objects": {http.MethodGet, "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", emptyPayloadHash,
			nil, "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"},
	} {
		t.Run(name, func(t *testing.T) {
			request, err := http.NewRequest(tt.method, tt.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			for header, value := range tt.headers {
				request.Header.Set(header, value)
			}
			signRequestAt(request, account, tt.payloadHash, signedAt)
			if got := request.Header.Get("Authorization"); !strings.HasSuffix(got, "Signature="+tt.signature) {
				t.Errorf("Authorization = %q, want signature %s", got, tt.signature)
			}
		})
	}
}
