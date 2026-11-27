package provider

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

type failingTransport struct{ err error }

func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

// Errors and health messages are logged, stored and shown, so they must not
// carry the credentials that URLs hold.
func TestProviderErrorsDoNotCarryURLSecrets(t *testing.T) {
	cause := errors.New("connection refused")
	client := &http.Client{Transport: failingTransport{cause}}
	const secret = "TOPSECRET"
	cloudinary := NewCloudinaryAdapterWithClient(client)
	azure := NewAzureBlobAdapter()
	azure.client = client
	s3 := NewS3CompatAdapter()
	s3.client = client
	vercel := NewVercelBlobAdapter()
	vercel.client = client
	delivery := domain.ObjectRecord{RemoteKey: "k", ETag: "https://res.cloudinary.com/demo/raw/authenticated/s--" + secret + "--/v1/" + secret + "-id?__cld_token__=" + secret}
	blob := domain.ObjectRecord{Bucket: "b", Key: "k", RemoteBucket: "container", RemoteKey: "k", Size: 1}
	account := func(kind domain.ProviderKind, endpoint string) domain.ProviderAccount {
		return domain.ProviderAccount{ID: "p", Kind: kind, Endpoint: endpoint, Bucket: "container", AccessKey: "account", SecretKey: "a2V5", Settings: map[string]string{"cloud_name": "demo"}}
	}
	signed := "https://storage.example/base?sv=2024-01-01&sig=" + secret + "&X-Amz-Signature=" + secret
	withUser := "https://" + secret + ":" + secret + "@storage.example"
	unparsable := "https://storage.example/%zz?sig=" + secret
	type adapterCase struct {
		name    string
		adapter Adapter
		account domain.ProviderAccount
		object  domain.ObjectRecord
	}
	cases := []adapterCase{{"cloudinary delivery", cloudinary, account(domain.ProviderKindCloudinary, ""), delivery}}
	for label, endpoint := range map[string]string{"signed query": signed, "user info": withUser, "unparsable": unparsable} {
		cases = append(cases,
			adapterCase{"azure " + label, azure, account(domain.ProviderKindAzureBlob, endpoint), blob},
			adapterCase{"s3 " + label, s3, account(domain.ProviderKindS3Compat, endpoint), blob},
			adapterCase{"vercel " + label, vercel, account(domain.ProviderKindVercelBlob, endpoint), blob})
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			messages := map[string]string{}
			record := func(operation string, err error) {
				if err != nil {
					messages[operation] = err.Error()
				}
			}
			body, _, err := tt.adapter.Get(ctx, tt.account, tt.object)
			if body != nil {
				_ = body.Close()
			}
			record("get", err)
			_, err = tt.adapter.Head(ctx, tt.account, tt.object)
			record("head", err)
			_, err = tt.adapter.Put(ctx, tt.account, domain.PutObjectInput{Bucket: "b", Key: "k", RemoteKey: "bucketmux-blobs/v1/x/y", Size: 1}, strings.NewReader("x"))
			record("put", err)
			record("delete", tt.adapter.Delete(ctx, tt.account, tt.object))
			messages["health"] = tt.adapter.Health(ctx, tt.account).Message
			for operation, message := range messages {
				if strings.Contains(message, secret) {
					t.Errorf("%s leaks the secret: %s", operation, message)
				}
			}
		})
	}
	t.Run("the cause and the failure kind survive", func(t *testing.T) {
		_, _, err := cloudinary.Get(context.Background(), account(domain.ProviderKindCloudinary, ""), delivery)
		kind, _, ok := Failure(err)
		if !errors.Is(err, cause) || !ok || kind != FailureUnavailable || !strings.Contains(err.Error(), "res.cloudinary.com") || !strings.Contains(err.Error(), "connection refused") {
			t.Fatalf("err=%v kind=%q", err, kind)
		}
	})
	t.Run("a response body that echoes a signed URL", func(t *testing.T) {
		response := &http.Response{StatusCode: 403, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}
		err := HTTPError("get object", response, "denied for https://storage.example/o?X-Amz-Signature="+secret+"&X-Amz-Credential="+secret+" and ?sig="+secret)
		if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "denied for https://storage.example/o") {
			t.Fatalf("err=%v", err)
		}
	})
}
