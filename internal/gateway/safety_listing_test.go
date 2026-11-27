package gateway

import (
	"net/http"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/domain"
)

func TestListingAuthorization(t *testing.T) {
	handler := newSafetyHandler(t)
	for _, key := range []string{"public/a.txt", "public/sub/b.txt", "PUBLIC/upper.txt", "private/secret.txt", "my_dir/x", "myXdir/leak"} {
		mustPut(t, handler, "/images/"+key, "x")
	}
	if err := handler.svc.Store.UpsertBucket(t.Context(), domain.Bucket{Name: "hidden"}); err != nil {
		t.Fatal(err)
	}
	reader := credentialHeaders(t, handler, app.AccessCredentialInput{Role: domain.AccessRoleReadOnly, BucketPatterns: []string{"images"}, PrefixPatterns: []string{"public/*", "my_dir/*"}})

	t.Run("object route cannot list", func(t *testing.T) {
		response := serve(handler, http.MethodGet, "/images/public/a.txt?list-type=2", "", reader)
		if response.Code == http.StatusOK || strings.Contains(response.Body.String(), "secret") {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
	})
	for _, query := range []string{"list-type=2", "", "list-type=2&prefix=", "prefix=pub", "list-type=2&prefix=public", "list-type=2&prefix=private/", "versions", "versions&prefix=private/"} {
		t.Run("denied "+query, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodGet, "/images?"+query, "", reader), http.StatusForbidden, "AccessDenied")
		})
	}
	for _, query := range []string{"list-type=2&prefix=public/", "prefix=public/sub/", "versions&prefix=public/"} {
		t.Run("allowed "+query, func(t *testing.T) {
			expectStatus(t, serve(handler, http.MethodGet, "/images?"+query, "", reader), http.StatusOK)
		})
	}
	t.Run("results stay inside the authorized prefix", func(t *testing.T) {
		for _, prefix := range []string{"public/", "my_dir/"} {
			response := serve(handler, http.MethodGet, "/images?list-type=2&prefix="+prefix, "", reader)
			for _, leaked := range []string{"PUBLIC/", "myXdir"} {
				if strings.Contains(response.Body.String(), leaked) {
					t.Errorf("prefix %s leaked %s: %s", prefix, leaked, response.Body.String())
				}
			}
		}
	})
	t.Run("list buckets is filtered", func(t *testing.T) {
		response := serve(handler, http.MethodGet, "/", "", reader)
		expectStatus(t, response, http.StatusOK, "<Name>images</Name>")
		if strings.Contains(response.Body.String(), "hidden") {
			t.Fatalf("out of scope bucket listed: %s", response.Body.String())
		}
		expectStatus(t, serve(handler, http.MethodGet, "/", ""), http.StatusOK, "<Name>images</Name>", "<Name>hidden</Name>")
	})
}
