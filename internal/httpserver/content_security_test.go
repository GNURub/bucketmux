package httpserver

import (
	"bytes"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/gateway"
)

func directives(policy string) map[string][]string {
	result := map[string][]string{}
	for _, directive := range strings.Split(policy, ";") {
		if fields := strings.Fields(directive); len(fields) > 0 {
			result[fields[0]] = fields[1:]
		}
	}
	return result
}

// expectSandboxed fails unless a browser would treat the response as a document
// without scripts and outside the origin of the admin UI.
func expectSandboxed(t *testing.T, name string, response *http.Response) {
	t.Helper()
	policies := response.Header.Values("Content-Security-Policy")
	if len(policies) != 1 {
		t.Fatalf("%s: policies=%q", name, policies)
	}
	sandbox, ok := directives(policies[0])["sandbox"]
	if !ok || slices.Contains(sandbox, "allow-scripts") || slices.Contains(sandbox, "allow-same-origin") {
		t.Errorf("%s: policy %q does not sandbox the object", name, policies[0])
	}
	if response.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("%s: nosniff is missing", name)
	}
}

// Anyone who can upload chooses the bytes and the content type of an object,
// which is served from the origin of the admin UI.
func TestObjectResponsesCannotRunScriptsInTheAdminOrigin(t *testing.T) {
	server := newRoutingServer(t)
	const page = "<script>fetch('/admin/api/providers')</script>"
	if response, body := fetch(t, server, http.MethodPut, "/images?versioning", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>", true); response.StatusCode != 200 {
		t.Fatal(body)
	}
	put, body := fetch(t, server, http.MethodPut, "/images/x.html", page, true)
	if put.StatusCode != 200 {
		t.Fatal(body)
	}
	version := put.Header.Get("X-Amz-Version-Id")
	target, err := url.Parse(server.URL + "/images/x.html?response-content-type=text%2Fhtml")
	if err != nil {
		t.Fatal(err)
	}
	signed, ok := gateway.NewAuthenticator(config.S3Config{AccessKey: "ak", SecretKey: "sk"}).PresignURL(http.MethodGet, *target, time.Minute)
	if !ok {
		t.Fatal("presign failed")
	}
	requests := []struct {
		name, method, path string
		status             int
		authenticated      bool
		rangeHeader        string
	}{
		{name: "get", method: http.MethodGet, path: "/images/x.html", status: 200, authenticated: true},
		{name: "head", method: http.MethodHead, path: "/images/x.html", status: 200, authenticated: true},
		{name: "version", method: http.MethodGet, path: "/images/x.html?versionId=" + version, status: 200, authenticated: true},
		{name: "override", method: http.MethodGet, path: "/images/x.html?response-content-type=text%2Fhtml", status: 200, authenticated: true},
		{name: "presigned", method: http.MethodGet, path: strings.TrimPrefix(signed, server.URL), status: 200},
		{name: "range", method: http.MethodGet, path: "/images/x.html", status: 206, authenticated: true, rangeHeader: "bytes=0-3"},
		{name: "listing", method: http.MethodGet, path: "/images?list-type=2", status: 200, authenticated: true},
		{name: "error", method: http.MethodGet, path: "/images/missing", status: 404, authenticated: true},
	}
	for _, tt := range requests {
		request, err := http.NewRequest(tt.method, server.URL+tt.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tt.authenticated {
			request.Header.Set("X-S3LS-Access-Key", "ak")
			request.Header.Set("X-S3LS-Secret-Key", "sk")
		}
		if tt.rangeHeader != "" {
			request.Header.Set("Range", tt.rangeHeader)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != tt.status {
			t.Fatalf("%s: status=%d", tt.name, response.StatusCode)
		}
		expectSandboxed(t, tt.name, response)
		if tt.status < 300 && response.Header.Get("Access-Control-Allow-Origin") != "*" {
			t.Errorf("%s: CORS headers changed: %v", tt.name, response.Header)
		}
	}
}

// The admin page loads exactly the scripts its policy names.
func TestAdminPolicyAllowsItsScriptsAndNothingBroader(t *testing.T) {
	server := newRoutingServer(t)
	request, err := http.NewRequest(http.MethodGet, server.URL+"/admin", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.SetBasicAuth("admin", "change-me")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var page bytes.Buffer
	if _, err := page.ReadFrom(response.Body); response.StatusCode != 200 || err != nil {
		t.Fatalf("status=%d err=%v", response.StatusCode, err)
	}
	policy := directives(response.Header.Get("Content-Security-Policy"))
	external := regexp.MustCompile(`<script[^>]*\ssrc="(https://[^"]+)"`).FindAllStringSubmatch(page.String(), -1)
	if len(external) == 0 {
		t.Fatal("the admin page loads no external script; update this test")
	}
	allowed := []string{"'self'", "'unsafe-inline'"}
	for _, match := range external {
		if !slices.Contains(policy["script-src"], match[1]) {
			t.Errorf("script-src %v blocks %s", policy["script-src"], match[1])
		}
		allowed = append(allowed, match[1])
	}
	for _, source := range policy["script-src"] {
		if !slices.Contains(allowed, source) {
			t.Errorf("script-src allows %s, which the page does not load", source)
		}
	}
	// Other routes do not need the script CDN.
	health, _ := fetch(t, server, http.MethodGet, "/healthz", "", false)
	if strings.Contains(health.Header.Get("Content-Security-Policy"), "htmx") {
		t.Errorf("the CDN script is allowed outside the admin UI: %q", health.Header.Get("Content-Security-Policy"))
	}
}
