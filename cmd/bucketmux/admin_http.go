package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	adminRequestTimeout   = 30 * time.Second
	adminMaxResponseBytes = 8 << 20
)

type adminRequest struct {
	method string
	path   string
	query  url.Values
	body   []byte // JSON body
}

// call is the single JSON round trip to the admin API.
//
// It sends neither Origin nor Sec-Fetch-Site: the server accepts mutations
// without them, and a mismatching Origin would be rejected as cross-site.
func (c *adminCLI) call(ctx context.Context, request adminRequest) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, adminRequestTimeout)
	defer cancel()
	var body io.Reader
	if request.body != nil {
		body = bytes.NewReader(request.body)
	}
	httpRequest, err := newAdminHTTPRequest(ctx, request.method, request.path, request.query, body)
	if err != nil {
		return nil, err
	}
	if request.body != nil {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	return doAdminRequest(httpRequest)
}

func (c *adminCLI) show(ctx context.Context, request adminRequest) error {
	body, err := c.call(ctx, request)
	if err != nil {
		return err
	}
	return c.printBody(body)
}

func newAdminHTTPRequest(ctx context.Context, method, path string, query url.Values, body io.Reader) (*http.Request, error) {
	user, password := os.Getenv("ADMIN_USER"), os.Getenv("ADMIN_PASSWORD")
	if user == "" || password == "" {
		return nil, errors.New("ADMIN_USER and ADMIN_PASSWORD environment variables are required")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("BUCKETMUX_ADMIN_URL")), "/")
	if baseURL == "" {
		baseURL = "http://127.0.0.1:8080"
	}
	target := baseURL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth(user, password)
	request.Header.Set("Accept", "application/json")
	return request, nil
}

// noRedirectClient reports redirects as failures; following a 303 would make a
// mutation look successful. Deadlines come from the request context.
func noRedirectClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func doAdminRequest(request *http.Request) ([]byte, error) {
	response, err := noRedirectClient().Do(request)
	if err != nil {
		return nil, fmt.Errorf("admin API request: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, adminMaxResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > adminMaxResponseBytes {
		return nil, fmt.Errorf("admin API response exceeds %d bytes (status %s)", adminMaxResponseBytes, response.Status)
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nil, fmt.Errorf("admin API returned %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func (c *adminCLI) printBody(body []byte) error {
	var pretty bytes.Buffer
	if json.Indent(&pretty, bytes.TrimSpace(body), "", "  ") == nil && pretty.Len() > 0 {
		_, err := fmt.Fprintln(c.stdout, pretty.String())
		return err
	}
	_, err := c.stdout.Write(body)
	return err
}

func (c *adminCLI) printJSON(value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return c.printBody(encoded)
}

// list implements every list command: JSON by default, or a table built from
// the decoded response when --table is set.
func list[T any](ctx context.Context, c *adminCLI, request adminRequest, table bool, header []string, rows func(T) [][]string) error {
	body, err := c.call(ctx, request)
	if err != nil {
		return err
	}
	if !table {
		return c.printBody(body)
	}
	var decoded T
	if err := json.Unmarshal(body, &decoded); err != nil {
		return fmt.Errorf("decode admin API response: %w", err)
	}
	return c.printTable(header, rows(decoded))
}

func (c *adminCLI) get(ctx context.Context, path string, out any) error {
	body, err := c.call(ctx, adminRequest{method: http.MethodGet, path: path})
	if err != nil {
		return err
	}
	return decodeResponse(body, out)
}

func decodeResponse(body []byte, out any) error {
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode admin API response: %w", err)
	}
	return nil
}

func (c *adminCLI) postJSON(ctx context.Context, path string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: http.MethodPost, path: path, body: body})
}
