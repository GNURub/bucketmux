package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	adminTransferTimeout = 15 * time.Minute
	presignPath          = "/admin/api/objects/presign"
)

func transferTimeoutFlag(flags *flag.FlagSet) *time.Duration {
	return flags.Duration("timeout", adminTransferTimeout, "")
}

func (c *adminCLI) uploadObject(ctx context.Context, args []string) error {
	flags := newAdminFlags("objects upload")
	bucket := flags.String("bucket", "", "")
	key := flags.String("key", "", "")
	path := flags.String("file", "", "")
	contentType := flags.String("content-type", "", "")
	var metadata, tags pairs
	flags.Var(&metadata, "metadata", "")
	flags.Var(&tags, "tag", "")
	timeout := transferTimeoutFlag(flags)
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if *bucket == "" || *path == "" {
		return errors.New("objects upload requires --bucket and --file")
	}
	if *timeout <= 0 {
		return errors.New("--timeout must be greater than zero")
	}
	// Stat before opening so a FIFO or device cannot block the command.
	info, err := os.Stat(*path)
	if err != nil {
		return fmt.Errorf("open upload file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("--file must be a regular file")
	}
	file, err := os.Open(*path)
	if err != nil {
		return fmt.Errorf("open upload file: %w", err)
	}
	defer func() { _ = file.Close() }()
	if *key == "" {
		*key = filepath.Base(*path)
	}
	if *contentType == "" {
		*contentType = mime.TypeByExtension(filepath.Ext(*path))
	}
	if *contentType == "" {
		*contentType = "application/octet-stream"
	}

	// Build the multipart envelope around the file so it streams from disk
	// while the request still carries an exact Content-Length.
	var envelope bytes.Buffer
	writer := multipart.NewWriter(&envelope)
	fields := append([][2]string{{"bucket", *bucket}, {"key", *key}}, metadata.fields("metadata")...)
	for _, field := range append(fields, tags.fields("tag")...) {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			return err
		}
	}
	header := textproto.MIMEHeader{}
	header.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": filepath.Base(*path)}))
	header.Set("Content-Type", *contentType)
	if _, err := writer.CreatePart(header); err != nil {
		return err
	}
	headerLength := envelope.Len()
	if err := writer.Close(); err != nil {
		return err
	}
	head, tail := envelope.Bytes()[:headerLength], envelope.Bytes()[headerLength:]
	body := io.MultiReader(bytes.NewReader(head), io.LimitReader(file, info.Size()), bytes.NewReader(tail))

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	request, err := newAdminHTTPRequest(ctx, http.MethodPost, "/admin/upload", nil, body)
	if err != nil {
		return err
	}
	request.ContentLength = int64(envelope.Len()) + info.Size()
	request.Header.Set("Content-Type", writer.FormDataContentType())
	response, err := doAdminRequest(request)
	if err != nil {
		return err
	}
	return c.printBody(response)
}

// downloadObject asks the admin API for a short-lived presigned URL and then
// fetches it through the S3 gateway. The URL is a bearer credential: it is never
// printed, and admin credentials are never sent to it.
func (c *adminCLI) downloadObject(ctx context.Context, args []string) error {
	flags := newAdminFlags("objects download")
	var target objectTarget
	flags.StringVar(&target.bucket, "bucket", "", "")
	flags.StringVar(&target.key, "key", "", "")
	out := flags.String("out", "", "")
	force := flags.Bool("force", false, "")
	timeout := transferTimeoutFlag(flags)
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if err := target.validate("objects download"); err != nil {
		return err
	}
	if *out == "" {
		return errors.New("objects download requires --out")
	}
	if *timeout <= 0 {
		return errors.New("--timeout must be greater than zero")
	}
	if _, err := os.Lstat(*out); !*force && !errors.Is(err, fs.ErrNotExist) {
		if err != nil {
			return fmt.Errorf("check output file: %w", err)
		}
		return fmt.Errorf("%s already exists; pass --force to overwrite it", *out)
	}
	raw, err := c.call(ctx, adminRequest{method: http.MethodGet, path: presignPath, query: url.Values{"bucket": {target.bucket}, "key": {target.key}, "expires": {"300"}}})
	if err != nil {
		return err
	}
	var presigned struct {
		URL  string `json:"url"`
		Size int64  `json:"size"`
	}
	if err := json.Unmarshal(raw, &presigned); err != nil || !strings.HasPrefix(presigned.URL, "http") {
		return errors.New("admin API returned an invalid presign response")
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	written, err := fetchToFile(ctx, presigned.URL, *out, presigned.Size)
	if err != nil {
		return fmt.Errorf("download object: %w", err)
	}
	return c.printJSON(map[string]any{"ok": true, "bucket": target.bucket, "key": target.key, "file": *out, "size": written})
}

// fetchToFile writes through a temporary file so a failed or truncated transfer
// never leaves a partial result behind.
func fetchToFile(ctx context.Context, source, destination string, size int64) (int64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return 0, withoutURL(err)
	}
	response, err := noRedirectClient().Do(request)
	if err != nil {
		return 0, withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("gateway returned %s", response.Status)
	}
	temporary, err := os.CreateTemp(filepath.Dir(destination), ".bucketmux-download-*")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(temporary.Name()) }() // no-op after the rename
	written, err := io.Copy(temporary, response.Body)
	if closeErr := temporary.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return 0, withoutURL(err)
	}
	if written != size {
		return 0, fmt.Errorf("size mismatch: got %d bytes, expected %d", written, size)
	}
	return written, os.Rename(temporary.Name(), destination)
}

// withoutURL drops the request URL that net/http embeds in its errors.
func withoutURL(err error) error {
	var urlError *url.Error
	if errors.As(err, &urlError) {
		return urlError.Err
	}
	return err
}
