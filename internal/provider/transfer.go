package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// Remote requests are bounded in two ways, neither of which limits how long a
// transfer that keeps moving may take. Control requests, whose bodies are
// small, get a deadline. Object transfers are cancelled only when the provider
// stops accepting or sending bytes.
const (
	defaultRequestTimeout = 60 * time.Second
	defaultStallTimeout   = 2 * time.Minute
	responseHeaderTimeout = 2 * time.Minute
)

var (
	errTransferStalled = errors.New("provider transfer made no progress")
	errBodyDetached    = errors.New("request already finished")
)

func newTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.ExpectContinueTimeout = time.Second
	transport.MaxIdleConns = 100
	transport.MaxIdleConnsPerHost = 20
	return transport
}

func durationSetting(account domain.ProviderAccount, key string, fallback time.Duration) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(account.Settings[key]))
	if err != nil || seconds <= 0 {
		return fallback
	}
	return time.Duration(seconds) * time.Second
}

// controlContext bounds a request whose bodies are small.
func controlContext(ctx context.Context, account domain.ProviderAccount) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, durationSetting(account, "request_timeout_seconds", defaultRequestTimeout))
}

// uploadBody reports progress of a request body. It never closes the source,
// which the caller may rewind and send to another provider, and it stops
// reading it once the request has finished.
type uploadBody struct {
	mu       sync.Mutex
	source   io.Reader
	length   int64
	read     int64
	detached bool
	watchdog *time.Timer
	stall    time.Duration
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.detached {
		if b.length > 0 && b.read >= b.length {
			return 0, io.EOF
		}
		return 0, errBodyDetached
	}
	n, err := b.source.Read(p)
	b.read += int64(n)
	if err != nil {
		b.watchdog.Stop()
	} else {
		b.watchdog.Reset(b.stall)
	}
	return n, err
}

func (b *uploadBody) Close() error { return nil }

func (b *uploadBody) detach() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.detached = true
	b.watchdog.Stop()
}

// downloadBody cancels a response whose next bytes do not arrive in time. Time
// spent between reads, such as waiting for a slow client, is not counted.
type downloadBody struct {
	io.ReadCloser
	watchdog *time.Timer
	stall    time.Duration
	ctx      context.Context
	cancel   context.CancelCauseFunc
}

func (b *downloadBody) Read(p []byte) (int, error) {
	b.watchdog.Reset(b.stall)
	n, err := b.ReadCloser.Read(p)
	b.watchdog.Stop()
	if err != nil && errors.Is(context.Cause(b.ctx), errTransferStalled) {
		err = fmt.Errorf("%w: %v", errTransferStalled, err)
	}
	return n, err
}

func (b *downloadBody) Close() error {
	b.watchdog.Stop()
	err := b.ReadCloser.Close()
	b.cancel(nil)
	return err
}

// sendTransfer performs a request that carries object content in either
// direction.
func sendTransfer(client *http.Client, req *http.Request, account domain.ProviderAccount) (*http.Response, error) {
	stall := durationSetting(account, "stall_timeout_seconds", defaultStallTimeout)
	ctx, cancel := context.WithCancelCause(req.Context())
	watchdog := time.AfterFunc(stall, func() { cancel(errTransferStalled) })
	req = req.WithContext(ctx)
	var upload *uploadBody
	if req.Body != nil && req.Body != http.NoBody {
		upload = &uploadBody{source: req.Body, length: req.ContentLength, watchdog: watchdog, stall: stall}
		req.Body, req.GetBody = upload, nil
	} else {
		watchdog.Stop()
	}
	// A download waits only briefly for response headers. For an upload the
	// transport bounds that wait once the request has been written.
	res, err := do(client, req, account)
	if upload != nil {
		upload.detach()
	}
	if err != nil {
		if cause := context.Cause(ctx); errors.Is(cause, errTransferStalled) {
			err = fmt.Errorf("%w: %v", cause, err)
		}
		cancel(nil)
		return nil, err
	}
	download := &downloadBody{ReadCloser: res.Body, watchdog: time.AfterFunc(stall, func() { cancel(errTransferStalled) }), stall: stall, ctx: ctx, cancel: cancel}
	download.watchdog.Stop()
	res.Body = download
	return res, nil
}

// setUploadBody declares the length of a request body. An empty body must be
// http.NoBody: otherwise the transport omits Content-Length and uses chunked
// encoding, which object stores reject.
func setUploadBody(req *http.Request, body io.Reader, size int64) {
	switch size {
	case 0:
		req.Body, req.ContentLength = http.NoBody, 0
	default:
		// The source must survive the request for failover to rewind it.
		req.Body = io.NopCloser(body)
		if size > 0 {
			req.ContentLength = size
		}
	}
}

// rangedBody returns length bytes starting at offset from the response to a
// range request. A server that ignores the range answers with the whole blob.
func rangedBody(op string, res *http.Response, offset, length int64) (io.ReadCloser, error) {
	fail := func(err error) (io.ReadCloser, error) {
		_ = res.Body.Close()
		return nil, err
	}
	switch res.StatusCode {
	case http.StatusPartialContent:
		want := fmt.Sprintf("bytes %d-%d/", offset, offset+length-1)
		if got := res.Header.Get("Content-Range"); !strings.HasPrefix(got, want) {
			return fail(fmt.Errorf("%s: unexpected content range %q", op, got))
		}
	case http.StatusOK:
		if _, err := io.CopyN(io.Discard, res.Body, offset); err != nil {
			return fail(fmt.Errorf("%s: skip to range start: %w", op, err))
		}
	default:
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return fail(HTTPError(op, res, string(body)))
	}
	return &limitedReadCloser{Reader: io.LimitReader(res.Body, length), Closer: res.Body}, nil
}

type limitedReadCloser struct {
	io.Reader
	io.Closer
}

const (
	minPartSize     = 5 << 20
	defaultPartSize = 16 << 20
)

// multipartPlan describes how one provider splits large uploads.
type multipartPlan struct {
	defaultThreshold int64
	maxSingle        int64
	defaultPartSize  int64
	maxPartSize      int64
	maxParts         int64
}

// partSize returns the size of every part but the last when an object of size
// bytes is uploaded in parts, or zero when it is sent in one request. Parts are
// equally sized, which Cloudflare R2 requires.
func (p multipartPlan) partSize(account domain.ProviderAccount, size int64) (int64, error) {
	setting := func(key string, fallback int64) int64 {
		value, err := strconv.ParseInt(strings.TrimSpace(account.Settings[key]), 10, 64)
		if err != nil || value <= 0 {
			return fallback
		}
		return value
	}
	if size <= min(setting("multipart_threshold_bytes", p.defaultThreshold), p.maxSingle) {
		return 0, nil
	}
	part := min(max(setting("multipart_part_size_bytes", p.defaultPartSize), minPartSize), p.maxPartSize)
	if needed := (size + p.maxParts - 1) / p.maxParts; needed > part {
		const mebibyte = 1 << 20
		part = (needed + mebibyte - 1) / mebibyte * mebibyte
	}
	if part > p.maxPartSize {
		return 0, fmt.Errorf("object of %d bytes exceeds the multipart limit of the provider", size)
	}
	return part, nil
}

// eachPart passes consecutive slices of body to upload without buffering them,
// and fails unless body holds exactly size bytes.
func eachPart(body io.Reader, size, partSize int64, upload func(number int, part io.Reader, length int64) error) error {
	number := 0
	for offset := int64(0); offset < size; offset += partSize {
		number++
		length := min(partSize, size-offset)
		counted := &countingReader{Reader: io.LimitReader(body, length)}
		if err := upload(number, counted, length); err != nil {
			return err
		}
		if counted.read != length {
			return fmt.Errorf("upload body ended after %d of %d bytes: %w", offset+counted.read, size, io.ErrUnexpectedEOF)
		}
	}
	var extra [1]byte
	if n, err := io.ReadFull(body, extra[:]); n != 0 {
		return fmt.Errorf("upload body is longer than the declared %d bytes", size)
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("read upload body: %w", err)
	}
	return nil
}

type countingReader struct {
	io.Reader
	read int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.read += int64(n)
	return n, err
}
