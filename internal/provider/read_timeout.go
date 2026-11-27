package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// defaultReadHeaderTimeout is how long a read may wait for response headers,
// connecting included, before it is given up and a replica may answer. Requests
// that write are not bound by it: a provider may take long to acknowledge a
// large upload.
const defaultReadHeaderTimeout = 20 * time.Second

var errNoResponseHeaders = errors.New("provider sent no response headers in time")

func readHeaderTimeout(account domain.ProviderAccount) time.Duration {
	return durationSetting(account, "response_header_timeout_seconds", defaultReadHeaderTimeout)
}

// do performs req. For a GET or HEAD it bounds the wait for response headers,
// and only that wait: reading the body may take any time.
func do(client *http.Client, req *http.Request, account domain.ProviderAccount) (*http.Response, error) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return client.Do(req)
	}
	timeout := readHeaderTimeout(account)
	ctx, cancel := context.WithCancelCause(req.Context())
	waiting := time.AfterFunc(timeout, func() { cancel(errNoResponseHeaders) })
	res, err := client.Do(req.WithContext(ctx))
	// A timer that already fired has cancelled the response as well.
	expired := !waiting.Stop()
	if err == nil && expired {
		_ = res.Body.Close()
		err = context.Canceled
	}
	if err != nil {
		if errors.Is(context.Cause(ctx), errNoResponseHeaders) {
			// The cancellation is ours, not the caller's, so it is not wrapped.
			err = fmt.Errorf("%w after %s: %v", errNoResponseHeaders, timeout, err)
		}
		cancel(nil)
		return nil, err
	}
	res.Body = &cancelOnClose{ReadCloser: res.Body, cancel: func() { cancel(nil) }}
	return res, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel func()
}

func (b *cancelOnClose) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}
