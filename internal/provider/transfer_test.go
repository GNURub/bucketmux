package provider

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// After a request finishes the caller may rewind its source and send it to
// another provider, so the transport must not read it again. It may only be told
// that the body ended if all of a declared length was read.
func TestDetachedUploadBodyStopsReadingItsSource(t *testing.T) {
	for name, tt := range map[string]struct {
		length  int64
		consume int
		eof     bool
	}{
		"declared length fully read": {length: 4, consume: 4, eof: true},
		"declared length cut short":  {length: 4, consume: 2},
		"unknown length":             {length: 0, consume: 2},
		"negative length":            {length: -1, consume: 2},
	} {
		t.Run(name, func(t *testing.T) {
			source := strings.NewReader("abcd")
			body := &uploadBody{source: source, length: tt.length, watchdog: time.NewTimer(time.Hour), stall: time.Hour}
			if _, err := io.ReadFull(body, make([]byte, tt.consume)); err != nil {
				t.Fatal(err)
			}
			body.detach()
			n, err := body.Read(make([]byte, 4))
			if n != 0 || errors.Is(err, io.EOF) != tt.eof || err == nil {
				t.Fatalf("Read = %d, %v", n, err)
			}
			if source.Len() != 4-tt.consume {
				t.Fatalf("source was read after the request finished: %d bytes left", source.Len())
			}
		})
	}
}
