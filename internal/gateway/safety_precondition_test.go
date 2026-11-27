package gateway

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

type conditionalWrite struct {
	name  string
	write func(t *testing.T, handler *Handler, target, body string, headers headerMap) *httptest.ResponseRecorder
}

func conditionalWrites() []conditionalWrite {
	return []conditionalWrite{
		{name: "put", write: func(_ *testing.T, handler *Handler, target, body string, headers headerMap) *httptest.ResponseRecorder {
			return serve(handler, http.MethodPut, target, body, headers)
		}},
		{name: "copy", write: func(t *testing.T, handler *Handler, target, body string, headers headerMap) *httptest.ResponseRecorder {
			source := "/images/source-" + body
			mustPut(t, handler, source, body)
			return serve(handler, http.MethodPut, target, "", headers, headerMap{"X-Amz-Copy-Source": source})
		}},
		{name: "complete", write: func(t *testing.T, handler *Handler, target, body string, headers headerMap) *httptest.ResponseRecorder {
			uploadID := startUpload(t, handler, target)
			part := serve(handler, http.MethodPut, target+"?partNumber=1&uploadId="+uploadID, body)
			complete := "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + part.Header().Get("ETag") + "</ETag></Part></CompleteMultipartUpload>"
			return serve(handler, http.MethodPost, target+"?uploadId="+uploadID, complete, headers)
		}},
	}
}

func TestWritePreconditions(t *testing.T) {
	for _, operation := range conditionalWrites() {
		t.Run(operation.name, func(t *testing.T) {
			handler := newSafetyHandler(t)
			expectStatus(t, operation.write(t, handler, "/images/missing.txt", "x", headerMap{"If-Match": `"abc"`}), http.StatusNotFound, "NoSuchKey")
			expectStatus(t, operation.write(t, handler, "/images/p.txt", "one", headerMap{"If-None-Match": "*"}), http.StatusOK)
			expectStatus(t, operation.write(t, handler, "/images/p.txt", "two", headerMap{"If-None-Match": "*"}), http.StatusPreconditionFailed, "PreconditionFailed")
			expectStatus(t, operation.write(t, handler, "/images/p.txt", "two", headerMap{"If-Match": `"stale"`}), http.StatusPreconditionFailed, "PreconditionFailed")
			expectObject(t, handler, "/images/p.txt", "one")
			etag := serve(handler, http.MethodHead, "/images/p.txt", "").Header().Get("ETag")
			expectStatus(t, operation.write(t, handler, "/images/p.txt", "three", headerMap{"If-Match": etag}), http.StatusOK)
			expectObject(t, handler, "/images/p.txt", "three")
			for name, headers := range map[string]headerMap{
				"if-none-match etag":  {"If-None-Match": etag},
				"if-match star":       {"If-Match": "*"},
				"if-match list":       {"If-Match": `"a", "b"`},
				"if-match weak":       {"If-Match": `W/"a"`},
				"combined":            {"If-Match": etag, "If-None-Match": "*"},
				"if-unmodified-since": {"If-Unmodified-Since": time.Now().UTC().Format(http.TimeFormat)},
				"if-modified-since":   {"If-Modified-Since": time.Now().UTC().Format(http.TimeFormat)},
			} {
				t.Run(name, func(t *testing.T) {
					expectStatus(t, operation.write(t, handler, "/images/p.txt", "four", headers), http.StatusNotImplemented, "NotImplemented")
					expectObject(t, handler, "/images/p.txt", "three")
				})
			}
		})
	}
}

func TestConditionalHeadersOnOtherMutationsAreNotImplemented(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/keep.txt", "keep")
	for name, response := range map[string]*httptest.ResponseRecorder{
		"delete if-match":      serve(handler, http.MethodDelete, "/images/keep.txt", "", headerMap{"If-Match": `"x"`}),
		"delete if-match size": serve(handler, http.MethodDelete, "/images/keep.txt", "", headerMap{"X-Amz-If-Match-Size": "1"}),
		"create multipart":     serve(handler, http.MethodPost, "/images/keep.txt?uploads", "", headerMap{"If-None-Match": "*"}),
		"put tagging":          serve(handler, http.MethodPut, "/images/keep.txt?tagging", "<Tagging/>", headerMap{"If-Match": `"x"`}),
		"put append offset":    serve(handler, http.MethodPut, "/images/keep.txt", "more", headerMap{"X-Amz-Write-Offset-Bytes": "4"}),
	} {
		t.Run(name, func(t *testing.T) {
			expectStatus(t, response, http.StatusNotImplemented)
		})
	}
	expectObject(t, handler, "/images/keep.txt", "keep")
}

func TestConcurrentCreateIfAbsentHasOneWinner(t *testing.T) {
	handler := newSafetyHandler(t)
	var wait sync.WaitGroup
	codes := make([]int, 12)
	for i := range codes {
		wait.Go(func() {
			codes[i] = serve(handler, http.MethodPut, "/images/race.txt", "writer-"+strconv.Itoa(i), headerMap{"If-None-Match": "*"}).Code
		})
	}
	wait.Wait()
	winner := -1
	for i, code := range codes {
		switch code {
		case http.StatusOK:
			if winner >= 0 {
				t.Fatalf("several writers won: %v", codes)
			}
			winner = i
		case http.StatusPreconditionFailed:
		default:
			t.Errorf("unexpected status %d", code)
		}
	}
	if winner < 0 {
		t.Fatalf("no winner: %v", codes)
	}
	expectObject(t, handler, "/images/race.txt", "writer-"+strconv.Itoa(winner))
}

func TestCopySourceConditions(t *testing.T) {
	handler := newSafetyHandler(t)
	etag := mustPut(t, handler, "/images/src.txt", "source").Header().Get("ETag")
	mustPut(t, handler, "/images/dst.txt", "destination")
	past := time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)
	future := time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)
	for name, tt := range map[string]struct {
		headers headerMap
		status  int
	}{
		"if-match stale":             {headerMap{"X-Amz-Copy-Source-If-Match": `"stale"`}, http.StatusPreconditionFailed},
		"if-none-match current":      {headerMap{"X-Amz-Copy-Source-If-None-Match": etag}, http.StatusPreconditionFailed},
		"if-unmodified-since past":   {headerMap{"X-Amz-Copy-Source-If-Unmodified-Since": past}, http.StatusPreconditionFailed},
		"if-modified-since future":   {headerMap{"X-Amz-Copy-Source-If-Modified-Since": future}, http.StatusPreconditionFailed},
		"unparsable date":            {headerMap{"X-Amz-Copy-Source-If-Modified-Since": "yesterday"}, http.StatusBadRequest},
		"unknown condition":          {headerMap{"X-Amz-Copy-Source-If-Size": "1"}, http.StatusNotImplemented},
		"if-match current":           {headerMap{"X-Amz-Copy-Source-If-Match": etag}, http.StatusOK},
		"if-none-match stale":        {headerMap{"X-Amz-Copy-Source-If-None-Match": `"stale"`}, http.StatusOK},
		"if-unmodified-since future": {headerMap{"X-Amz-Copy-Source-If-Unmodified-Since": future}, http.StatusOK},
		"if-modified-since past":     {headerMap{"X-Amz-Copy-Source-If-Modified-Since": past}, http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			mustPut(t, handler, "/images/dst.txt", "destination")
			response := serve(handler, http.MethodPut, "/images/dst.txt", "", headerMap{"X-Amz-Copy-Source": "/images/src.txt"}, tt.headers)
			expectStatus(t, response, tt.status)
			want := "destination"
			if tt.status == http.StatusOK {
				want = "source"
			}
			expectObject(t, handler, "/images/dst.txt", want)
		})
	}
}
