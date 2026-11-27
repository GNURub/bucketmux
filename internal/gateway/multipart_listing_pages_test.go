package gateway

import (
	"slices"
	"testing"
)

// Many uploads below one common prefix must not hide what follows it.
func TestListMultipartUploadsSkipsAWholeCommonPrefix(t *testing.T) {
	handler := newSafetyHandler(t)
	for _, key := range []string{"a/1", "a/2", "a/3", "a/4", "a/5", "b", "c/1", "d"} {
		startUpload(t, handler, "/images/"+key)
	}
	for _, size := range []string{"1", "2", "3"} {
		var got []string
		marker := ""
		for range 10 {
			listed := fetchUploads(t, handler, "delimiter=/&max-uploads="+size+marker)
			for _, prefix := range listed.CommonPrefixes {
				got = append(got, prefix.Prefix)
			}
			for _, upload := range listed.Upload {
				got = append(got, upload.Key)
			}
			if !listed.IsTruncated {
				break
			}
			marker = "&key-marker=" + listed.NextKeyMarker + "&upload-id-marker=" + listed.NextUploadIdMarker
		}
		slices.Sort(got)
		if !slices.Equal(got, []string{"a/", "b", "c/", "d"}) {
			t.Fatalf("size %s: %v", size, got)
		}
	}
}
