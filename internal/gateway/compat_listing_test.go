package gateway

import (
	"encoding/xml"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/app"
)

type listPage struct {
	XMLName               xml.Name
	Name                  string
	Prefix                string
	Delimiter             string
	Marker                *string
	NextMarker            string
	StartAfter            string
	ContinuationToken     string
	NextContinuationToken string
	EncodingType          string
	KeyCount              *int
	MaxKeys               int
	IsTruncated           bool
	Contents              []struct {
		Key   string
		Owner *struct{ ID string }
	}
	CommonPrefixes []struct{ Prefix string }
}

func fetchList(t *testing.T, handler http.Handler, query string) listPage {
	t.Helper()
	response := serve(handler, http.MethodGet, "/images?"+query, "")
	expectStatus(t, response, http.StatusOK)
	var page listPage
	if err := xml.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	return page
}

func (p listPage) entries() []string {
	var out []string
	for _, object := range p.Contents {
		out = append(out, object.Key)
	}
	for _, prefix := range p.CommonPrefixes {
		out = append(out, prefix.Prefix)
	}
	slices.Sort(out)
	return out
}

func listingFixture(t *testing.T) *Handler {
	t.Helper()
	handler := newSafetyHandler(t)
	for _, key := range []string{"a.txt", "a/1", "a/2", "a/3", "b", "c/1", "c/2", "d", "e/x/y", "f"} {
		mustPut(t, handler, "/images/"+key, key)
	}
	return handler
}

// Every page size must visit every entry exactly once, in order.
func TestListObjectsPaginationNeverRepeatsOrSkips(t *testing.T) {
	handler := listingFixture(t)
	want := []string{"a.txt", "a/", "b", "c/", "d", "e/", "f"}
	for _, version := range []string{"1", "2"} {
		for size := 1; size <= len(want)+1; size++ {
			t.Run("v"+version+"/"+strconv.Itoa(size), func(t *testing.T) {
				query := url.Values{"delimiter": {"/"}, "max-keys": {strconv.Itoa(size)}}
				if version == "2" {
					query.Set("list-type", "2")
				}
				var got []string
				for page := 0; ; page++ {
					if page > len(want)+1 {
						t.Fatalf("pagination does not terminate: %v", got)
					}
					listed := fetchList(t, handler, query.Encode())
					entries := listed.entries()
					if len(entries) > size {
						t.Fatalf("page holds %v, max-keys %d", entries, size)
					}
					got = append(got, entries...)
					if version == "2" && (listed.KeyCount == nil || *listed.KeyCount != len(entries)) {
						t.Fatalf("KeyCount=%v entries=%v", listed.KeyCount, entries)
					}
					if version == "1" && listed.KeyCount != nil {
						t.Fatal("v1 has no KeyCount")
					}
					if !listed.IsTruncated {
						if listed.NextMarker != "" || listed.NextContinuationToken != "" {
							t.Fatalf("last page has a next marker: %+v", listed)
						}
						break
					}
					if version == "1" {
						if listed.NextMarker == "" {
							t.Fatalf("no NextMarker: %+v", listed)
						}
						query.Set("marker", listed.NextMarker)
					} else {
						query.Set("continuation-token", listed.NextContinuationToken)
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("entries=%v, want %v", got, want)
				}
			})
		}
	}
}

func TestListObjectsV1WithoutDelimiterPaginatesByLastKey(t *testing.T) {
	handler := listingFixture(t)
	var got []string
	marker := ""
	for page := 0; page < 20; page++ {
		listed := fetchList(t, handler, "max-keys=3&marker="+url.QueryEscape(marker))
		if listed.Marker == nil || *listed.Marker != marker || listed.NextMarker != "" {
			t.Fatalf("Marker=%v NextMarker=%q", listed.Marker, listed.NextMarker)
		}
		got = append(got, listed.entries()...)
		if listed.Contents[0].Owner == nil {
			t.Fatal("v1 entries carry an owner")
		}
		if !listed.IsTruncated {
			break
		}
		marker = listed.Contents[len(listed.Contents)-1].Key
	}
	if len(got) != 10 {
		t.Fatalf("entries=%v", got)
	}
}

func TestListObjectsParameters(t *testing.T) {
	handler := listingFixture(t)
	t.Run("max-keys zero", func(t *testing.T) {
		for _, query := range []string{"max-keys=0", "list-type=2&max-keys=0"} {
			listed := fetchList(t, handler, query)
			if len(listed.entries()) != 0 || listed.IsTruncated || listed.MaxKeys != 0 {
				t.Fatalf("%s: %+v", query, listed)
			}
		}
	})
	t.Run("invalid values", func(t *testing.T) {
		for _, query := range []string{"max-keys=-1", "max-keys=abc", "encoding-type=base64", "list-type=2&continuation-token=!!!"} {
			expectStatus(t, serve(handler, http.MethodGet, "/images?"+query, ""), http.StatusBadRequest, "InvalidArgument")
		}
	})
	t.Run("owner only on request in v2", func(t *testing.T) {
		if fetchList(t, handler, "list-type=2").Contents[0].Owner != nil {
			t.Fatal("unexpected owner")
		}
		if fetchList(t, handler, "list-type=2&fetch-owner=true").Contents[0].Owner == nil {
			t.Fatal("owner missing")
		}
	})
	t.Run("start-after is echoed and a token is not mistaken for it", func(t *testing.T) {
		first := fetchList(t, handler, "list-type=2&start-after=b&max-keys=1")
		if first.StartAfter != "b" || !slices.Equal(first.entries(), []string{"c/1"}) {
			t.Fatalf("%+v", first)
		}
		second := fetchList(t, handler, "list-type=2&max-keys=1&continuation-token="+first.NextContinuationToken)
		if second.StartAfter != "" || !slices.Equal(second.entries(), []string{"c/2"}) {
			t.Fatalf("%+v", second)
		}
	})
	t.Run("a common prefix not after the marker is filtered out", func(t *testing.T) {
		if got := fetchList(t, handler, "delimiter=/&marker=a/1").entries(); !slices.Equal(got, []string{"b", "c/", "d", "e/", "f"}) {
			t.Fatalf("%v", got)
		}
	})
}

func TestListObjectsPrefixIsLiteralAndCaseSensitive(t *testing.T) {
	handler := newSafetyHandler(t)
	keys := []string{"a_1", "ab1", "a%1", `a\1`, "A_1", "a_2"}
	for _, key := range keys {
		mustPut(t, handler, "/images/"+(&url.URL{Path: key}).EscapedPath(), key)
	}
	for prefix, want := range map[string][]string{"a_": {"a_1", "a_2"}, "a%": {"a%1"}, `a\`: {`a\1`}, "A": {"A_1"}, "a": {"a%1", `a\1`, "a_1", "a_2", "ab1"}} {
		got := fetchList(t, handler, "list-type=2&prefix="+url.QueryEscape(prefix)).entries()
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("prefix %q: %v, want %v", prefix, got, want)
		}
	}
}

func TestListingURLEncoding(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/dir%20x/a+b%20c%01.txt", "x")
	listed := fetchList(t, handler, "list-type=2&encoding-type=url&prefix=dir%20x/&start-after=dir%20x/%20")
	if listed.EncodingType != "url" || len(listed.Contents) != 1 || listed.Contents[0].Key != "dir+x/a%2Bb+c%01.txt" || listed.Prefix != "dir+x/" || listed.StartAfter != "dir+x/+" {
		t.Fatalf("%+v", listed)
	}
	grouped := fetchList(t, handler, "encoding-type=url&delimiter=%20")
	if grouped.Delimiter != "+" || len(grouped.CommonPrefixes) != 1 || grouped.CommonPrefixes[0].Prefix != "dir+" {
		t.Fatalf("%+v", grouped)
	}
	versions := serve(handler, http.MethodGet, "/images?versions&encoding-type=url&prefix=dir%20x/", "")
	expectStatus(t, versions, http.StatusOK, "<EncodingType>url</EncodingType>", "<Prefix>dir+x/</Prefix>")
	enableVersioning(t, handler)
	mustPut(t, handler, "/images/v%20k", "x")
	expectStatus(t, serve(handler, http.MethodGet, "/images?versions&encoding-type=url&prefix=v", ""), http.StatusOK, "<Key>v+k</Key>")
	expectStatus(t, serve(handler, http.MethodGet, "/images?versions&encoding-type=nope", ""), http.StatusBadRequest, "InvalidArgument")
}

type uploadsPage struct {
	XMLName            xml.Name `xml:"ListMultipartUploadsResult"`
	Bucket             string
	KeyMarker          string
	NextKeyMarker      string
	NextUploadIdMarker string
	MaxUploads         int
	IsTruncated        bool
	Upload             []struct{ Key, UploadId, Initiated, StorageClass string }
	CommonPrefixes     []struct{ Prefix string }
}

func fetchUploads(t *testing.T, handler http.Handler, query string) uploadsPage {
	t.Helper()
	response := serve(handler, http.MethodGet, "/images?uploads&"+query, "")
	expectStatus(t, response, http.StatusOK)
	var page uploadsPage
	if err := xml.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	return page
}

func TestListMultipartUploads(t *testing.T) {
	handler := newSafetyHandler(t)
	mustPut(t, handler, "/images/not-an-upload", "x")
	var ids []string
	for _, key := range []string{"b", "a/1", "b", "a/2", "c"} {
		ids = append(ids, startUpload(t, handler, "/images/"+key))
	}
	all := fetchUploads(t, handler, "")
	var keys, uploads []string
	for _, upload := range all.Upload {
		keys, uploads = append(keys, upload.Key), append(uploads, upload.UploadId)
		if upload.Initiated == "" || upload.StorageClass != "STANDARD" {
			t.Fatalf("%+v", upload)
		}
	}
	// Keys ascend; uploads of one key keep their initiation order.
	if !slices.Equal(keys, []string{"a/1", "a/2", "b", "b", "c"}) || !slices.Equal(uploads, []string{ids[1], ids[3], ids[0], ids[2], ids[4]}) {
		t.Fatalf("keys=%v uploads=%v ids=%v", keys, uploads, ids)
	}
	for size := 1; size <= 5; size++ {
		var got []string
		query := "delimiter=/&max-uploads=" + strconv.Itoa(size)
		marker := ""
		for page := 0; page < 10; page++ {
			listed := fetchUploads(t, handler, query+marker)
			for _, prefix := range listed.CommonPrefixes {
				got = append(got, prefix.Prefix)
			}
			for _, upload := range listed.Upload {
				got = append(got, upload.UploadId)
			}
			if !listed.IsTruncated {
				break
			}
			marker = "&key-marker=" + url.QueryEscape(listed.NextKeyMarker) + "&upload-id-marker=" + listed.NextUploadIdMarker
		}
		if !slices.Equal(got, []string{"a/", ids[0], ids[2], ids[4]}) {
			t.Fatalf("size %d: %v", size, got)
		}
	}
	if got := fetchUploads(t, handler, "prefix=a/").Upload; len(got) != 2 {
		t.Fatalf("prefix: %+v", got)
	}
	if got := fetchUploads(t, handler, "key-marker=b").Upload; len(got) != 1 || got[0].Key != "c" {
		t.Fatalf("key-marker: %+v", got)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images?uploads&max-uploads=x", ""), http.StatusBadRequest, "InvalidArgument")
	expectStatus(t, serve(handler, http.MethodGet, "/nosuch?uploads", ""), http.StatusNotFound, "NoSuchBucket")
	scoped := credentialHeaders(t, handler, scopedInput("a/*"))
	expectStatus(t, serve(handler, http.MethodGet, "/images?uploads", "", scoped), http.StatusForbidden, "AccessDenied")
	expectStatus(t, serve(handler, http.MethodGet, "/images?uploads&prefix=a/", "", scoped), http.StatusOK)
}

func TestListPartsPagination(t *testing.T) {
	handler := newSafetyHandler(t)
	uploadID := startUpload(t, handler, "/images/p")
	for _, number := range []int{1, 3, 7} {
		putPart(t, handler, "/images/p", uploadID, number, "x")
	}
	type partsPage struct {
		MaxParts             int
		PartNumberMarker     int
		NextPartNumberMarker int
		IsTruncated          bool
		StorageClass         string
		Part                 []struct {
			PartNumber   int
			LastModified string
		}
	}
	var got []int
	marker := 0
	for page := 0; page < 5; page++ {
		response := serve(handler, http.MethodGet, "/images/p?uploadId="+uploadID+"&max-parts=2&part-number-marker="+strconv.Itoa(marker), "")
		var listed partsPage
		if err := xml.Unmarshal(response.Body.Bytes(), &listed); err != nil {
			t.Fatal(err)
		}
		if listed.MaxParts != 2 || listed.PartNumberMarker != marker || len(listed.Part) > 2 || listed.StorageClass != "STANDARD" {
			t.Fatalf("%s", response.Body.String())
		}
		for _, part := range listed.Part {
			got = append(got, part.PartNumber)
			if !strings.HasSuffix(part.LastModified, ".000Z") {
				t.Fatalf("LastModified=%q", part.LastModified)
			}
		}
		if !listed.IsTruncated {
			break
		}
		marker = listed.NextPartNumberMarker
	}
	if !slices.Equal(got, []int{1, 3, 7}) {
		t.Fatalf("parts=%v", got)
	}
	expectStatus(t, serve(handler, http.MethodGet, "/images/p?uploadId="+uploadID+"&max-parts=-1", ""), http.StatusBadRequest, "InvalidArgument")
}

func scopedInput(prefix string) app.AccessCredentialInput {
	return app.AccessCredentialInput{PrefixPatterns: []string{prefix}}
}
