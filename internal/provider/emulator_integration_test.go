package provider

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// These tests run against local emulators only:
//
//	BUCKETMUX_AZURITE_ENDPOINT=http://127.0.0.1:10000/devstoreaccount1 (with
//	BUCKETMUX_AZURITE_ACCOUNT_KEY, the key given to AZURITE_ACCOUNTS)
//	BUCKETMUX_S3_EMULATOR_ENDPOINT=http://127.0.0.1:9000 (with
//	BUCKETMUX_S3_EMULATOR_ACCESS_KEY and BUCKETMUX_S3_EMULATOR_SECRET_KEY)

func TestAzuriteAzureBlobProvider(t *testing.T) {
	endpoint := os.Getenv("BUCKETMUX_AZURITE_ENDPOINT")
	if endpoint == "" || testing.Short() {
		t.Skip("set BUCKETMUX_AZURITE_ENDPOINT")
	}
	account := domain.ProviderAccount{ID: "azurite", Kind: domain.ProviderKindAzureBlob, Endpoint: endpoint, Bucket: "bucketmux-it", AccessKey: "devstoreaccount1", SecretKey: os.Getenv("BUCKETMUX_AZURITE_ACCOUNT_KEY"),
		Settings: map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}}
	adapter := NewAzureBlobAdapter()
	container, err := azureContainerURL(account, account.Bucket)
	if err != nil {
		t.Fatal(err)
	}
	create, err := http.NewRequestWithContext(t.Context(), http.MethodPut, container+"?restype=container", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	res, err := adapter.do(create, account)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusConflict {
		t.Fatalf("create container status = %d", res.StatusCode)
	}
	if health := adapter.Health(t.Context(), account); health.Status != domain.ProviderHealthHealthy {
		t.Fatalf("health = %+v", health)
	}
	exerciseBlobAdapter(t, adapter, account)
	t.Run("delete removes snapshots", func(t *testing.T) {
		stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: "snapshotted", Size: 1}, strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		address, err := azureBlobURL(account, account.Bucket, "snapshotted")
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := http.NewRequestWithContext(t.Context(), http.MethodPut, address+"?"+url.Values{"comp": {"snapshot"}}.Encode(), http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		res, err := adapter.do(snapshot, account)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("snapshot status = %d", res.StatusCode)
		}
		if err := adapter.Delete(t.Context(), account, s3Record(stored)); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := adapter.Head(t.Context(), account, s3Record(stored)); !IsNotFound(err) {
			t.Fatalf("Head after delete: %v", err)
		}
	})
}

func TestEmulatorS3CompatibleProvider(t *testing.T) {
	endpoint := os.Getenv("BUCKETMUX_S3_EMULATOR_ENDPOINT")
	if endpoint == "" || testing.Short() {
		t.Skip("set BUCKETMUX_S3_EMULATOR_ENDPOINT")
	}
	account := domain.ProviderAccount{ID: "emulator", Kind: domain.ProviderKindS3Compat, Endpoint: endpoint, Region: "us-east-1", Bucket: "bucketmux-it",
		AccessKey: os.Getenv("BUCKETMUX_S3_EMULATOR_ACCESS_KEY"), SecretKey: os.Getenv("BUCKETMUX_S3_EMULATOR_SECRET_KEY"),
		Settings: map[string]string{"multipart_threshold_bytes": "5242880", "multipart_part_size_bytes": "5242880"}}
	adapter := NewS3CompatAdapter()
	address, err := bucketURL(account, account.Bucket)
	if err != nil {
		t.Fatal(err)
	}
	create, err := http.NewRequestWithContext(t.Context(), http.MethodPut, address, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	res, err := adapter.send("create bucket", create, account, emptyPayloadHash)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusConflict {
		t.Fatalf("create bucket status = %d", res.StatusCode)
	}
	if health := adapter.Health(t.Context(), account); health.Status != domain.ProviderHealthHealthy {
		t.Fatalf("health = %+v", health)
	}
	exerciseBlobAdapter(t, adapter, account)
}

type rangeAdapter interface {
	Adapter
	RangeReader
	ObjectLister
}

// exerciseBlobAdapter runs the shared behaviour against a real server, which
// verifies the request signatures itself.
func exerciseBlobAdapter(t *testing.T, adapter rangeAdapter, account domain.ProviderAccount) {
	t.Helper()
	for name, tt := range map[string]struct {
		key  string
		size int
	}{
		"empty":               {"it/empty", 0},
		"reserved characters": {"it/a b+c$d=(e)'!*;,@.txt", 12},
		"unicode":             {"it/ñandú.txt", 7},
		"multipart":           {"it/large.bin", 2*(5<<20) + 123},
		"multipart exact":     {"it/exact.bin", 2 * (5 << 20)},
	} {
		t.Run(name, func(t *testing.T) {
			data := patterned(tt.size)
			stored, err := adapter.Put(t.Context(), account, domain.PutObjectInput{Key: tt.key, Size: int64(tt.size), ContentType: "application/x-bucketmux", ChecksumSHA256: "abc123"}, opaqueReader{bytes.NewReader(data)})
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			record := s3Record(stored)
			head, err := adapter.Head(t.Context(), account, record)
			if err != nil || head.Size != int64(tt.size) || head.ChecksumSHA256 != "abc123" || head.ContentType != "application/x-bucketmux" {
				t.Fatalf("Head = %+v, %v", head, err)
			}
			if got := readAll(t, adapter, account, record); !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d", len(got), tt.size)
			}
			if tt.size > 8 {
				body, _, err := adapter.GetRange(t.Context(), account, record, 3, 5)
				if err != nil {
					t.Fatalf("GetRange: %v", err)
				}
				got, err := io.ReadAll(body)
				_ = body.Close()
				if err != nil || !bytes.Equal(got, data[3:8]) {
					t.Fatalf("range = %v, %v", got, err)
				}
			}
			page, err := adapter.ListObjects(t.Context(), account, account.Bucket, tt.key, "", 10)
			if err != nil || len(page.Objects) != 1 || page.Objects[0].Key != tt.key || page.Objects[0].Size != int64(tt.size) {
				t.Fatalf("ListObjects = %+v, %v", page, err)
			}
			for attempt := range 2 {
				if err := adapter.Delete(t.Context(), account, record); err != nil {
					t.Fatalf("Delete %s: %v", strconv.Itoa(attempt), err)
				}
			}
			if _, err := adapter.Head(t.Context(), account, record); !IsNotFound(err) {
				t.Fatalf("Head after delete: %v", err)
			}
		})
	}
}
