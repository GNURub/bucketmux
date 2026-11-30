package gateway

import (
	"context"
	"encoding/xml"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/domain"
	placement "github.com/gnurub/bucketmux/internal/router"
)

var topologyIDs = []string{"r2-a", "s3-a", "r2-b", "s3-b"}

type topology struct {
	t       *testing.T
	handler *Handler
	dataDir string
	targets map[string][]string
	// bodies is the current content of every key.
	bodies map[string]string
}

func newTopology(t *testing.T, replicas []domain.PlacementReplicaRule, targets map[string][]string) *topology {
	t.Helper()
	dataDir := t.TempDir()
	var providers []config.ProviderConfig
	for _, id := range topologyIDs {
		providers = append(providers, config.ProviderConfig{ID: id, Name: id, Kind: string(domain.ProviderKindLocal), Bucket: "storage", Priority: 1, Enabled: new(true), Settings: map[string]string{"path": filepath.Join(dataDir, "providers", id)}})
	}
	// The workers stop at once, so that the test runs replication and cleanups
	// itself.
	ctx, stopWorkers := context.WithCancel(context.Background())
	svc, err := app.NewService(ctx, config.Config{
		Server: config.ServerConfig{Addr: ":0", DataDir: dataDir, DBPath: filepath.Join(dataDir, "store.db"), MasterKey: "topology-master"},
		S3:     config.S3Config{AccessKey: "ak", SecretKey: "sk", Region: "auto"},
		Buckets: []config.BucketConfig{{Name: "images", Placement: &config.PlacementConfig{
			Strategy: domain.PlacementStrategyRendezvous,
			Shards:   []domain.PlacementShard{{Provider: "r2-a", Weight: 1}, {Provider: "s3-a", Weight: 1}},
			Replicas: replicas,
		}}},
		Providers: providers,
	})
	stopWorkers()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return &topology{t: t, handler: NewHandler(svc), dataDir: dataDir, targets: targets, bodies: map[string]string{}}
}

// settle runs the replication queue and the blob cleanups until nothing is due.
func (e *topology) settle() {
	e.t.Helper()
	svc := e.handler.svc
	for range 1000 {
		replica, claimed, err := svc.Store.ClaimNextObjectReplica(e.t.Context())
		if err != nil {
			e.t.Fatal(err)
		}
		if !claimed {
			drainCleanups(e.t, e.handler)
			return
		}
		if err := svc.RunObjectReplication(e.t.Context(), replica.Bucket, replica.Key, replica.ProviderAccountID); err != nil {
			e.t.Fatalf("replicate %s to %s: %v", replica.Key, replica.ProviderAccountID, err)
		}
	}
	e.t.Fatal("the replication queue did not drain")
}

func (e *topology) put(key, body string) string {
	e.t.Helper()
	response := mustPut(e.t, e.handler, "/images/"+key, body)
	e.bodies[key] = body
	return response.Header().Get("X-S3LS-Provider-Account")
}

func (e *topology) primary(key string) string {
	e.t.Helper()
	object, err := e.handler.svc.Store.GetObject(e.t.Context(), "images", key)
	if err != nil {
		e.t.Fatal(err)
	}
	return object.ProviderAccountID
}

// requireExactCopies asserts that every provider stores exactly the current
// bodies of the objects it holds as primary or target, and nothing else.
func (e *topology) requireExactCopies() {
	e.t.Helper()
	want := map[string][]string{}
	for key, body := range e.bodies {
		primary := e.primary(key)
		for _, id := range append([]string{primary}, e.targets[primary]...) {
			want[id] = append(want[id], body)
		}
		replicas, err := e.handler.svc.Store.ListObjectReplicas(e.t.Context(), "images", key)
		if err != nil {
			e.t.Fatal(err)
		}
		var rows []string
		for _, replica := range replicas {
			if replica.Status != "succeeded" {
				e.t.Fatalf("%s: replica %+v", key, replica)
			}
			rows = append(rows, replica.ProviderAccountID)
		}
		if !slices.Equal(rows, e.targets[primary]) {
			e.t.Fatalf("%s on %s: replicas %v, want %v", key, primary, rows, e.targets[primary])
		}
	}
	for _, id := range topologyIDs {
		var got []string
		err := filepath.WalkDir(filepath.Join(e.dataDir, "providers", id), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			content, readErr := os.ReadFile(path)
			got = append(got, string(content))
			return readErr
		})
		if err != nil && !os.IsNotExist(err) {
			e.t.Fatal(err)
		}
		slices.Sort(got)
		slices.Sort(want[id])
		if !slices.Equal(got, want[id]) {
			e.t.Fatalf("%s stores %q, want %q", id, got, want[id])
		}
	}
}

func (e *topology) setEnabled(enabled bool, ids ...string) {
	e.t.Helper()
	for _, id := range ids {
		account, err := e.handler.svc.Store.GetProvider(e.t.Context(), id)
		if err != nil {
			e.t.Fatal(err)
		}
		account.Enabled = enabled
		if err := e.handler.svc.Store.UpsertProvider(e.t.Context(), account); err != nil {
			e.t.Fatal(err)
		}
	}
}

// requireReadFromReplica reads key with GET and HEAD and expects both to be
// served by a copy.
func (e *topology) requireReadFromReplica(key string) {
	e.t.Helper()
	primary := e.primary(key)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		response := serve(e.handler, method, "/images/"+key, "")
		expectStatus(e.t, response, http.StatusOK)
		served := response.Header().Get("X-S3LS-Provider-Account")
		if !slices.Contains(e.targets[primary], served) {
			e.t.Fatalf("%s %s served by %q, want a copy among %v", method, key, served, e.targets[primary])
		}
		if method == http.MethodGet && response.Body.String() != e.bodies[key] {
			e.t.Fatalf("GET %s = %q", key, response.Body.String())
		}
	}
}

func (e *topology) multipart(key string, parts ...string) {
	e.t.Helper()
	e.handler.svc.MinMultipartPartBytes = 1
	uploadID := startUpload(e.t, e.handler, "/images/"+key)
	var listed strings.Builder
	for i, part := range parts {
		response := mustPut(e.t, e.handler, fmt.Sprintf("/images/%s?partNumber=%d&uploadId=%s", key, i+1, uploadID), part)
		fmt.Fprintf(&listed, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, response.Header().Get("ETag"))
	}
	response := serve(e.handler, http.MethodPost, "/images/"+key+"?uploadId="+uploadID, "<CompleteMultipartUpload>"+listed.String()+"</CompleteMultipartUpload>")
	expectStatus(e.t, response, http.StatusOK, "CompleteMultipartUploadResult")
	e.bodies[key] = strings.Join(parts, "")
}

func TestPlacementRoutingThroughTheS3Gateway(t *testing.T) {
	for _, tt := range []struct {
		name     string
		replicas []domain.PlacementReplicaRule
		targets  map[string][]string
		copies   int
	}{
		{
			name:     "every object on both copy providers",
			replicas: []domain.PlacementReplicaRule{{To: []string{"r2-b", "s3-b"}}},
			targets:  map[string][]string{"r2-a": {"r2-b", "s3-b"}, "s3-a": {"r2-b", "s3-b"}},
			copies:   3,
		},
		{
			name:     "paired",
			replicas: []domain.PlacementReplicaRule{{From: []string{"r2-a"}, To: []string{"r2-b"}}, {From: []string{"s3-a"}, To: []string{"s3-b"}}},
			targets:  map[string][]string{"r2-a": {"r2-b"}, "s3-a": {"s3-b"}},
			copies:   2,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newTopology(t, tt.replicas, tt.targets)
			shards := []domain.PlacementShard{{Provider: "r2-a", Weight: 1}, {Provider: "s3-a", Weight: 1}}

			// Objects spread over both shards as the ranking says, whatever the
			// write path.
			keys := map[string][]string{}
			for i := range 20 {
				key := fmt.Sprintf("object-%02d", i)
				primary := e.put(key, "body of "+key)
				if want := placement.RankShards(shards, "images", key)[0]; primary != want || e.primary(key) != want {
					t.Fatalf("%s placed on %s, want %s", key, primary, want)
				}
				keys[primary] = append(keys[primary], key)
			}
			if len(keys["r2-a"]) < 3 || len(keys["s3-a"]) < 3 || len(keys) != 2 {
				t.Fatalf("keys = %v", keys)
			}
			e.multipart("assembled", "first part, ", "second part")
			response := serve(e.handler, http.MethodPut, "/images/copied", "", headerMap{"x-amz-copy-source": "/images/object-00"})
			expectStatus(t, response, http.StatusOK)
			e.bodies["copied"] = e.bodies["object-00"]
			for _, key := range []string{"assembled", "copied"} {
				if want := placement.RankShards(shards, "images", key)[0]; e.primary(key) != want {
					t.Fatalf("%s placed on %s, want %s", key, e.primary(key), want)
				}
			}
			e.settle()
			e.requireExactCopies()
			total := 0
			for key := range e.bodies {
				total += 1 + len(e.targets[e.primary(key)])
			}
			if total != tt.copies*len(e.bodies) {
				t.Fatalf("%d copies of %d objects, want %d each", total, len(e.bodies), tt.copies)
			}

			onR2, otherOnR2 := keys["r2-a"][0], keys["r2-a"][1]
			// An unavailable shard is read from its copies first.
			if err := e.handler.svc.Store.MarkProviderUnavailable(t.Context(), "r2-a", "unavailable", "outage", time.Time{}); err != nil {
				t.Fatal(err)
			}
			e.requireReadFromReplica(onR2)
			if err := e.handler.svc.Store.ClearProviderUnavailable(t.Context(), "r2-a"); err != nil {
				t.Fatal(err)
			}
			// A disabled shard that lost its storage is read from its copies.
			e.setEnabled(false, "r2-a")
			storage := filepath.Join(e.dataDir, "providers", "r2-a")
			if err := os.Rename(storage, storage+".offline"); err != nil {
				t.Fatal(err)
			}
			e.requireReadFromReplica(onR2)
			if err := os.Rename(storage+".offline", storage); err != nil {
				t.Fatal(err)
			}

			// While it is disabled, new keys and overwrites of its keys go to the
			// other shard only, and overwrites leave nothing behind.
			for _, key := range []string{onR2, "new-1", "new-2", "new-3", "new-4"} {
				if primary := e.put(key, "written during the outage of r2-a: "+key); primary != "s3-a" {
					t.Fatalf("%s placed on %s, want s3-a", key, primary)
				}
			}
			e.settle()
			e.requireExactCopies()

			// Back again, an overwrite returns to the ranked shard and cleans the
			// copies it had elsewhere.
			e.setEnabled(true, "r2-a")
			if primary := e.put(onR2, "back on r2-a"); primary != "r2-a" {
				t.Fatalf("placed on %s, want r2-a", primary)
			}
			e.settle()
			e.requireExactCopies()

			// With every shard out the S3 error is the usual one, and the copy
			// providers take no primary.
			e.setEnabled(false, "r2-a", "s3-a")
			for _, key := range []string{otherOnR2, "refused"} {
				refused := serve(e.handler, http.MethodPut, "/images/"+key, "must not be stored")
				expectStatus(t, refused, http.StatusInsufficientStorage, "<Code>InsufficientStorage</Code>")
				var body struct {
					Code string `xml:"Code"`
				}
				if err := xml.Unmarshal(refused.Body.Bytes(), &body); err != nil || body.Code != "InsufficientStorage" {
					t.Fatalf("error body = %s, %v", refused.Body.String(), err)
				}
			}
			e.setEnabled(true, "r2-a", "s3-a")
			e.settle()
			e.requireExactCopies()

			// Deleting removes every copy.
			for _, key := range slices.Collect(maps.Keys(e.bodies)) {
				expectStatus(t, serve(e.handler, http.MethodDelete, "/images/"+key, ""), http.StatusNoContent)
				delete(e.bodies, key)
			}
			e.settle()
			e.requireExactCopies()
			expectStatus(t, serve(e.handler, http.MethodGet, "/images/"+onR2, ""), http.StatusNotFound)
		})
	}
}
