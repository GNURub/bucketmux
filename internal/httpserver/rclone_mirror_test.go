package httpserver

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/config"
)

// TestRcloneMirrorWorkload replays a deployment where rclone mirrors a
// directory into a bucket every few seconds: it seeds the bucket, then times
// the syncs that find nothing to copy and counts the requests each one costs,
// at BucketMux and at the remote provider behind it.
//
//	BUCKETMUX_RUN_RCLONE_MIRROR=1 go test ./internal/httpserver -run TestRcloneMirrorWorkload -v
//
// MIRROR_FILES sets the number of files (default 10000), MIRROR_PRIMARY "local"
// or "remote" where new objects go, MIRROR_FLAGS extra rclone flags.
func TestRcloneMirrorWorkload(t *testing.T) {
	if os.Getenv("BUCKETMUX_RUN_RCLONE_MIRROR") != "1" {
		t.Skip("set BUCKETMUX_RUN_RCLONE_MIRROR=1 to run")
	}
	rclone, err := exec.LookPath("rclone")
	if err != nil {
		t.Skip("rclone is not installed")
	}
	files := envInt(t, "MIRROR_FILES", 10000)
	primary := os.Getenv("MIRROR_PRIMARY")
	if primary == "" {
		primary = "local"
	}
	remote := newCountingS3(t)
	dir := t.TempDir()
	svc := startMirrorService(t, dir, remote.URL, primary)
	requests := &methodCounter{}
	server := httptest.NewServer(requests.wrap(NewHTTPHandler(svc)))
	t.Cleanup(server.Close)

	source := filepath.Join(dir, "source")
	writeMirrorSource(t, source, files)
	sync := func() time.Duration {
		started := time.Now()
		args := []string{"sync", "--config", "/dev/null", "--no-update-modtime", "--log-level", "ERROR",
			"--delete-after", "--s3-no-head", "--transfers", "4", "--checkers", "4", "--retries", "1", "--stats", "0"}
		args = append(args, strings.Fields(os.Getenv("MIRROR_FLAGS"))...)
		cmd := exec.Command(rclone, append(args, source+"/", "bucketmux:media/")...)
		cmd.Env = append(os.Environ(),
			"RCLONE_CONFIG_BUCKETMUX_TYPE=s3", "RCLONE_CONFIG_BUCKETMUX_PROVIDER=Other",
			"RCLONE_CONFIG_BUCKETMUX_ACCESS_KEY_ID=mirror-access", "RCLONE_CONFIG_BUCKETMUX_SECRET_ACCESS_KEY=mirror-secret",
			"RCLONE_CONFIG_BUCKETMUX_ENDPOINT="+server.URL, "RCLONE_CONFIG_BUCKETMUX_REGION=us-east-1",
			"RCLONE_CONFIG_BUCKETMUX_FORCE_PATH_STYLE=true", "RCLONE_CONFIG_BUCKETMUX_LIST_VERSION=2",
			"RCLONE_CONFIG_BUCKETMUX_NO_CHECK_BUCKET=true", "RCLONE_CONFIG_BUCKETMUX_NO_HEAD_OBJECT=true",
			"RCLONE_CONFIG_BUCKETMUX_USE_MULTIPART_UPLOADS=false")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("rclone sync: %v\n%s", err, output)
		}
		return time.Since(started)
	}

	seeded := sync()
	t.Logf("seed: %d files in %v; BucketMux %v; remote %v", files, seeded.Round(time.Millisecond), requests.take(), remote.take())
	for run := 1; run <= 3; run++ {
		elapsed := sync()
		gateway, provider := requests.take(), remote.take()
		t.Logf("idle sync %d: %v; BucketMux %v; remote %v", run, elapsed.Round(time.Millisecond), gateway, provider)
		if gateway["PUT"] > 0 || gateway["DELETE"] > 0 {
			t.Errorf("idle sync %d wrote: %v", run, gateway)
		}
	}

	// A file changed with the same size, a new file and a removed one.
	changed := filepath.Join(source, "events", "0", "file-0.jpg")
	content, err := os.ReadFile(changed)
	if err != nil {
		t.Fatal(err)
	}
	content[0] ^= 0xff
	if err := os.WriteFile(changed, content, 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(changed, future, future); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "events", "0", "added.jpg"), []byte("added"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(source, "events", "1", "file-1.jpg")); err != nil {
		t.Fatal(err)
	}
	sync()
	if got := requests.take(); got["PUT"] != 2 || got["DELETE"] != 1 {
		t.Errorf("sync after changes: %v, want two PUTs and one DELETE", got)
	}
	for key, want := range map[string]string{"events/0/file-0.jpg": string(content), "events/0/added.jpg": "added"} {
		stored, _, err := svc.GetObject(context.Background(), "media", key)
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		body, _ := io.ReadAll(stored)
		_ = stored.Close()
		if string(body) != want {
			t.Errorf("%s was not mirrored", key)
		}
	}
	if _, err := svc.HeadObject(context.Background(), "media", "events/1/file-1.jpg"); err == nil {
		t.Error("the removed file is still current")
	}
}

// TestMediaMirrorScript runs a mirror script, such as WODira's
// start-media-mirror.sh, with busybox tools and checks what each of its passes
// sends to BucketMux.
//
//	BUCKETMUX_RUN_RCLONE_MIRROR=1 MIRROR_SCRIPT=path go test ./internal/httpserver -run TestMediaMirrorScript -v
func TestMediaMirrorScript(t *testing.T) {
	script := os.Getenv("MIRROR_SCRIPT")
	if os.Getenv("BUCKETMUX_RUN_RCLONE_MIRROR") != "1" || script == "" {
		t.Skip("set BUCKETMUX_RUN_RCLONE_MIRROR=1 and MIRROR_SCRIPT to run")
	}
	rclone, err := exec.LookPath("rclone")
	if err != nil {
		t.Skip("rclone is not installed")
	}
	busybox, err := exec.LookPath("busybox")
	if err != nil {
		t.Skip("busybox is not installed")
	}
	remote := newCountingS3(t)
	dir := t.TempDir()
	svc := startMirrorService(t, dir, remote.URL, "remote")
	requests := &methodCounter{}
	server := httptest.NewServer(requests.wrap(NewHTTPHandler(svc)))
	t.Cleanup(server.Close)
	source := filepath.Join(dir, "source")
	writeMirrorSource(t, source, envInt(t, "MIRROR_FILES", 2000))

	// The container's tools: busybox applets and rclone.
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, applet := range []string{"sh", "find", "stat", "awk", "cmp", "mv", "mkdir", "date", "sleep", "cat"} {
		if err := os.Symlink(busybox, filepath.Join(bin, applet)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(rclone, filepath.Join(bin, "rclone")); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(script)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.NewReplacer(
		"source_dir=/uploads/", "source_dir="+source+"/",
		"http://bucketmux:8080", server.URL,
		"/tmp/", filepath.Join(dir, "state")+"/",
	).Replace(string(original))
	local := filepath.Join(dir, "mirror.sh")
	if err := os.WriteFile(local, []byte(text), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(bin, "sh"), local)
	cmd.Env = []string{"PATH=" + bin, "HOME=" + dir, "BUCKETMUX_S3_ACCESS_KEY=mirror-access", "BUCKETMUX_S3_SECRET_KEY=mirror-secret",
		"MEDIA_MIRROR_INTERVAL_SECONDS=1", "MEDIA_MIRROR_RECONCILE_SECONDS=20", "MEDIA_MIRROR_FULL_SYNC_SECONDS=86400"}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	lines := make(chan string, 100)
	go func() {
		buffer := make([]byte, 4096)
		var pending string
		for {
			n, err := output.Read(buffer)
			pending += string(buffer[:n])
			for {
				i := strings.IndexByte(pending, '\n')
				if i < 0 {
					break
				}
				lines <- pending[:i]
				pending = pending[i+1:]
			}
			if err != nil {
				close(lines)
				return
			}
		}
	}()
	await := func(want string) {
		t.Helper()
		deadline := time.After(2 * time.Minute)
		for {
			select {
			case line, ok := <-lines:
				if !ok {
					t.Fatalf("script exited while waiting for %q", want)
				}
				t.Logf("script: %s", line)
				if strings.Contains(line, "failed") {
					t.Fatalf("pass failed: %s", line)
				}
				if strings.Contains(line, want) {
					return
				}
			case <-deadline:
				t.Fatalf("no %q", want)
			}
		}
	}
	idle := func(name string) {
		t.Helper()
		requests.take()
		time.Sleep(4 * time.Second)
		if got := requests.take(); len(got) > 0 {
			t.Errorf("%s: idle cycles sent %v", name, got)
		}
	}
	content := func(key string) string {
		t.Helper()
		body, _, err := svc.GetObject(context.Background(), "media", key)
		if err != nil {
			return "<" + err.Error() + ">"
		}
		defer func() { _ = body.Close() }()
		data, _ := io.ReadAll(body)
		return string(data)
	}

	await("complete (full)")
	t.Logf("full pass: BucketMux %v", requests.take())
	idle("after the full pass")

	// A same-size change written with a modification time before its upload,
	// which a pass comparing upload times misses, and a new file.
	changed := filepath.Join(source, "events", "0", "file-0.jpg")
	data, err := os.ReadFile(changed)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(changed, data, 0o644); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(changed, past, past); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "events", "0", "added.jpg"), []byte("added"), 0o644); err != nil {
		t.Fatal(err)
	}
	await("complete (changed)")
	got := requests.take()
	t.Logf("changed pass: BucketMux %v", got)
	if got["PUT"] != 2 || got["LIST"] != 0 || got["DELETE"] != 0 {
		t.Errorf("changed pass: %v, want two PUTs and no listing", got)
	}
	if content("events/0/file-0.jpg") != string(data) || content("events/0/added.jpg") != "added" {
		t.Error("the changes were not mirrored")
	}
	idle("after the changes")

	if err := os.Remove(filepath.Join(source, "events", "1", "file-1.jpg")); err != nil {
		t.Fatal(err)
	}
	await("complete (changed)")
	got = requests.take()
	t.Logf("removal pass: BucketMux %v", got)
	if got["DELETE"] != 1 || got["PUT"] != 0 {
		t.Errorf("removal pass: %v, want one DELETE", got)
	}
	if _, err := svc.HeadObject(context.Background(), "media", "events/1/file-1.jpg"); err == nil {
		t.Error("the removed file is still current")
	}

	// A change of mode alone, like a recursive chmod, uploads nothing.
	if err := os.Chmod(filepath.Join(source, "events", "2", "file-2.jpg"), 0o600); err != nil {
		t.Fatal(err)
	}
	await("complete (changed)")
	got = requests.take()
	t.Logf("mode change pass: BucketMux %v", got)
	if got["PUT"] != 0 || got["DELETE"] != 0 || got["HEAD"] != 1 {
		t.Errorf("mode change pass: %v, want one HEAD", got)
	}

	// An empty source, like an unmounted bind, deletes nothing.
	if err := os.Rename(source, source+".away"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(source, 0o755); err != nil {
		t.Fatal(err)
	}
	await("has no files")
	time.Sleep(2 * time.Second)
	if got := requests.take(); len(got) > 0 {
		t.Errorf("empty source: %v, want no request", got)
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(source+".away", source); err != nil {
		t.Fatal(err)
	}

	// Without changes, a reconciling pass still lists the bucket.
	await("complete (reconcile)")
	got = requests.take()
	t.Logf("reconcile pass: BucketMux %v", got)
	if got["LIST"] == 0 || got["HEAD"] != 0 || got["PUT"] != 0 || got["DELETE"] != 0 {
		t.Errorf("reconcile pass: %v, want only listings", got)
	}
}

func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return n
}

func startMirrorService(t *testing.T, dir, remoteURL, primary string) *app.Service {
	t.Helper()
	placement := ""
	if primary == "remote" {
		placement = "    placement:\n      shards:\n        - provider: \"r2-media\"\n"
	}
	yaml := fmt.Sprintf(`server:
  addr: "127.0.0.1:0"
  data_dir: %[1]q
  multipart_staging_dir: %[1]q
store:
  kind: "sqlite"
  sqlite:
    path: %[2]q
    max_open_conns: 4
    max_idle_conns: 4
coordination:
  kind: "database"
s3:
  region: "auto"
buckets:
  - name: "media"
%[3]s    versioning_enabled: true
    trash_enabled: true
    trash_retention_days: 30
providers:
  - id: "local-media"
    name: "local"
    kind: "local"
    bucket: "media"
    capacity_bytes: 107374182400
    priority: 10
    enabled: true
    settings:
      path: %[4]q
  - id: "r2-media"
    name: "remote"
    kind: "s3-compatible"
    endpoint: %[5]q
    region: "auto"
    bucket: "remote"
    access_key: "remote-access"
    secret_key: "remote-secret"
    capacity_bytes: 10737418240
    priority: 20
    enabled: true
`, filepath.Join(dir, "data"), filepath.Join(dir, "data", "switcher.db"), placement, filepath.Join(dir, "data", "local-media"), remoteURL)
	path := filepath.Join(dir, "config.yaml")
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MASTER_KEY", "mirror-master-key-0123456789abcdef")
	t.Setenv("S3_ACCESS_KEY", "mirror-access")
	t.Setenv("S3_SECRET_KEY", "mirror-secret")
	t.Setenv("ADMIN_ENABLED", "false")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := app.NewService(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

// writeMirrorSource writes small files of the sizes of a media library, in a
// few hundred directories.
func writeMirrorSource(t *testing.T, root string, files int) {
	t.Helper()
	random := rand.New(rand.NewPCG(1, 2))
	for i := range files {
		dir := filepath.Join(root, "events", strconv.Itoa(i%200))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		content := make([]byte, 2048+random.IntN(60<<10))
		for j := range content {
			content[j] = byte(random.Uint32())
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("file-%d.jpg", i)), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

type methodCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func (c *methodCounter) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := r.Method
		if r.Method == http.MethodGet && r.URL.Query().Has("list-type") {
			name = "LIST"
		}
		c.mu.Lock()
		if c.counts == nil {
			c.counts = map[string]int{}
		}
		c.counts[name]++
		c.mu.Unlock()
		next.ServeHTTP(w, r)
	})
}

func (c *methodCounter) take() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	counts := c.counts
	c.counts = nil
	if counts == nil {
		counts = map[string]int{}
	}
	return counts
}

// countingS3 is a remote S3 bucket that keeps objects in memory and counts the
// requests it serves. It checks no signatures.
type countingS3 struct {
	*httptest.Server
	methodCounter
	mu      sync.Mutex
	objects map[string][]byte
	uploads atomic.Int64
}

func newCountingS3(t *testing.T) *countingS3 {
	t.Helper()
	fake := &countingS3{objects: map[string][]byte{}}
	fake.Server = httptest.NewServer(fake.methodCounter.wrap(http.HandlerFunc(fake.serve)))
	t.Cleanup(fake.Close)
	return fake
}

func (f *countingS3) serve(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.objects[key] = body
		f.uploads.Add(1)
		w.Header().Set("ETag", `"remote"`)
	case http.MethodHead, http.MethodGet:
		body, ok := f.objects[key]
		if strings.Count(strings.Trim(key, "/"), "/") == 0 {
			// The bucket itself.
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("ETag", `"remote"`)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
	case http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}
