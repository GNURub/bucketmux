package wasmplugin

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func buildProbe(t *testing.T) []byte {
	t.Helper()
	if testing.Short() {
		t.Skip("building the WASI probe guest requires the Go toolchain")
	}
	output := filepath.Join(t.TempDir(), "fsprobe.wasm")
	command := exec.Command("go", "build", "-o", output, "./testdata/fsprobe")
	command.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if logs, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build probe guest: %v\n%s", err, logs)
	}
	module, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	return module
}

// runProbe executes the guest with its workspace nested under root, so that the
// guest's relative escape attempts can never resolve above root.
func runProbe(t *testing.T, module []byte, root, probe string) (*Execution, error) {
	t.Helper()
	tempRoot := filepath.Join(root, "l1", "l2", "tmp")
	if err := os.MkdirAll(tempRoot, 0o750); err != nil {
		t.Fatal(err)
	}
	plugin := domain.WASMPlugin{ID: "probe", Name: "Probe", ABIVersion: domain.WASMPluginABIV1, TimeoutMillis: 60_000, MemoryLimitBytes: 256 << 20, MaxInputBytes: 1 << 20, MaxOutputBytes: 1 << 20, MaxAttempts: 1}
	invocation := domain.WASMPluginInvocation{Event: domain.WASMPluginEventObjectCreated, JobID: "probe", Config: map[string]string{"probe": probe}, Object: domain.WASMPluginObject{Bucket: "images", Key: "in.txt", Size: 5}}
	return NewRuntime(tempRoot).Execute(context.Background(), module, plugin, invocation, strings.NewReader("input"))
}

func assertDenied(t *testing.T, report map[string]string, operations ...string) {
	t.Helper()
	for _, operation := range operations {
		if !strings.HasPrefix(report[operation], "error: ") {
			t.Errorf("guest operation %q = %q, want it to be denied", operation, report[operation])
		}
	}
}

func TestSandboxGuestFilesystem(t *testing.T) {
	module := buildProbe(t)

	t.Run("symlinks cannot escape the output mount", func(t *testing.T) {
		root := t.TempDir()
		secret := filepath.Join(root, "canary", "secret.txt")
		if err := os.MkdirAll(filepath.Dir(secret), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(secret, []byte("host-secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		execution, err := runProbe(t, module, root, "escape")
		if err != nil {
			t.Fatalf("Execute() error = %v", err)
		}
		defer func() { _ = execution.Close() }()
		report := execution.Result.Metadata
		assertDenied(t, report, "symlink", "read-through-link", "create-through-link", "overwrite-through-link", "nested-symlink", "dangling-symlink", "hard-link", "hard-link-input")
		if report["leaked"] != "" {
			t.Errorf("guest read a host file: %q", report["leaked"])
		}
		if data, err := os.ReadFile(secret); err != nil || string(data) != "host-secret" {
			t.Errorf("host canary = %q, %v; want it unchanged", data, err)
		}
		if _, err := os.Lstat(filepath.Join(root, "canary", "planted.txt")); !os.IsNotExist(err) {
			t.Errorf("guest created a host file: Lstat error = %v", err)
		}
	})

	t.Run("input mount is read-only", func(t *testing.T) {
		execution, err := runProbe(t, module, t.TempDir(), "read-only-input")
		if err != nil {
			t.Fatalf("Execute() error = %v", err)
		}
		defer func() { _ = execution.Close() }()
		report := execution.Result.Metadata
		assertDenied(t, report, "input-symlink", "input-hard-link", "input-write", "input-create-for-write", "input-create-read-only", "input-truncate-read-only", "input-mkdir", "input-rename", "input-remove", "rename-input-to-output")
		if report["input-entries"] != "object" || report["input-content"] != "input" || report["input-read"] != "ok" || report["input-list"] != "ok" {
			t.Errorf("input mount was altered or unreadable: %v", report)
		}
	})

	t.Run("regular file operations keep working", func(t *testing.T) {
		execution, err := runProbe(t, module, t.TempDir(), "legitimate")
		if err != nil {
			t.Fatalf("Execute() error = %v", err)
		}
		defer func() { _ = execution.Close() }()
		if report := execution.Result.Metadata; report["legitimate"] != "ok" {
			t.Fatalf("legitimate guest operations = %v", report)
		}
		derived, err := execution.OpenDerived("a/result.txt")
		if err != nil {
			t.Fatalf("OpenDerived() error = %v", err)
		}
		defer func() { _ = derived.Close() }()
		if data, err := io.ReadAll(derived); err != nil || string(data) != "input+appended" {
			t.Fatalf("derived data = %q, %v", data, err)
		}
	})
}

func TestOpenDerivedDoesNotFollowLinksOutOfTheOutputDirectory(t *testing.T) {
	root := t.TempDir()
	outputDir := filepath.Join(root, "output")
	if err := os.MkdirAll(outputDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("host-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(outputDir, "rel")); err != nil {
		t.Skipf("symlinks are not available: %v", err)
	}
	execution := &Execution{OutputDir: outputDir}
	if file, err := execution.OpenDerived("rel/secret.txt"); err == nil {
		_ = file.Close()
		t.Fatal("OpenDerived() followed a link out of the output directory")
	}
}
