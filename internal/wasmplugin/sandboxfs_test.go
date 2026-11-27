package wasmplugin

import (
	"os"
	"path/filepath"
	"testing"

	experimentalsys "github.com/tetratelabs/wazero/experimental/sys"
)

// TestSandboxFSDoesNotTraverseLinks covers path confinement independently of
// the symlink creation ban, using a link planted by the host.
func TestSandboxFSDoesNotTraverseLinks(t *testing.T) {
	root := t.TempDir()
	mount := filepath.Join(root, "mount")
	outside := filepath.Join(root, "outside")
	for _, dir := range []string{filepath.Join(mount, "dir"), filepath.Join(outside, "empty")} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{filepath.Join(outside, "secret"), filepath.Join(mount, "file")} {
		if err := os.WriteFile(file, []byte("original"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{"out": "../outside", "secret-link": "../outside/secret", "dir/out": "../../outside", "dangling": "../outside/created"} {
		if err := os.Symlink(target, filepath.Join(mount, link)); err != nil {
			t.Skipf("symlinks are not available: %v", err)
		}
	}
	sandbox := newSandboxFS(mount, false)
	open := func(name string, flag experimentalsys.Oflag) experimentalsys.Errno {
		file, errno := sandbox.OpenFile(name, flag, 0o600)
		if errno == 0 {
			_ = file.Close()
		}
		return errno
	}
	operations := map[string]func(string) experimentalsys.Errno{
		"open":     func(p string) experimentalsys.Errno { return open(p, experimentalsys.O_RDONLY) },
		"create":   func(p string) experimentalsys.Errno { return open(p, experimentalsys.O_CREAT|experimentalsys.O_WRONLY) },
		"stat":     func(p string) experimentalsys.Errno { _, errno := sandbox.Stat(p); return errno },
		"lstat":    func(p string) experimentalsys.Errno { _, errno := sandbox.Lstat(p); return errno },
		"readlink": func(p string) experimentalsys.Errno { _, errno := sandbox.Readlink(p); return errno },
		"mkdir":    func(p string) experimentalsys.Errno { return sandbox.Mkdir(p, 0o700) },
		"chmod":    func(p string) experimentalsys.Errno { return sandbox.Chmod(p, 0o777) },
		"utimens":  func(p string) experimentalsys.Errno { return sandbox.Utimens(p, 1, 1) },
		"rmdir":    sandbox.Rmdir,
		"unlink":   sandbox.Unlink,
		"rename-from": func(p string) experimentalsys.Errno {
			return sandbox.Rename(p, "moved")
		},
		"rename-to": func(p string) experimentalsys.Errno { return sandbox.Rename("file", p) },
		"link-from": func(p string) experimentalsys.Errno { return sandbox.Link(p, "alias") },
		"link-to":   func(p string) experimentalsys.Errno { return sandbox.Link("file", p) },
		"symlink":   func(p string) experimentalsys.Errno { return sandbox.Symlink("file", p) },
	}
	hostile := []string{
		"out/secret", "out/empty", "out/new", "out", "out/", "secret-link", "dir/out/secret", "/out/secret", "dir//out/secret",
		"dangling", "..", "../outside/secret", "dir/../../outside/secret",
	}
	for operation, run := range operations {
		for _, name := range hostile {
			if errno := run(name); errno == 0 {
				t.Errorf("%s(%q) succeeded", operation, name)
			}
		}
	}
	if data, err := os.ReadFile(filepath.Join(outside, "secret")); err != nil || string(data) != "original" {
		t.Errorf("outside file = %q, %v", data, err)
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 2 {
		t.Errorf("outside directory changed: %v, %v", entries, err)
	}
	if _, errno := sandbox.Stat("file"); errno != 0 {
		t.Errorf("Stat(file) = %v", errno)
	}
}

func TestSandboxFSProtectsTheMountRoot(t *testing.T) {
	mount := t.TempDir()
	sandbox := newSandboxFS(mount, false)
	for _, name := range []string{".", "", "/"} {
		if _, errno := sandbox.Stat(name); errno != 0 {
			t.Errorf("Stat(%q) = %v, want the mount root", name, errno)
		}
		if errno := sandbox.Rmdir(name); errno != experimentalsys.EPERM {
			t.Errorf("Rmdir(%q) = %v, want EPERM", name, errno)
		}
		if errno := sandbox.Unlink(name); errno != experimentalsys.EPERM {
			t.Errorf("Unlink(%q) = %v, want EPERM", name, errno)
		}
		if errno := sandbox.Rename(name, "moved"); errno != experimentalsys.EPERM {
			t.Errorf("Rename(%q) = %v, want EPERM", name, errno)
		}
	}
	if err := os.WriteFile(filepath.Join(mount, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, errno := sandbox.Stat("file/"); errno == 0 {
		t.Error("a trailing slash on a regular file was accepted")
	}
}
