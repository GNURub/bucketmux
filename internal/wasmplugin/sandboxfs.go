package wasmplugin

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/tetratelabs/wazero"
	experimentalsys "github.com/tetratelabs/wazero/experimental/sys"
	experimentalsysfs "github.com/tetratelabs/wazero/experimental/sysfs"
	wazerosys "github.com/tetratelabs/wazero/sys"
)

// sandboxFS confines an untrusted guest to one host directory.
//
// wazero's directory mounts do not isolate the guest: they join paths as text
// and let the host follow any symbolic link. sandboxFS therefore refuses to
// create symbolic or hard links, and only forwards paths that stay lexically
// inside the directory without traversing a link. The checks are not atomic
// with the operation that follows, which is safe only because the directory is
// private to one single-threaded guest that cannot create links.
//
// UnimplementedFS is embedded, instead of the wrapped file system, so that any
// operation added by a future wazero version is denied rather than forwarded.
type sandboxFS struct {
	experimentalsys.UnimplementedFS

	root     string
	inner    experimentalsys.FS
	readOnly bool
}

var _ experimentalsys.FS = (*sandboxFS)(nil)

func newSandboxFS(dir string, readOnly bool) *sandboxFS {
	inner := experimentalsysfs.DirFS(dir)
	if readOnly {
		inner = &experimentalsysfs.ReadFS{FS: inner}
	}
	return &sandboxFS{root: dir, inner: inner, readOnly: readOnly}
}

// sandboxMounts exposes inputDir read-only at /input and outputDir at /output.
func sandboxMounts(inputDir, outputDir string) (wazero.FSConfig, error) {
	config := wazero.NewFSConfig()
	for _, mount := range []struct {
		fs        experimentalsys.FS
		guestPath string
	}{
		{fs: newSandboxFS(inputDir, true), guestPath: "/input"},
		{fs: newSandboxFS(outputDir, false), guestPath: "/output"},
	} {
		mountable, ok := config.(experimentalsysfs.FSConfig)
		if !ok {
			return nil, errors.New("wazero does not support restricted file system mounts")
		}
		config = mountable.WithSysFSMount(mount.fs, mount.guestPath)
	}
	return config, nil
}

// resolve validates a guest path and returns the form to forward to the host.
func (s *sandboxFS) resolve(name string) (string, experimentalsys.Errno) {
	cleaned := path.Clean(strings.TrimLeft(name, "/"))
	// ToSlash only differs where the host has a second path separator.
	if !fs.ValidPath(cleaned) || filepath.ToSlash(cleaned) != cleaned {
		return "", experimentalsys.EPERM
	}
	if cleaned == "." {
		return cleaned, 0
	}
	current := s.root
	for _, component := range strings.Split(cleaned, "/") {
		current = filepath.Join(current, component)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			break // nothing below a missing component can be a link
		}
		if err != nil {
			return "", experimentalsys.UnwrapOSError(err)
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return "", experimentalsys.EPERM
		}
	}
	// A trailing slash requires the target to be a directory.
	if strings.HasSuffix(name, "/") {
		cleaned += "/"
	}
	return cleaned, 0
}

// resolveEntry is resolve for operations that remove or move a directory entry,
// which must not apply to the mounted directory itself.
func (s *sandboxFS) resolveEntry(name string) (string, experimentalsys.Errno) {
	resolved, errno := s.resolve(name)
	if errno == 0 && resolved == "." {
		return "", experimentalsys.EPERM
	}
	return resolved, errno
}

func (s *sandboxFS) OpenFile(name string, flag experimentalsys.Oflag, perm fs.FileMode) (experimentalsys.File, experimentalsys.Errno) {
	// ReadFS only inspects the access mode, but a guest may combine read-only
	// access with flags that create or truncate.
	if s.readOnly && flag&(experimentalsys.O_CREAT|experimentalsys.O_TRUNC) != 0 {
		return nil, experimentalsys.EROFS
	}
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return nil, errno
	}
	return s.inner.OpenFile(resolved, flag, perm)
}

func (s *sandboxFS) Lstat(name string) (wazerosys.Stat_t, experimentalsys.Errno) {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return wazerosys.Stat_t{}, errno
	}
	return s.inner.Lstat(resolved)
}

func (s *sandboxFS) Stat(name string) (wazerosys.Stat_t, experimentalsys.Errno) {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return wazerosys.Stat_t{}, errno
	}
	return s.inner.Stat(resolved)
}

func (s *sandboxFS) Readlink(name string) (string, experimentalsys.Errno) {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return "", errno
	}
	return s.inner.Readlink(resolved)
}

func (s *sandboxFS) Mkdir(name string, perm fs.FileMode) experimentalsys.Errno {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return errno
	}
	return s.inner.Mkdir(resolved, perm)
}

func (s *sandboxFS) Chmod(name string, perm fs.FileMode) experimentalsys.Errno {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return errno
	}
	return s.inner.Chmod(resolved, perm)
}

func (s *sandboxFS) Utimens(name string, atim, mtim int64) experimentalsys.Errno {
	resolved, errno := s.resolve(name)
	if errno != 0 {
		return errno
	}
	return s.inner.Utimens(resolved, atim, mtim)
}

func (s *sandboxFS) Rename(from, to string) experimentalsys.Errno {
	resolvedFrom, errno := s.resolveEntry(from)
	if errno != 0 {
		return errno
	}
	resolvedTo, errno := s.resolveEntry(to)
	if errno != 0 {
		return errno
	}
	return s.inner.Rename(resolvedFrom, resolvedTo)
}

func (s *sandboxFS) Rmdir(name string) experimentalsys.Errno {
	resolved, errno := s.resolveEntry(name)
	if errno != 0 {
		return errno
	}
	return s.inner.Rmdir(resolved)
}

func (s *sandboxFS) Unlink(name string) experimentalsys.Errno {
	resolved, errno := s.resolveEntry(name)
	if errno != 0 {
		return errno
	}
	return s.inner.Unlink(resolved)
}

// Symlink is denied: a link would let later paths leave the directory.
func (s *sandboxFS) Symlink(string, string) experimentalsys.Errno {
	return experimentalsys.EPERM
}

// Link is denied: plugin outputs have no need for aliased files.
func (s *sandboxFS) Link(string, string) experimentalsys.Errno {
	return experimentalsys.EPERM
}
