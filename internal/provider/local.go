package provider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"golang.org/x/sys/unix"
)

type LocalAdapter struct {
	baseDir string
}

func NewLocalAdapter(baseDir string) *LocalAdapter {
	return &LocalAdapter{baseDir: baseDir}
}

func (a *LocalAdapter) Put(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	remoteKey, err := safeRelativePath(input.StorageKey())
	if err != nil {
		return domain.StoredObject{}, err
	}
	directory, remoteBucket := a.writeBucket(account, input)
	path, err := a.objectPath(account, directory, remoteKey)
	if err != nil {
		return domain.StoredObject{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return domain.StoredObject{}, localWriteError("create local object dir", err)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".bucketmux-upload-*.tmp")
	if err != nil {
		return domain.StoredObject{}, localWriteError("create local object temp file", err)
	}
	tempPath := file.Name()
	committed := false
	defer func() {
		_ = file.Close()
		if !committed {
			_ = os.Remove(tempPath)
		}
	}()
	hash := sha256.New()
	written, err := io.Copy(file, io.TeeReader(body, hash))
	if err != nil {
		// The copy also reads the body, whose failures say nothing about this
		// storage.
		var failed *os.PathError
		if (errors.As(err, &failed) && failed.Path == tempPath) || isNoSpace(err) {
			return domain.StoredObject{}, localWriteError("write local object", err)
		}
		return domain.StoredObject{}, fmt.Errorf("write local object: %w", err)
	}
	if err := file.Sync(); err != nil {
		return domain.StoredObject{}, localWriteError("sync local object", err)
	}
	if err := file.Close(); err != nil {
		return domain.StoredObject{}, localWriteError("close local object", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return domain.StoredObject{}, localWriteError("commit local object", err)
	}
	committed = true
	checksum := hex.EncodeToString(hash.Sum(nil))
	contentType := input.ContentType
	if contentType == "" {
		contentType = mime.TypeByExtension(filepath.Ext(input.Key))
	}
	return domain.StoredObject{
		ProviderAccountID: account.ID,
		RemoteBucket:      remoteBucket,
		RemoteKey:         remoteKey,
		Size:              written,
		ContentType:       contentType,
		ETag:              `"` + checksum + `"`,
		ChecksumSHA256:    checksum,
	}, nil
}

func (a *LocalAdapter) PutPrepared(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, upload PreparedUpload) (domain.StoredObject, error) {
	if upload.File == nil {
		return domain.StoredObject{}, errors.New("prepared upload file is required")
	}
	remoteKey, err := safeRelativePath(input.StorageKey())
	if err != nil {
		return domain.StoredObject{}, err
	}
	directory, remoteBucket := a.writeBucket(account, input)
	path, err := a.objectPath(account, directory, remoteKey)
	if err != nil {
		return domain.StoredObject{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return domain.StoredObject{}, localWriteError("create local object dir", err)
	}
	// The prepared file may be on another disk than this storage.
	if err := upload.File.Sync(); err != nil {
		if isNoSpace(err) {
			return domain.StoredObject{}, localWriteError("sync prepared local object", err)
		}
		return domain.StoredObject{}, fmt.Errorf("sync prepared local object: %w", err)
	}
	if err := os.Rename(upload.File.Name(), path); err != nil {
		if errors.Is(err, unix.EXDEV) {
			if _, seekErr := upload.File.Seek(0, io.SeekStart); seekErr != nil {
				return domain.StoredObject{}, fmt.Errorf("rewind cross-device local upload: %w", seekErr)
			}
			return a.Put(ctx, account, input, upload.File)
		}
		return domain.StoredObject{}, localWriteError("commit prepared local object", err)
	}
	contentType := input.ContentType
	if contentType == "" {
		contentType = mime.TypeByExtension(filepath.Ext(input.Key))
	}
	return domain.StoredObject{
		ProviderAccountID: account.ID,
		RemoteBucket:      remoteBucket,
		RemoteKey:         remoteKey,
		Size:              upload.Size,
		ContentType:       contentType,
		ETag:              `"` + upload.ChecksumSHA256 + `"`,
		ChecksumSHA256:    upload.ChecksumSHA256,
	}, nil
}

func isNoSpace(err error) bool {
	return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}

// localStorageErrors say that the storage cannot take writes, whatever the
// object. Other errors, such as a name that is too long, stay unclassified.
var localStorageErrors = []error{unix.EACCES, unix.EPERM, unix.EROFS, unix.EIO, unix.ENODEV, unix.ENXIO, unix.ENOTCONN, unix.ESTALE, unix.ENOTDIR}

// localWriteError classifies a failed write to the storage of an account, so
// that the service can pause it and write elsewhere.
func localWriteError(op string, err error) error {
	if isNoSpace(err) {
		return &Error{Op: op, Kind: FailureQuota, Err: err}
	}
	if slices.ContainsFunc(localStorageErrors, func(target error) bool { return errors.Is(err, target) }) {
		return &Error{Op: op, Kind: FailureUnavailable, Err: err}
	}
	return fmt.Errorf("%s: %w", op, err)
}

func (a *LocalAdapter) Quota(_ context.Context, account domain.ProviderAccount) (int64, int64, string, error) {
	root, err := a.providerRoot(account)
	if err != nil {
		return 0, 0, "local-filesystem", err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return 0, 0, "local-filesystem", err
	}
	var stats unix.Statfs_t
	if err := unix.Statfs(root, &stats); err != nil {
		return 0, 0, "local-filesystem", fmt.Errorf("stat local filesystem quota: %w", err)
	}
	blockSize := int64(stats.Bsize)
	used := int64(stats.Blocks-stats.Bfree) * blockSize
	available := int64(stats.Bavail) * blockSize
	return used + available, used, "local-filesystem", nil
}

func (a *LocalAdapter) Capabilities(domain.ProviderAccount) domain.ProviderCapabilities {
	return domain.ProviderCapabilities{ListObjects: true, DiscoverBuckets: true, RemoteQuota: true, Checksums: true}
}

func (a *LocalAdapter) DiscoverBuckets(_ context.Context, account domain.ProviderAccount) ([]domain.ProviderBucket, error) {
	root, err := a.providerRoot(account)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return []domain.ProviderBucket{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list local buckets: %w", err)
	}
	result := make([]domain.ProviderBucket, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			result = append(result, domain.ProviderBucket{Name: entry.Name()})
		}
	}
	return result, nil
}

func (a *LocalAdapter) ListObjects(_ context.Context, account domain.ProviderAccount, bucket, prefix, continuationToken string, limit int) (domain.ProviderObjectPage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	root, err := a.objectPath(account, bucket, "inventory-probe")
	if err != nil {
		return domain.ProviderObjectPage{}, err
	}
	root = filepath.Dir(root)
	objects := make([]domain.ProviderObject, 0)
	// One more than the limit tells whether another page follows.
	err = walkKeys(root, "", prefix, continuationToken, func(key string, entry os.DirEntry) (bool, error) {
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		objects = append(objects, domain.ProviderObject{Key: key, Size: info.Size(), ContentType: mime.TypeByExtension(filepath.Ext(key)), LastModified: info.ModTime().UTC()})
		return len(objects) <= limit, nil
	})
	if errors.Is(err, errStopWalk) {
		err = nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return domain.ProviderObjectPage{Objects: []domain.ProviderObject{}}, nil
	}
	if err != nil {
		return domain.ProviderObjectPage{}, fmt.Errorf("inventory local objects: %w", err)
	}
	page := domain.ProviderObjectPage{Objects: objects}
	if len(page.Objects) > limit {
		page.Objects = page.Objects[:limit]
		page.NextContinuationToken = page.Objects[len(page.Objects)-1].Key
	}
	return page, nil
}

var errStopWalk = errors.New("stop walking")

// walkKeys visits, in ascending key order, the files below directory whose key
// has prefix and sorts after token. A plain directory walk would not do: it
// visits "a/b" before "a.txt", which sorts first.
func walkKeys(directory, base, prefix, token string, visit func(string, os.DirEntry) (bool, error)) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		if base != "" && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	// Every key below a directory starts with its name and a slash.
	sortName := func(entry os.DirEntry) string {
		if entry.IsDir() {
			return entry.Name() + "/"
		}
		return entry.Name()
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(sortName(a), sortName(b)) })
	for _, entry := range entries {
		key := base + sortName(entry)
		if entry.IsDir() {
			mayMatch := strings.HasPrefix(key, prefix) || strings.HasPrefix(prefix, key)
			mayFollow := key > token || strings.HasPrefix(token, key)
			if mayMatch && mayFollow {
				if err := walkKeys(filepath.Join(directory, entry.Name()), key, prefix, token, visit); err != nil {
					return err
				}
			}
			continue
		}
		if key <= token || !strings.HasPrefix(key, prefix) {
			continue
		}
		more, err := visit(key, entry)
		if err != nil {
			return err
		}
		if !more {
			return errStopWalk
		}
	}
	return nil
}

// UsedBytes measures every blob below the provider root: the namespace of
// generated keys and the logical bucket directories that older releases wrote
// to. Listing the configured bucket alone would report neither of the latter.
func (a *LocalAdapter) UsedBytes(ctx context.Context, account domain.ProviderAccount) (int64, error) {
	root, err := a.providerRoot(account)
	if err != nil {
		return 0, err
	}
	var used int64
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			if errors.Is(walkErr, os.ErrPermission) && reservedDirectory(root, path) {
				return filepath.SkipDir
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Files directly in the root belong to no bucket, and uploads in
		// progress are covered by reservations.
		name := entry.Name()
		if !entry.Type().IsRegular() || filepath.Dir(path) == root || strings.HasPrefix(name, ".bucketmux-upload-") && strings.HasSuffix(name, ".tmp") {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		used += info.Size()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("measure local usage: %w", err)
	}
	return used, nil
}

// reservedDirectory reports whether path is a directory directly below the
// provider root that belongs to the filesystem and never holds blobs: lost+found
// or a hidden one such as .snapshot. Any other unreadable directory may hold
// blobs, and skipping it would under-count them.
func reservedDirectory(root, path string) bool {
	name := filepath.Base(path)
	return filepath.Dir(path) == root && (name == "lost+found" || strings.HasPrefix(name, "."))
}

func (a *LocalAdapter) GetRange(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord, offset, length int64) (io.ReadCloser, domain.ObjectRecord, error) {
	body, record, err := a.Get(ctx, account, obj)
	if err != nil {
		return nil, record, err
	}
	seeker, ok := body.(io.Seeker)
	if !ok {
		_ = body.Close()
		return nil, record, errors.New("local object is not seekable")
	}
	if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
		_ = body.Close()
		return nil, record, fmt.Errorf("seek local object: %w", err)
	}
	return &limitedReadCloser{Reader: io.LimitReader(body, length), Closer: body}, record, nil
}

func (a *LocalAdapter) Get(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (io.ReadCloser, domain.ObjectRecord, error) {
	path, err := a.recordPath(account, obj)
	if err != nil {
		return nil, obj, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, obj, fmt.Errorf("open local object: %w", err)
	}
	return file, obj, nil
}

func (a *LocalAdapter) Head(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) (domain.ObjectRecord, error) {
	path, err := a.recordPath(account, obj)
	if err != nil {
		return obj, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return obj, fmt.Errorf("stat local object: %w", err)
	}
	obj.Size = info.Size()
	return obj, nil
}

func (a *LocalAdapter) Delete(ctx context.Context, account domain.ProviderAccount, obj domain.ObjectRecord) error {
	path, err := a.recordPath(account, obj)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("delete local object: %w", err)
	}
	return nil
}

func (a *LocalAdapter) BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	path, err := a.recordPath(account, obj)
	if err != nil {
		return "", err
	}
	return "file://" + path, nil
}

// RemoteBucketFor is the directory, below the provider root, that holds the
// blobs written under generated keys.
func (a *LocalAdapter) RemoteBucketFor(account domain.ProviderAccount) string {
	if bucket, err := safePathSegment(account.Bucket); err == nil {
		return bucket
	}
	return "bucketmux-data"
}

// writeBucket returns the directory to write to and the remote bucket to
// persist. Generated keys live under the persisted remote bucket. Other keys
// keep the layout of older releases, below the logical bucket.
func (a *LocalAdapter) writeBucket(account domain.ProviderAccount, input domain.PutObjectInput) (string, string) {
	if IsGeneratedBlobKey(input.StorageKey()) {
		bucket := a.RemoteBucketFor(account)
		return bucket, bucket
	}
	return input.Bucket, account.Bucket
}

// recordPath resolves the file of an indexed record. Generated keys live below
// the persisted remote bucket. Older releases stored uploads below the logical
// bucket, whatever remote bucket they recorded, so that location wins for their
// keys. Only inventory imports, which have no checksum, can point at a file that
// exists solely below the recorded remote bucket.
func (a *LocalAdapter) recordPath(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error) {
	if IsGeneratedBlobKey(obj.RemoteKey) {
		return a.objectPath(account, obj.RemoteBucket, obj.RemoteKey)
	}
	path, err := a.objectPath(account, obj.Bucket, obj.RemoteKey)
	if err != nil || obj.ChecksumSHA256 != "" || obj.RemoteBucket == "" || obj.RemoteBucket == obj.Bucket {
		return path, err
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		return path, nil
	}
	imported, importErr := a.objectPath(account, obj.RemoteBucket, obj.RemoteKey)
	if importErr != nil {
		return path, nil
	}
	if _, statErr := os.Stat(imported); statErr != nil {
		return path, nil
	}
	return imported, nil
}

func (a *LocalAdapter) Health(ctx context.Context, account domain.ProviderAccount) domain.ProviderHealth {
	started := time.Now().UTC()
	root, err := a.providerRoot(account)
	if err != nil {
		return unhealthy(account, started, "%s", err.Error())
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return unhealthy(account, started, "create local provider root: %v", err)
	}
	info, err := os.Stat(root)
	if err != nil {
		return unhealthy(account, started, "stat local provider root: %v", err)
	}
	if !info.IsDir() {
		return unhealthy(account, started, "local provider root is not a directory")
	}
	probe := filepath.Join(root, ".bucketmux-healthcheck")
	if err := os.WriteFile(probe, []byte("ok"), 0o600); err != nil {
		return unhealthy(account, started, "write local provider probe: %v", err)
	}
	_ = os.Remove(probe)
	return healthy(account, started, "local path is writable")
}

func (a *LocalAdapter) objectPath(account domain.ProviderAccount, bucket, key string) (string, error) {
	root, err := a.providerRoot(account)
	if err != nil {
		return "", err
	}
	safeBucket, err := safePathSegment(bucket)
	if err != nil {
		return "", fmt.Errorf("invalid local bucket path: %w", err)
	}
	safeKey, err := safeRelativePath(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, safeBucket, safeKey), nil
}

func (a *LocalAdapter) providerRoot(account domain.ProviderAccount) (string, error) {
	configured := ""
	if account.Settings != nil {
		configured = strings.TrimSpace(account.Settings["path"])
		if configured == "" {
			configured = strings.TrimSpace(account.Settings["root_path"])
		}
	}
	if configured == "" {
		accountID, err := safePathSegment(account.ID)
		if err != nil {
			return "", fmt.Errorf("invalid local provider id: %w", err)
		}
		return filepath.Join(a.baseDir, "objects", accountID), nil
	}
	if filepath.IsAbs(configured) {
		return filepath.Clean(configured), nil
	}
	return filepath.Join(a.baseDir, filepath.Clean(configured)), nil
}

func safePathSegment(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || value == "." || value == ".." || strings.ContainsAny(value, `/\\`) {
		return "", fmt.Errorf("%q is not a safe path segment", value)
	}
	return value, nil
}

func safeRelativePath(value string) (string, error) {
	value = strings.Trim(strings.TrimSpace(value), `/\`)
	if value == "" || value == "." {
		return "", fmt.Errorf("object key is required")
	}
	parts := strings.FieldsFunc(value, func(r rune) bool { return r == '/' || r == '\\' })
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("object key %q contains unsafe path segment", value)
		}
		clean = append(clean, part)
	}
	return filepath.Join(clean...), nil
}
