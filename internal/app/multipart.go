package app

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/store"
)

// ErrNoSuchUpload reports that no multipart upload with the given ID exists for
// the requested bucket and key.
var ErrNoSuchUpload = errors.New("multipart upload does not exist")

// ErrInvalidPartNumber reports a part number outside the S3 range.
var ErrInvalidPartNumber = errors.New("partNumber must be between 1 and 10000")

// uploadIDBytes is the amount of randomness in an upload ID, which is encoded
// as lowercase hexadecimal.
const uploadIDBytes = 16

func (s *Service) CreateMultipartUpload(ctx context.Context, bucket, key, contentType string) (domain.MultipartUpload, error) {
	return s.CreateMultipartUploadWith(ctx, domain.MultipartUpload{Bucket: bucket, Key: key, ContentType: contentType})
}

// CreateMultipartUploadWith starts an upload that carries the headers, metadata
// and tags of the object it will create. The upload ID of upload is ignored.
func (s *Service) CreateMultipartUploadWith(ctx context.Context, upload domain.MultipartUpload) (domain.MultipartUpload, error) {
	if _, err := s.ensureBucket(ctx, upload.Bucket); err != nil {
		return domain.MultipartUpload{}, err
	}
	uploadID, err := randomUploadID()
	if err != nil {
		return domain.MultipartUpload{}, err
	}
	upload.UploadID = uploadID
	if err := s.Store.CreateMultipartUpload(ctx, upload); err != nil {
		return domain.MultipartUpload{}, err
	}
	return upload, nil
}

func (s *Service) UploadPart(ctx context.Context, bucket, key, uploadID string, partNumber int, body io.Reader) (domain.MultipartPart, error) {
	if partNumber < 1 || partNumber > 10000 {
		return domain.MultipartPart{}, ErrInvalidPartNumber
	}
	if _, err := s.multipartUpload(ctx, bucket, key, uploadID); err != nil {
		return domain.MultipartPart{}, err
	}
	uploadDir, err := s.multipartUploadDir(uploadID)
	if err != nil {
		return domain.MultipartPart{}, err
	}
	stopRenewing, err := s.keepMultipartAlive(ctx, uploadID)
	if err != nil {
		return domain.MultipartPart{}, err
	}
	defer stopRenewing()
	// The parts of one upload never need more room than the largest object.
	staged, err := s.Store.StagedMultipartBytes(ctx, uploadID, partNumber)
	if err != nil {
		return domain.MultipartPart{}, err
	}
	room := max(0, s.Config.Server.MaxUploadBytes-staged)
	limit := min(room, s.Config.Server.MaxMultipartPartBytes)
	path := filepath.Join(uploadDir, fmt.Sprintf("%05d.part", partNumber))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return domain.MultipartPart{}, fmt.Errorf("create multipart dir: %w", err)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".bucketmux-part-*.tmp")
	if err != nil {
		return domain.MultipartPart{}, fmt.Errorf("create multipart part: %w", err)
	}
	tempPath := file.Name()
	committed := false
	defer func() {
		_ = file.Close()
		if !committed {
			_ = os.Remove(tempPath)
		}
	}()
	hash, md5Hash := sha256.New(), md5.New()
	written, copyErr := io.Copy(file, io.TeeReader(io.LimitReader(body, limit+1), io.MultiWriter(hash, md5Hash)))
	if copyErr != nil {
		return domain.MultipartPart{}, fmt.Errorf("write multipart part: %w", copyErr)
	}
	if written > limit {
		if limit < s.Config.Server.MaxMultipartPartBytes {
			return domain.MultipartPart{}, s.stagingLimitError()
		}
		return domain.MultipartPart{}, fmt.Errorf("%w: multipart part maximum is %d bytes", ErrUploadTooLarge, s.Config.Server.MaxMultipartPartBytes)
	}
	if err := file.Sync(); err != nil {
		return domain.MultipartPart{}, fmt.Errorf("sync multipart part: %w", err)
	}
	if err := file.Close(); err != nil {
		return domain.MultipartPart{}, fmt.Errorf("close multipart part: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return domain.MultipartPart{}, fmt.Errorf("commit multipart part: %w", err)
	}
	committed = true
	checksum := hex.EncodeToString(hash.Sum(nil))
	part := domain.MultipartPart{UpdatedAt: time.Now().UTC(), UploadID: uploadID, PartNumber: partNumber, Path: path, Size: written, ETag: quotedHex(md5Hash.Sum(nil)), ChecksumSHA256: checksum}
	switch err := s.Store.UpsertMultipartPart(ctx, part, s.Config.Server.MaxUploadBytes); {
	case errors.Is(err, store.ErrNotFound):
		// Completed, aborted or expired while the part arrived.
		_ = os.Remove(path)
		_ = os.Remove(uploadDir)
		return domain.MultipartPart{}, ErrNoSuchUpload
	case errors.Is(err, store.ErrMultipartTooLarge):
		// Parts that arrived at the same time took the room.
		return domain.MultipartPart{}, s.stagingLimitError()
	case err != nil:
		return domain.MultipartPart{}, err
	}
	return part, nil
}

func (s *Service) stagingLimitError() error {
	return fmt.Errorf("%w: the parts of one upload may hold at most %d bytes", ErrUploadTooLarge, s.Config.Server.MaxUploadBytes)
}

// S3MinMultipartPartBytes is the smallest size S3 accepts for every part of a
// multipart upload except the last one.
const S3MinMultipartPartBytes int64 = 5 << 20

var (
	ErrNoParts          = errors.New("at least one part is required")
	ErrInvalidPart      = errors.New("a requested part was not uploaded or its ETag does not match")
	ErrInvalidPartOrder = errors.New("multipart parts must be in strictly ascending order")
	ErrEntityTooSmall   = errors.New("every part except the last must reach the minimum part size")
)

// CompletedPart is a part listed by a CompleteMultipartUpload request.
type CompletedPart struct {
	PartNumber int
	ETag       string
	Digests    []PartDigest
}

func (s *Service) minMultipartPartBytes() int64 {
	if s.MinMultipartPartBytes > 0 {
		return s.MinMultipartPartBytes
	}
	return S3MinMultipartPartBytes
}

func (s *Service) CompleteMultipartUpload(ctx context.Context, bucket, key, uploadID string, requestedParts []CompletedPart, condition domain.WriteCondition, checks CompletionChecks) (domain.ObjectRecord, error) {
	upload, err := s.multipartUpload(ctx, bucket, key, uploadID)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	// Assembling and storing a large object may outlast the expiry.
	stopRenewing, err := s.keepMultipartAlive(ctx, uploadID)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	defer stopRenewing()
	parts, err := s.Store.ListMultipartParts(ctx, uploadID)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	ordered, totalSize, err := orderMultipartParts(parts, requestedParts, s.minMultipartPartBytes())
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if totalSize > s.Config.Server.MaxUploadBytes {
		return domain.ObjectRecord{}, fmt.Errorf("%w: maximum is %d bytes", ErrUploadTooLarge, s.Config.Server.MaxUploadBytes)
	}
	if checks.Size != nil && *checks.Size != totalSize {
		return domain.ObjectRecord{}, fmt.Errorf("%w: the parts have %d bytes", ErrObjectSizeMismatch, totalSize)
	}
	// The ETag of a multipart object digests the MD5s of its parts. They are
	// computed while assembling, so that parts staged by an earlier release,
	// whose ETags are not MD5s, still yield an S3 ETag.
	partMD5s := &multipartETag{}
	reader, closeFn, err := openMultipartReader(ordered, requestedParts, newObjectDigestState(checks.Digest), partMD5s)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	defer closeFn()
	obj, err := s.PutObject(ctx, domain.PutObjectInput{Bucket: upload.Bucket, Key: upload.Key, Size: totalSize, ContentType: upload.ContentType, Headers: upload.Headers, Metadata: upload.Metadata, Tags: upload.Tags, Condition: condition, ETagOverride: partMD5s.value}, reader)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	stopRenewing()
	_ = s.cleanupMultipart(ctx, uploadID, ordered)
	return obj, nil
}

func (s *Service) AbortMultipartUpload(ctx context.Context, bucket, key, uploadID string) error {
	if _, err := s.multipartUpload(ctx, bucket, key, uploadID); err != nil {
		return err
	}
	parts, err := s.Store.ListMultipartParts(ctx, uploadID)
	if err != nil {
		return err
	}
	return s.cleanupMultipart(ctx, uploadID, parts)
}

func (s *Service) ListMultipartParts(ctx context.Context, bucket, key, uploadID string) ([]domain.MultipartPart, error) {
	if _, err := s.multipartUpload(ctx, bucket, key, uploadID); err != nil {
		return nil, err
	}
	return s.Store.ListMultipartParts(ctx, uploadID)
}

// multipartUpload loads an upload and verifies that it belongs to bucket and
// key, which are the values the caller was authorized for. A mismatch is
// reported like an unknown ID so that upload IDs cannot be probed.
func (s *Service) multipartUpload(ctx context.Context, bucket, key, uploadID string) (domain.MultipartUpload, error) {
	if !validUploadID(uploadID) {
		return domain.MultipartUpload{}, ErrNoSuchUpload
	}
	upload, err := s.Store.GetMultipartUpload(ctx, uploadID)
	if errors.Is(err, store.ErrNotFound) {
		return domain.MultipartUpload{}, ErrNoSuchUpload
	}
	if err != nil {
		return domain.MultipartUpload{}, err
	}
	if upload.Bucket != bucket || upload.Key != key {
		return domain.MultipartUpload{}, ErrNoSuchUpload
	}
	return upload, nil
}

// multipartUploadDir returns the staging directory of an upload. It only ever
// returns a direct child of the staging directory.
func (s *Service) multipartUploadDir(uploadID string) (string, error) {
	if !validUploadID(uploadID) {
		return "", ErrNoSuchUpload
	}
	stagingDir := filepath.Clean(s.Config.Server.MultipartStagingDir)
	uploadDir := filepath.Join(stagingDir, uploadID)
	if filepath.Dir(uploadDir) != stagingDir {
		return "", ErrNoSuchUpload
	}
	return uploadDir, nil
}

func validUploadID(uploadID string) bool {
	if len(uploadID) != hex.EncodedLen(uploadIDBytes) {
		return false
	}
	for _, char := range uploadID {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

func (s *Service) cleanupMultipart(ctx context.Context, uploadID string, parts []domain.MultipartPart) error {
	uploadDir, err := s.multipartUploadDir(uploadID)
	if err != nil {
		return err
	}
	for _, part := range parts {
		_ = os.Remove(part.Path)
	}
	_ = os.RemoveAll(uploadDir)
	return s.Store.DeleteMultipartUpload(ctx, uploadID)
}

func orderMultipartParts(parts []domain.MultipartPart, requested []CompletedPart, minPartBytes int64) ([]domain.MultipartPart, int64, error) {
	if len(requested) == 0 {
		return nil, 0, ErrNoParts
	}
	previous := 0
	for _, part := range requested {
		if part.PartNumber < 1 || part.PartNumber > 10000 {
			return nil, 0, fmt.Errorf("%w: part number %d is out of range", ErrInvalidPart, part.PartNumber)
		}
		if part.PartNumber <= previous {
			return nil, 0, ErrInvalidPartOrder
		}
		previous = part.PartNumber
	}
	byNumber := map[int]domain.MultipartPart{}
	for _, part := range parts {
		byNumber[part.PartNumber] = part
	}
	ordered := make([]domain.MultipartPart, 0, len(requested))
	var total int64
	for _, wanted := range requested {
		part, ok := byNumber[wanted.PartNumber]
		if !ok || normalizeETag(wanted.ETag) != normalizeETag(part.ETag) {
			return nil, 0, fmt.Errorf("%w: part %d", ErrInvalidPart, wanted.PartNumber)
		}
		ordered = append(ordered, part)
		total += part.Size
	}
	for _, part := range ordered[:len(ordered)-1] {
		if part.Size < minPartBytes {
			return nil, 0, fmt.Errorf("%w: part %d has %d bytes, minimum is %d", ErrEntityTooSmall, part.PartNumber, part.Size, minPartBytes)
		}
	}
	return ordered, total, nil
}

func normalizeETag(etag string) string {
	return strings.Trim(strings.TrimSpace(etag), `"`)
}

// multipartETag accumulates the MD5 of each assembled part.
type multipartETag struct {
	digests []byte
	parts   int
}

func (e *multipartETag) add(digest []byte) {
	e.digests = append(e.digests, digest...)
	e.parts++
}

func (e *multipartETag) value() string {
	sum := md5.Sum(e.digests)
	return `"` + hex.EncodeToString(sum[:]) + "-" + strconv.Itoa(e.parts) + `"`
}

// verifiedPartReader fails the assembly when a staged file no longer holds the
// content whose ETag the client listed, for example after a concurrent
// re-upload of the part, or does not match a digest declared for the part.
type verifiedPartReader struct {
	source   io.Reader
	hash     hash.Hash
	part     domain.MultipartPart
	declared []PartDigest
	digests  []hash.Hash
	object   *objectDigestState
	md5      hash.Hash
	etag     *multipartETag
	done     bool
}

func (r *verifiedPartReader) Read(buffer []byte) (int, error) {
	n, err := r.source.Read(buffer)
	r.hash.Write(buffer[:n])
	r.md5.Write(buffer[:n])
	for _, digest := range r.digests {
		digest.Write(buffer[:n])
	}
	if r.object != nil {
		r.object.part.Write(buffer[:n])
	}
	if errors.Is(err, io.EOF) && !r.done {
		r.done = true
		if failure := r.finish(); failure != nil {
			return n, failure
		}
	}
	return n, err
}

func (r *verifiedPartReader) finish() error {
	if r.part.ChecksumSHA256 != "" && hex.EncodeToString(r.hash.Sum(nil)) != r.part.ChecksumSHA256 {
		return fmt.Errorf("%w: part %d changed during completion", ErrInvalidPart, r.part.PartNumber)
	}
	for i, digest := range r.digests {
		if !bytes.Equal(digest.Sum(nil), r.declared[i].Sum) {
			return fmt.Errorf("%w: part %d", ErrBadDigest, r.part.PartNumber)
		}
	}
	r.etag.add(r.md5.Sum(nil))
	if r.object != nil {
		r.object.partDigests = r.object.part.Sum(r.object.partDigests)
		r.object.part.Reset()
	}
	return nil
}

// openMultipartReader assembles parts, which are in the order of requested.
func openMultipartReader(parts []domain.MultipartPart, requested []CompletedPart, object *objectDigestState, etag *multipartETag) (io.Reader, func(), error) {
	readers := make([]io.Reader, 0, len(parts))
	files := make([]*os.File, 0, len(parts))
	closeFn := func() {
		for _, file := range files {
			_ = file.Close()
		}
	}
	for i, part := range parts {
		file, err := os.Open(part.Path)
		if err != nil {
			closeFn()
			return nil, closeFn, fmt.Errorf("open multipart part %d: %w", part.PartNumber, err)
		}
		files = append(files, file)
		reader := &verifiedPartReader{source: file, hash: sha256.New(), part: part, declared: requested[i].Digests, object: object, md5: md5.New(), etag: etag}
		for _, declared := range reader.declared {
			reader.digests = append(reader.digests, declared.New())
		}
		readers = append(readers, reader)
	}
	if object != nil {
		return &verifiedObjectReader{source: io.MultiReader(readers...), state: object}, closeFn, nil
	}
	return io.MultiReader(readers...), closeFn, nil
}

func randomUploadID() (string, error) {
	buf := make([]byte, uploadIDBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate upload id: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
