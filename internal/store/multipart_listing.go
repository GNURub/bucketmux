package store

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// ListMultipartUploads returns the uploads in progress whose key starts with
// prefix and does not sort before fromKey, ordered by key and then by
// initiation time. Only the fields a listing shows are set.
func (s *Store) ListMultipartUploads(ctx context.Context, bucket, prefix, fromKey string) ([]domain.MultipartUpload, error) {
	rows, err := s.query(ctx, `SELECT upload_id, key, created_at FROM multipart_uploads WHERE bucket = ? AND substr(key, 1, length(?)) = ? AND `+s.keyColumn()+` >= ?`, bucket, prefix, prefix, fromKey)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var uploads []domain.MultipartUpload
	for rows.Next() {
		upload := domain.MultipartUpload{Bucket: bucket}
		var created string
		if err := rows.Scan(&upload.UploadID, &upload.Key, &created); err != nil {
			return nil, err
		}
		upload.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
		uploads = append(uploads, upload)
	}
	// Stored timestamps do not sort as text, so they are compared as times.
	slices.SortFunc(uploads, func(a, b domain.MultipartUpload) int {
		return cmp.Or(strings.Compare(a.Key, b.Key), a.CreatedAt.Compare(b.CreatedAt), strings.Compare(a.UploadID, b.UploadID))
	})
	return uploads, rows.Err()
}
