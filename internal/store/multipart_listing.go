package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
)

// MultipartUploadCursor is where a page of the upload listing starts. The zero
// value starts at the beginning.
type MultipartUploadCursor struct {
	// Key and UploadID name the last upload already listed: the page continues
	// after it. Without UploadID it continues after every upload of Key. When
	// that upload is gone, completed or aborted, Key is listed again: entries
	// may repeat but none is skipped.
	Key, UploadID string
	// PastPrefix, when set, replaces the other fields: the page continues after
	// every key that starts with it.
	PastPrefix string
}

// ListMultipartUploads returns at most limit uploads in progress whose key
// starts with prefix, ordered by key and then by initiation time. Only the
// fields a listing shows are set.
func (s *Store) ListMultipartUploads(ctx context.Context, bucket, prefix string, after MultipartUploadCursor, limit int) ([]domain.MultipartUpload, error) {
	if limit <= 0 || limit > 1001 {
		limit = 1000
	}
	key := s.keyColumn()
	// The stored times are UTC in RFC3339Nano, which drops trailing zeros.
	// Without the final "Z" they sort chronologically as bytes.
	started, id := `substr(created_at, 1, length(created_at) - 1)`, `upload_id`
	if s.dialect == dialectPostgres {
		started, id = started+` COLLATE "C"`, id+` COLLATE "C"`
	}
	condition, args := `bucket = ? AND substr(key, 1, length(?)) = ? AND `+key+` >= ?`, []any{bucket, prefix, prefix, prefix}
	switch {
	case after.PastPrefix != "":
		end, bounded := prefixEnd(after.PastPrefix)
		if !bounded {
			return nil, nil
		}
		condition, args = condition+` AND `+key+` >= ?`, append(args, end)
	case after.UploadID != "":
		var created string
		err := s.queryRow(ctx, `SELECT created_at FROM multipart_uploads WHERE upload_id = ? AND bucket = ? AND key = ?`, after.UploadID, bucket, after.Key).Scan(&created)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			condition, args = condition+` AND `+key+` >= ?`, append(args, after.Key)
		case err != nil:
			return nil, err
		default:
			if len(created) > 0 {
				created = created[:len(created)-1]
			}
			condition += ` AND (` + key + ` > ? OR (` + key + ` = ? AND (` + started + ` > ? OR (` + started + ` = ? AND ` + id + ` > ?))))`
			args = append(args, after.Key, after.Key, created, created, after.UploadID)
		}
	case after.Key != "":
		condition, args = condition+` AND `+key+` > ?`, append(args, after.Key)
	}
	if end, bounded := prefixEnd(prefix); bounded {
		condition, args = condition+` AND `+key+` < ?`, append(args, end)
	}
	rows, err := s.query(ctx, `SELECT upload_id, key, created_at FROM multipart_uploads WHERE `+condition+` ORDER BY `+key+` ASC, `+started+` ASC, `+id+` ASC LIMIT ?`, append(args, limit)...)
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
	return uploads, rows.Err()
}
