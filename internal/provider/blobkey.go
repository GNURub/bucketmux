package provider

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"regexp"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

// BlobKeyPrefix is the namespace, inside every remote bucket, reserved for the
// blobs BucketMux writes. The characters of a generated key are valid on every
// supported provider.
const BlobKeyPrefix = "bucketmux-blobs/"

// reservedPrefixes also covers the namespace in which older releases stored
// versioned blobs.
var reservedPrefixes = []string{BlobKeyPrefix, ".bucketmux/"}

var generatedBlobKey = regexp.MustCompile(`^bucketmux-blobs/v1/[a-z0-9-]{1,53}/[0-9a-f]{32}$`)

// NewBlobKey returns a unique physical key for one written generation. It never
// contains the object key. The namespace only groups the blobs of a logical
// bucket for operators; uniqueness comes from the random part.
func NewBlobKey(logicalBucket string) (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate blob key: %w", err)
	}
	return BlobKeyNamespace(logicalBucket) + hex.EncodeToString(random), nil
}

// BlobKeyNamespace is the prefix of every blob written for logicalBucket.
func BlobKeyNamespace(logicalBucket string) string {
	readable := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		return '-'
	}, strings.ToLower(logicalBucket))
	if len(readable) > 40 {
		readable = readable[:40]
	}
	digest := sha256.Sum256([]byte(logicalBucket))
	return BlobKeyPrefix + "v1/" + readable + "-" + hex.EncodeToString(digest[:6]) + "/"
}

// IsGeneratedBlobKey reports whether key has the layout produced by NewBlobKey.
// Rows written by older releases hold keys derived from the object key.
func IsGeneratedBlobKey(key string) bool { return generatedBlobKey.MatchString(key) }

// IsInternalBlobKey reports whether a listed remote key belongs to BucketMux
// itself and must never be imported as an object.
func IsInternalBlobKey(key string) bool {
	cleaned := strings.TrimLeft(path.Clean("/"+key), "/")
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(cleaned, prefix) {
			return true
		}
	}
	base := path.Base(cleaned)
	return base == ".bucketmux-healthcheck" || strings.HasPrefix(base, ".bucketmux-upload-") && strings.HasSuffix(base, ".tmp")
}

// BlobLocator is implemented by adapters that can name the physical blob behind
// a record, so that differently spelled records of one blob compare equal.
type BlobLocator interface {
	BlobLocation(account domain.ProviderAccount, obj domain.ObjectRecord) (string, error)
}

// RemoteBucketResolver is implemented by adapters whose stored remote bucket is
// not the configured account bucket.
type RemoteBucketResolver interface {
	RemoteBucketFor(account domain.ProviderAccount) string
}

// confinedBlobPath rejects remote buckets and keys that would resolve outside
// the remote bucket once the URL path is cleaned.
func confinedBlobPath(bucket, key string) error {
	for _, value := range []string{bucket, strings.TrimLeft(key, "/")} {
		cleaned := path.Clean(value)
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
			return fmt.Errorf("remote path %q escapes the configured remote bucket", value)
		}
	}
	if cleaned := path.Clean(strings.TrimLeft(key, "/")); cleaned == "." {
		return fmt.Errorf("remote key %q does not name an object", key)
	}
	return nil
}
