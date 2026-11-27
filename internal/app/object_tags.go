package app

import (
	"errors"
	"fmt"
)

// S3 limits of an object tag set.
const (
	maxObjectTags   = 10
	maxTagKeyBytes  = 128
	maxTagValueSize = 256
)

var (
	// ErrTooManyTags reports a tag set above the S3 limit.
	ErrTooManyTags = errors.New("an object can have at most 10 tags")
	// ErrInvalidTag reports a tag key or value outside the S3 limits.
	ErrInvalidTag = errors.New("tag keys must be 1-128 characters and values at most 256 characters")
)

// ValidateObjectTags applies the limits of the S3 tagging API.
func ValidateObjectTags(tags map[string]string) error {
	if len(tags) > maxObjectTags {
		return ErrTooManyTags
	}
	for key, value := range tags {
		if key == "" || len(key) > maxTagKeyBytes || len(value) > maxTagValueSize {
			return fmt.Errorf("%w", ErrInvalidTag)
		}
	}
	return nil
}
