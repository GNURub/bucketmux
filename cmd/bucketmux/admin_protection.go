package main

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

// needsYes refuses a change that destroys, weakens or locks something until it
// is confirmed. It names every risk.
func needsYes(risks []string) error {
	if len(risks) == 0 {
		return nil
	}
	return fmt.Errorf("this change needs confirmation: %s. Pass --yes to confirm", strings.Join(risks, "; "))
}

// typedBucket decodes a raw bucket record as the server decodes it.
func typedBucket(record map[string]any) (domain.Bucket, error) {
	var bucket domain.Bucket
	raw, err := json.Marshal(record)
	if err == nil {
		err = json.Unmarshal(raw, &bucket)
	}
	if err != nil {
		return domain.Bucket{}, fmt.Errorf("decode bucket record: %w", err)
	}
	return bucket, nil
}
