package domain

import (
	"fmt"
	"strings"
	"time"
)

// MaxRetentionDays is the S3 limit of 100 years, counted as 365 days each.
const MaxRetentionDays = 36500

// ValidateDefaultRetention checks the default retention settings of a bucket.
// Zero days means there is no default retention.
func ValidateDefaultRetention(mode string, days int) error {
	known := strings.EqualFold(mode, "GOVERNANCE") || strings.EqualFold(mode, "COMPLIANCE")
	switch {
	case mode != "" && !known:
		return fmt.Errorf("default retention mode must be GOVERNANCE or COMPLIANCE")
	case days < 0 || days > MaxRetentionDays:
		return fmt.Errorf("default retention days must be between 0 and %d", MaxRetentionDays)
	case days > 0 && !known:
		return fmt.Errorf("default retention days require a retention mode")
	}
	return nil
}

// StorableRetainUntil reports whether a retention deadline survives the round
// trip through the index, which stores RFC 3339 timestamps.
func StorableRetainUntil(value time.Time) bool {
	year := value.UTC().Year()
	return year >= 1 && year <= 9999
}
