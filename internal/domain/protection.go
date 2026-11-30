package domain

import (
	"fmt"
	"slices"
	"strings"
)

// DefaultTrashRetentionDays applies to a bucket saved without a trash retention.
const DefaultTrashRetentionDays = 30

// BucketReplacementRisks describes what replacing current with next would
// destroy, weaken or make irreversible. current is the zero Bucket for a new one.
func BucketReplacementRisks(current, next Bucket) []string {
	risks := ProtectionLosses(current, next)
	risks = append(risks, LifecycleExpiryRisks(current.LifecycleRules, next.LifecycleRules)...)
	return append(risks, ComplianceRisks(current, next)...)
}

// ProtectionLosses describes the protection that replacing current with next
// removes or weakens. A whole bucket record is replaced, so a setting that next
// omits is cleared.
func ProtectionLosses(current, next Bucket) []string {
	var losses []string
	if current.VersioningEnabled && !next.VersioningEnabled {
		losses = append(losses, "versioning is disabled: overwritten and deleted objects are no longer kept")
	}
	switch {
	case current.TrashEnabled && !next.TrashEnabled:
		losses = append(losses, "trash is disabled: deleted objects are no longer recoverable")
	case current.TrashEnabled && next.TrashRetentionDays < current.TrashRetentionDays:
		losses = append(losses, fmt.Sprintf("trash retention drops from %d to %d days", current.TrashRetentionDays, next.TrashRetentionDays))
	}
	if days := current.DefaultRetentionDays; days > 0 {
		weakerMode := !strings.EqualFold(current.DefaultRetentionMode, next.DefaultRetentionMode) && !strings.EqualFold(next.DefaultRetentionMode, "COMPLIANCE")
		if weakerMode || next.DefaultRetentionDays < days {
			losses = append(losses, fmt.Sprintf("default retention weakens from %s to %s for new objects", describeRetention(current), describeRetention(next)))
		}
	}
	kept := map[string]bool{}
	for _, id := range next.ReplicationProviderIDs {
		kept[strings.TrimSpace(id)] = true
	}
	var dropped []string
	for _, id := range current.ReplicationProviderIDs {
		if !kept[id] {
			dropped = append(dropped, id)
		}
	}
	if len(dropped) > 0 {
		losses = append(losses, "replication to "+strings.Join(dropped, ", ")+" stops")
	}
	losses = append(losses, PlacementLosses(current, next)...)
	for _, rule := range current.LifecycleRules {
		if !slices.Contains(next.LifecycleRules, rule) {
			losses = append(losses, fmt.Sprintf("lifecycle rule %q is removed or changed", rule.ID))
		}
	}
	return losses
}

// LifecycleExpiryRisks describes what the new or changed enabled rules of next
// would delete.
func LifecycleExpiryRisks(current, next []LifecycleRule) []string {
	var risks []string
	for _, rule := range next {
		if !rule.Enabled || slices.Contains(current, rule) {
			continue
		}
		scope := fmt.Sprintf("under prefix %q", rule.Prefix)
		if rule.Prefix == "" {
			scope = "in the whole bucket (empty prefix)"
		}
		if rule.ExpireAfterDays > 0 {
			risks = append(risks, fmt.Sprintf("lifecycle rule %q will expire every object %s %d days after its last write", rule.ID, scope, rule.ExpireAfterDays))
		}
		if rule.PurgeTrashAfterDays > 0 {
			risks = append(risks, fmt.Sprintf("lifecycle rule %q will permanently purge trash entries %s %d days after their deletion", rule.ID, scope, rule.PurgeTrashAfterDays))
		}
	}
	return risks
}

// ComplianceRisks reports a COMPLIANCE default retention that next adds or
// lengthens. What it locks cannot be unlocked.
func ComplianceRisks(current, next Bucket) []string {
	if !strings.EqualFold(next.DefaultRetentionMode, "COMPLIANCE") || next.DefaultRetentionDays <= 0 {
		return nil
	}
	if strings.EqualFold(current.DefaultRetentionMode, "COMPLIANCE") && next.DefaultRetentionDays <= current.DefaultRetentionDays {
		return nil
	}
	return []string{fmt.Sprintf("COMPLIANCE default retention of %d days is irreversible: nobody can delete new objects, or shorten their retention, until it ends", next.DefaultRetentionDays)}
}

func describeRetention(bucket Bucket) string {
	if bucket.DefaultRetentionMode == "" || bucket.DefaultRetentionDays <= 0 {
		return "none"
	}
	return fmt.Sprintf("%s %d days", bucket.DefaultRetentionMode, bucket.DefaultRetentionDays)
}
