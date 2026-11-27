package domain

import (
	"errors"
	"fmt"
	"slices"
)

// CheckLifecycleRuleBounds refuses rules that must never be accepted: without an
// ID, with a negative period, or with one that overflows a time.Duration, whose
// expiry cutoff would then lie in the future.
func CheckLifecycleRuleBounds(rules []LifecycleRule) error {
	for _, rule := range rules {
		switch {
		case rule.ID == "":
			return errors.New("every lifecycle rule needs an id")
		case rule.ExpireAfterDays < 0 || rule.PurgeTrashAfterDays < 0:
			return fmt.Errorf("lifecycle rule %q has a negative period", rule.ID)
		case max(rule.ExpireAfterDays, rule.PurgeTrashAfterDays) > MaxRetentionDays:
			return fmt.Errorf("lifecycle rule %q has a period over %d days", rule.ID, MaxRetentionDays)
		}
	}
	return nil
}

// ValidateLifecycleRules checks rules about to replace stored. Beyond the bounds,
// new rules need a unique ID and a period. Older releases did not require
// either, so rules that are already stored keep being accepted.
func ValidateLifecycleRules(rules, stored []LifecycleRule) error {
	if err := CheckLifecycleRuleBounds(rules); err != nil {
		return err
	}
	count := func(list []LifecycleRule, id string) (n int) {
		for _, rule := range list {
			if rule.ID == id {
				n++
			}
		}
		return n
	}
	for _, rule := range rules {
		if n := count(rules, rule.ID); n > 1 && n > count(stored, rule.ID) {
			return fmt.Errorf("lifecycle rule %q is declared twice", rule.ID)
		}
		if rule.ExpireAfterDays == 0 && rule.PurgeTrashAfterDays == 0 && !slices.Contains(stored, rule) {
			return fmt.Errorf("lifecycle rule %q needs expire_after_days or purge_trash_after_days", rule.ID)
		}
	}
	return nil
}
