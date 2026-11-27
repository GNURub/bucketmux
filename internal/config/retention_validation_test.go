package config

import "testing"

func TestValidateBoundsDefaultRetentionDays(t *testing.T) {
	for days, valid := range map[int]bool{0: true, 1: true, 36500: true, 36501: false, 200000: false, -1: false} {
		cfg := Config{Buckets: []BucketConfig{{Name: "vault", DefaultRetentionMode: new("compliance"), DefaultRetentionDays: &days}}}
		cfg.Server.Addr, cfg.Server.DBPath, cfg.Server.MasterKey, cfg.S3.AccessKey, cfg.S3.SecretKey = ":0", "s.db", "m", "a", "s"
		cfg.Normalize()
		err := cfg.Validate()
		if (err == nil) != valid {
			t.Errorf("days=%d error=%v, want valid=%v", days, err, valid)
		}
	}
}

// A longer period overflows time.Duration, so that an expiry cutoff would lie in
// the future and everything would expire.
func TestValidateBoundsLifecycleAndTrashPeriods(t *testing.T) {
	for name, bucket := range map[string]func(days int) BucketConfig{
		"expiry": func(days int) BucketConfig {
			return BucketConfig{Name: "b", LifecycleRules: []LifecycleRuleConfig{{ID: "r", ExpireAfterDays: days}}}
		},
		"trash purge": func(days int) BucketConfig {
			return BucketConfig{Name: "b", LifecycleRules: []LifecycleRuleConfig{{ID: "r", PurgeTrashAfterDays: days}}}
		},
		"trash retention": func(days int) BucketConfig { return BucketConfig{Name: "b", TrashRetentionDays: &days} },
	} {
		for days, valid := range map[int]bool{36500: true, 36501: false, 200000: false} {
			cfg := Config{Buckets: []BucketConfig{bucket(days)}}
			cfg.Server.Addr, cfg.Server.DBPath, cfg.Server.MasterKey, cfg.S3.AccessKey, cfg.S3.SecretKey = ":0", "s.db", "m", "a", "s"
			cfg.Normalize()
			if err := cfg.Validate(); (err == nil) != valid {
				t.Errorf("%s days=%d error=%v, want valid=%v", name, days, err, valid)
			}
		}
	}
}
