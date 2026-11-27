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
