package config

import "testing"

// Configurations that started older releases must keep starting: their rules are
// stored already.
func TestValidateKeepsAcceptingLegacyLifecycleRules(t *testing.T) {
	cfg := Config{Buckets: []BucketConfig{{Name: "b", LifecycleRules: []LifecycleRuleConfig{{ID: "idle"}, {ID: "twice", ExpireAfterDays: 1}, {ID: "twice", ExpireAfterDays: 2}}}}}
	cfg.Server.Addr, cfg.Server.DBPath, cfg.Server.MasterKey, cfg.S3.AccessKey, cfg.S3.SecretKey = ":0", "s.db", "m", "a", "s"
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	cfg.Buckets[0].LifecycleRules = []LifecycleRuleConfig{{ExpireAfterDays: 1}}
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate() accepted a rule without an id")
	}
}
