package config

import "testing"

func TestMultipartUploadExpiryConfiguration(t *testing.T) {
	for _, tt := range []struct {
		env  string
		want int
	}{{"", 168}, {"24", 24}, {"-1", -1}} {
		setRequiredEnv(t)
		t.Setenv("MULTIPART_UPLOAD_TTL_HOURS", tt.env)
		cfg, err := Load("")
		if err != nil || cfg.Server.MultipartUploadTTLHours != tt.want {
			t.Fatalf("env %q: ttl=%d err=%v, want %d", tt.env, cfg.Server.MultipartUploadTTLHours, err, tt.want)
		}
	}
}
