package config

import (
	"strings"
	"testing"
)

// The example files are public, so their credentials protect nothing.
func TestPublishedPlaceholderCredentialsAreRefused(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{name: "private values"},
		{name: "example master key", env: map[string]string{"MASTER_KEY": "change-me-use-a-long-random-secret"}, wantErr: "server.master_key"},
		{name: "local master key", env: map[string]string{"MASTER_KEY": "replace-with-a-long-random-secret"}, wantErr: "server.master_key"},
		{name: "compose master key", env: map[string]string{"MASTER_KEY": "change-me-use-MASTER_KEY-env"}, wantErr: "server.master_key"},
		{name: "example S3 secret", env: map[string]string{"S3_SECRET_KEY": "local-secret-key"}, wantErr: "s3.secret_key"},
		{name: "example admin password", env: map[string]string{"ADMIN_ENABLED": "true", "ADMIN_PASSWORD": "change-me"}, wantErr: "admin.password"},
		{name: "password of a disabled admin", env: map[string]string{"ADMIN_ENABLED": "false", "ADMIN_PASSWORD": "change-me"}},
		{name: "loopback address", env: map[string]string{"S3_SECRET_KEY": "local-secret-key", "ADDR": "127.0.0.1:8089"}},
		{name: "loopback name", env: map[string]string{"S3_SECRET_KEY": "local-secret-key", "ADDR": "localhost:8089"}},
		{name: "IPv6 loopback", env: map[string]string{"S3_SECRET_KEY": "local-secret-key", "ADDR": "[::1]:8089"}},
		{name: "every address", env: map[string]string{"S3_SECRET_KEY": "local-secret-key", "ADDR": "0.0.0.0:8089"}, wantErr: "s3.secret_key"},
		{name: "explicit opt out", env: map[string]string{"S3_SECRET_KEY": "local-secret-key", "ALLOW_INSECURE_CREDENTIALS": "true"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setRequiredEnv(t)
			for _, name := range []string{"ADDR", "ADMIN_ENABLED", "ADMIN_USER", "ADMIN_PASSWORD", "ALLOW_INSECURE_CREDENTIALS", "ADMIN_OIDC_ENABLED"} {
				t.Setenv(name, "")
			}
			for name, value := range tt.env {
				t.Setenv(name, value)
			}
			_, err := Load("")
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Load() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !strings.Contains(err.Error(), "allow_insecure_credentials") {
				t.Fatalf("Load() error = %v, want one naming %s and the opt out", err, tt.wantErr)
			}
		})
	}
}

// The checked-in files must stay usable the way they are documented.
func TestCheckedInConfigurations(t *testing.T) {
	for _, name := range []string{"ADDR", "MASTER_KEY", "S3_ACCESS_KEY", "S3_SECRET_KEY", "ADMIN_ENABLED", "ADMIN_USER", "ADMIN_PASSWORD", "ALLOW_INSECURE_CREDENTIALS", "STORE_KIND", "DB_PATH"} {
		t.Setenv(name, "")
	}
	local, err := Load("../../config.local.yaml")
	if err != nil || !strings.HasPrefix(local.Server.Addr, "127.0.0.1:") {
		t.Fatalf("config.local.yaml: addr=%q err=%v, want it to work on loopback only", local.Server.Addr, err)
	}
	for _, path := range []string{"../../config.example.yaml", "../../examples/config.single.yaml", "../../examples/config.multiple.yaml"} {
		if _, err := Load(path); err == nil {
			t.Errorf("%s starts with its published credentials", path)
		}
	}
	// The compose files require private values, which replace those of the file.
	for name, value := range map[string]string{"MASTER_KEY": "private-master-key-value", "S3_ACCESS_KEY": "private-access", "S3_SECRET_KEY": "private-secret-value", "ADMIN_USER": "operator", "ADMIN_PASSWORD": "private-admin-password"} {
		t.Setenv(name, value)
	}
	for _, path := range []string{"../../config.example.yaml", "../../examples/config.single.yaml", "../../examples/config.multiple.yaml", "../../test/e2e/imgproxy/config.yaml", "../../test/e2e/multi_instance/config.yaml", "../../test/performance/config.yaml"} {
		if _, err := Load(path); err != nil {
			t.Errorf("%s with private credentials: %v", path, err)
		}
	}
}
