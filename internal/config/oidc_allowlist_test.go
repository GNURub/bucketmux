package config

import (
	"strings"
	"testing"
)

// Without an allowlist every account of the identity provider would be an
// administrator.
func TestOIDCNeedsAnAllowlistOrAnExplicitOptOut(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		admin   bool
		wantErr bool
	}{
		{name: "no allowlist", admin: true, wantErr: true},
		{name: "blank groups", admin: true, env: map[string]string{"ADMIN_OIDC_ALLOWED_GROUPS": " , "}, wantErr: true},
		{name: "groups", admin: true, env: map[string]string{"ADMIN_OIDC_ALLOWED_GROUPS": "storage-admins"}},
		{name: "any user, explicitly", admin: true, env: map[string]string{"ADMIN_OIDC_ALLOW_ANY_USER": "true"}},
		{name: "admin disabled", admin: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setRequiredEnv(t)
			for name, value := range map[string]string{"ADMIN_OIDC_ENABLED": "true", "ADMIN_OIDC_ISSUER_URL": "https://id.example", "ADMIN_OIDC_CLIENT_ID": "id", "ADMIN_OIDC_CLIENT_SECRET": "secret", "ADMIN_OIDC_REDIRECT_URL": "https://s3.example/admin/oidc/callback", "ADMIN_OIDC_ALLOWED_GROUPS": "", "ADMIN_OIDC_ALLOW_ANY_USER": ""} {
				t.Setenv(name, value)
			}
			t.Setenv("ADMIN_ENABLED", map[bool]string{true: "true", false: "false"}[tt.admin])
			t.Setenv("ADMIN_USER", "operator")
			t.Setenv("ADMIN_PASSWORD", "a-long-private-password")
			for name, value := range tt.env {
				t.Setenv(name, value)
			}
			_, err := Load("")
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("Load() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "allowed_groups") || !strings.Contains(err.Error(), "allow_any_user") {
				t.Fatalf("Load() error = %v, want one that names both settings", err)
			}
		})
	}
}
