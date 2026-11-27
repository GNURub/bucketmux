package store

import (
	"path/filepath"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

func TestExistingVercelAccountsKeepPublicAccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	open := func() *Store {
		t.Helper()
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	add := func(s *Store, id string, kind domain.ProviderKind, settings map[string]string) {
		t.Helper()
		if err := s.UpsertProvider(t.Context(), domain.ProviderAccount{ID: id, Name: id, Kind: kind, Bucket: "b", SecretEncrypted: "sealed", Settings: settings}); err != nil {
			t.Fatal(err)
		}
	}
	access := func(s *Store, id string) (string, bool) {
		t.Helper()
		account, err := s.GetProvider(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		value, ok := account.Settings["access"]
		return value, ok
	}

	s := open()
	// A database of a release without this upgrade has no record of it.
	_, _ = s.exec(t.Context(), `DELETE FROM schema_upgrades`)
	add(s, "legacy", domain.ProviderKindVercelBlob, map[string]string{"store_id": "abc"})
	add(s, "blank", domain.ProviderKindVercelBlob, map[string]string{"access": " "})
	add(s, "null-settings", domain.ProviderKindVercelBlob, nil)
	add(s, "private", domain.ProviderKindVercelBlob, map[string]string{"access": "private"})
	add(s, "disk", domain.ProviderKindLocal, map[string]string{})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = open()
	for id, want := range map[string]string{"legacy": "public", "blank": "public", "null-settings": "public", "private": "private"} {
		if got, _ := access(s, id); got != want {
			t.Errorf("%s: access=%q, want %q", id, got, want)
		}
	}
	if _, ok := access(s, "disk"); ok {
		t.Error("another provider kind was changed")
	}
	if account, err := s.GetProvider(t.Context(), "legacy"); err != nil || account.Settings["store_id"] != "abc" || account.SecretEncrypted != "sealed" {
		t.Errorf("other values changed: %+v err=%v", account, err)
	}
	// It happens once: accounts created afterwards default to private.
	add(s, "newer", domain.ProviderKindVercelBlob, map[string]string{})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer func() { _ = s.Close() }()
	if got, ok := access(s, "newer"); ok {
		t.Errorf("an account created after the upgrade was changed to %q", got)
	}
}
