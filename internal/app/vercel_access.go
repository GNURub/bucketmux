package app

import (
	"maps"
	"strings"

	"github.com/gnurub/bucketmux/internal/domain"
)

// keepVercelAccess carries the stored access of a Vercel account into an update
// that does not mention it. Switching between public and private is only done
// when asked for.
func keepVercelAccess(account *domain.ProviderAccount, stored domain.ProviderAccount) {
	if account.Kind != domain.ProviderKindVercelBlob || stored.Kind != account.Kind || strings.TrimSpace(account.Settings["access"]) != "" || stored.Settings["access"] == "" {
		return
	}
	settings := maps.Clone(account.Settings)
	if settings == nil {
		settings = map[string]string{}
	}
	settings["access"] = stored.Settings["access"]
	account.Settings = settings
}
