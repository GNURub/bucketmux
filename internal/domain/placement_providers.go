package domain

// The checks of a placement that need the provider accounts it names.

import (
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// CheckPlacementProviders reports why the accounts cannot serve p, which must be
// normalized. dataDir resolves the paths of local providers. Without
// requireKnown, ids that accounts does not list are skipped, for callers that do
// not know every provider.
func CheckPlacementProviders(p *BucketPlacement, accounts []ProviderAccount, dataDir string, requireKnown bool) []string {
	byID := accountsByID(accounts)
	var problems []string
	named := p.ShardIDs()
	for _, id := range p.ReplicaProviders() {
		if !slices.Contains(named, id) {
			named = append(named, id)
		}
	}
	for _, id := range named {
		account, known := byID[id]
		switch {
		case !known && requireKnown:
			problems = append(problems, fmt.Sprintf("provider %q does not exist", id))
		case known && IsStagingProvider(account):
			problems = append(problems, fmt.Sprintf("provider %q has the staging role and cannot be part of a placement", id))
		}
	}
	reported := map[[2]string]bool{}
	for _, shard := range p.ShardIDs() {
		copies := append([]string{shard}, p.ReplicaTargets(shard)...)
		for i, first := range copies {
			for _, second := range copies[i+1:] {
				pair := [2]string{min(first, second), max(first, second)}
				a, knownA := byID[first]
				b, knownB := byID[second]
				if !knownA || !knownB || reported[pair] {
					continue
				}
				if identity := storageIdentity(a, dataDir); identity != "" && identity == storageIdentity(b, dataDir) {
					reported[pair] = true
					problems = append(problems, fmt.Sprintf("providers %q and %q are the same storage, so they cannot both hold copies of an object", first, second))
				}
			}
		}
	}
	return problems
}

// PlacementWarnings reports what a placement allows although it is risky: copy
// sets whose copies all fail together.
func PlacementWarnings(p *BucketPlacement, accounts []ProviderAccount, dataDir string) []string {
	byID := accountsByID(accounts)
	var warnings []string
	for _, shard := range p.ShardIDs() {
		targets := p.ReplicaTargets(shard)
		if len(targets) == 0 {
			continue
		}
		shared := failureDomain(byID[shard])
		for _, id := range targets {
			if failureDomain(byID[id]) != shared {
				shared = ""
				break
			}
		}
		if shared != "" {
			warnings = append(warnings, fmt.Sprintf("every copy of the objects of shard %q is in one failure domain (%s); set the provider setting %s if they do not fail together", shard, shared, ProviderSettingFailureDomain))
		}
	}
	return warnings
}

// IsStagingProvider reports whether the account has the staging role, which keeps
// it out of placements.
func IsStagingProvider(account ProviderAccount) bool {
	return strings.EqualFold(strings.TrimSpace(account.Settings[ProviderSettingRole]), ProviderRoleStaging)
}

// SameStorage reports whether two accounts keep their objects in one place, so
// that a copy on one is no extra copy of what the other holds. It is false when
// either account does not say where it keeps them. dataDir resolves the paths of
// local providers.
func SameStorage(a, b ProviderAccount, dataDir string) bool {
	identity := storageIdentity(a, dataDir)
	return identity != "" && identity == storageIdentity(b, dataDir)
}

func accountsByID(accounts []ProviderAccount) map[string]ProviderAccount {
	byID := make(map[string]ProviderAccount, len(accounts))
	for _, account := range accounts {
		byID[account.ID] = account
	}
	return byID
}

// storageIdentity names where an account keeps its objects. It is empty when the
// account does not say, and then nothing is concluded from it. It does not
// follow DNS aliases or symbolic links.
//
// The region is left out on purpose: an S3 bucket name is unique per endpoint,
// and the configured region only changes how requests are signed. Cloudinary and
// Vercel Blob separate storage by cloud and by store, not by the remote bucket.
func storageIdentity(account ProviderAccount, dataDir string) string {
	var place string
	switch account.Kind {
	case ProviderKindLocal:
		place = localRoot(account, dataDir)
	case ProviderKindS3Compat:
		place = remoteLocation(account.Endpoint, account.Bucket)
	case ProviderKindAzureBlob:
		endpoint := strings.TrimSpace(account.Endpoint)
		if endpoint == "" && account.AccessKey != "" {
			endpoint = "https://" + account.AccessKey + ".blob.core.windows.net"
		}
		place = remoteLocation(endpoint, account.Bucket)
	case ProviderKindCloudinary:
		place = account.Settings["cloud_name"]
		if place == "" {
			place = account.Bucket
		}
	case ProviderKindVercelBlob:
		if store := vercelStore(account); store != "" {
			place = vercelAPIHost(account) + "|" + strings.ToLower(store)
		}
	}
	if place == "" {
		return ""
	}
	return string(account.Kind) + "|" + place
}

// localRoot mirrors the root directory of the local adapter.
func localRoot(account ProviderAccount, dataDir string) string {
	root := strings.TrimSpace(account.Settings["path"])
	if root == "" {
		root = strings.TrimSpace(account.Settings["root_path"])
	}
	switch {
	case root == "":
		root = filepath.Join(dataDir, "objects", account.ID)
	case !filepath.IsAbs(root):
		root = filepath.Join(dataDir, root)
	}
	if absolute, err := filepath.Abs(root); err == nil {
		return absolute
	}
	return filepath.Clean(root)
}

// endpointHost is the normalized host of an endpoint, with its port unless it is
// the default of the scheme.
func endpointHost(endpoint *url.URL) string {
	host := strings.TrimSuffix(strings.ToLower(endpoint.Hostname()), ".")
	port := endpoint.Port()
	if host == "" || port == "" || port == "443" && endpoint.Scheme == "https" || port == "80" && endpoint.Scheme == "http" {
		return host
	}
	return host + ":" + port
}

func remoteLocation(endpoint, bucket string) string {
	parsed, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || endpointHost(parsed) == "" || bucket == "" {
		return ""
	}
	host := endpointHost(parsed)
	// Every AWS S3 host of the global partition serves one bucket namespace.
	if strings.HasSuffix(host, ".amazonaws.com") && (strings.HasPrefix(host, "s3.") || strings.HasPrefix(host, "s3-")) {
		host = "s3.amazonaws.com"
	}
	return host + "|" + path.Join("/", parsed.Path, bucket)
}

// vercelStore mirrors how the Vercel Blob adapter finds the store of an account.
func vercelStore(account ProviderAccount) string {
	if store := strings.TrimSpace(account.Settings["store_id"]); store != "" {
		return store
	}
	token := strings.TrimSpace(account.SecretKey)
	if token == "" {
		token = strings.TrimSpace(account.AccessKey)
	}
	if parts := strings.Split(token, "_"); len(parts) >= 4 {
		return parts[3]
	}
	return ""
}

func vercelAPIHost(account ProviderAccount) string {
	base := strings.TrimSpace(account.Endpoint)
	if base == "" {
		base = strings.TrimSpace(account.Settings["api_url"])
	}
	if base == "" {
		return "vercel.com"
	}
	parsed, err := url.Parse(base)
	if err != nil {
		return ""
	}
	return endpointHost(parsed)
}

// failureDomain is the declared failure domain of an account, or the host that
// serves it. The full host is used: finding the registrable domain would need a
// public suffix list. It is empty when unknown.
func failureDomain(account ProviderAccount) string {
	if declared := strings.ToLower(strings.TrimSpace(account.Settings[ProviderSettingFailureDomain])); declared != "" {
		return declared
	}
	endpoint := strings.TrimSpace(account.Endpoint)
	switch account.Kind {
	case ProviderKindLocal:
		return "the disks of the BucketMux host"
	case ProviderKindCloudinary:
		return "api.cloudinary.com"
	case ProviderKindVercelBlob:
		return vercelAPIHost(account)
	case ProviderKindAzureBlob:
		if endpoint == "" && account.AccessKey != "" {
			endpoint = "https://" + account.AccessKey + ".blob.core.windows.net"
		}
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	return endpointHost(parsed)
}
