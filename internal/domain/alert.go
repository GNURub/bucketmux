package domain

import "time"

const (
	AlertTypeQuotaNearLimit     = "quota.near_limit"
	AlertTypeQuotaExhausted     = "quota.exhausted"
	AlertTypeCredentialsInvalid = "credentials.invalid"
	AlertTypeProviderDegraded   = "provider.degraded"
	AlertTypeReplicaFailed      = "replica.failed"
	AlertTypeWASMPluginFailed   = "wasm_plugin.failed"
	AlertTypeBlobCleanupFailed  = "blob_cleanup.failed"
	// AlertTypePlacementTarget: a replica target of a bucket placement cannot
	// receive copies.
	AlertTypePlacementTarget = "placement.replica_target"
	// AlertTypePlacementOffShard: an inventory indexed objects outside the shards
	// of a bucket placement.
	AlertTypePlacementOffShard = "placement.off_shard"
	// AlertTypePlacementMissingCopies: objects were indexed on a shard without
	// the copies that the placement asks for.
	AlertTypePlacementMissingCopies = "placement.missing_copies"

	AlertSeverityWarning  = "warning"
	AlertSeverityCritical = "critical"
	AlertStatusOpen       = "open"
	AlertStatusResolved   = "resolved"
)

// ReplicaAlertKey is the dedupe key of the one alert of a replica.
func ReplicaAlertKey(bucket, key, providerID string) string {
	return "replica:" + bucket + ":" + key + ":" + providerID
}

type Alert struct {
	ID                string    `json:"id"`
	DedupeKey         string    `json:"dedupe_key"`
	Type              string    `json:"type"`
	Severity          string    `json:"severity"`
	ProviderAccountID string    `json:"provider_account_id,omitempty"`
	Bucket            string    `json:"bucket,omitempty"`
	Key               string    `json:"key,omitempty"`
	Message           string    `json:"message"`
	Status            string    `json:"status"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
	ResolvedAt        time.Time `json:"resolved_at,omitempty"`
}
