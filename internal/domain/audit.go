package domain

import "time"

const (
	AuditActionObjectDeleted   = "object.deleted"
	AuditActionProviderDeleted = "provider.deleted"
	AuditActionHookDeleted     = "hook.deleted"
	AuditActionBucketDeleted   = "bucket.deleted"
	// AuditActionProviderCleanupsAbandoned records blobs left for the operator.
	AuditActionProviderCleanupsAbandoned = "provider.cleanups_abandoned"
	AuditActionMigrationMove             = "migration.move"
	AuditActionWASMOperation             = "wasm.operation"
	AuditActionObjectVersionDeleted      = "object.version_deleted"
	AuditActionObjectRetentionSet        = "object.retention_set"
	AuditActionObjectLegalHoldSet        = "object.legal_hold_set"
	AuditActionMultipartAborted          = "multipart.aborted"
	AuditActionBucketLifecycleSet        = "bucket.lifecycle_set"
	AuditActionBucketNotificationsSet    = "bucket.notifications_set"
	AuditActionBucketPlacementSet        = "bucket.placement_set"
	AuditActionObjectTagsSet             = "object.tags_set"
	AuditActionTrashRestored             = "trash.restored"
	AuditActionTrashPurged               = "trash.purged"
	AuditActionLifecycleRun              = "lifecycle.run"
	AuditActionCredentialCreated         = "credential.created"
	AuditActionCredentialUpdated         = "credential.updated"
	AuditActionCredentialRotated         = "credential.rotated"
	AuditActionCredentialDeleted         = "credential.deleted"
	AuditActionHookCreated               = "hook.created"
	AuditActionHookUpdated               = "hook.updated"
	AuditActionWASMPluginCreated         = "wasm_plugin.created"
	AuditActionWASMPluginUpdated         = "wasm_plugin.updated"
	AuditActionWASMPluginDeleted         = "wasm_plugin.deleted"
)

type AuditEvent struct {
	ID        string    `json:"id"`
	Actor     string    `json:"actor"`
	Action    string    `json:"action"`
	Bucket    string    `json:"bucket"`
	Key       string    `json:"key"`
	TargetID  string    `json:"target_id"`
	Detail    string    `json:"detail"`
	CreatedAt time.Time `json:"created_at"`
}
