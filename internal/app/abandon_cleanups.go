package app

import (
	"context"
	"fmt"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
)

// AbandonCleanupsConfirmationPhrase confirms giving up the pending physical
// cleanups of a provider.
const AbandonCleanupsConfirmationPhrase = "Abandon cleanups permanently"

// AbandonedBlob is a physical blob whose cleanup was dropped.
type AbandonedBlob struct {
	RemoteBucket string `json:"remote_bucket"`
	RemoteKey    string `json:"remote_key"`
	Bucket       string `json:"bucket"`
	Key          string `json:"key"`
	Size         int64  `json:"size"`
	LastError    string `json:"last_error,omitempty"`
}

// AbandonCleanupsReport lists what the operator has to handle by hand.
type AbandonCleanupsReport struct {
	ProviderAccountID string `json:"provider_account_id"`
	Abandoned         int    `json:"abandoned_cleanups"`
	ReleasedBytes     int64  `json:"released_bytes"`
	// Orphaned blobs had no reference when checked. They may already be gone.
	Orphaned []AbandonedBlob `json:"orphaned_blobs"`
	// DoNotDelete blobs are referenced, possibly through another account that
	// reaches the same storage, or could not be checked.
	DoNotDelete []AbandonedBlob `json:"do_not_delete_blobs"`
}

// AbandonProviderCleanups drops the pending cleanups of a provider that cannot
// be reached, so that it can be removed. Every blob is named in the report and
// in the audit log. It does not contact the provider.
func (s *Service) AbandonProviderCleanups(ctx context.Context, providerID, actor string) (AbandonCleanupsReport, error) {
	report := AbandonCleanupsReport{ProviderAccountID: providerID, Orphaned: []AbandonedBlob{}, DoNotDelete: []AbandonedBlob{}}
	jobs, err := s.Store.ListProviderBlobCleanups(ctx, providerID)
	if err != nil {
		return report, err
	}
	unreferenced := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		inUse, err := s.blobInUse(ctx, cleanupRecord(job))
		if err := ctx.Err(); err != nil {
			return report, err
		}
		unreferenced[abandonedLocation(job)] = err == nil && !inUse
	}
	abandoned, err := s.Store.AbandonBlobCleanups(ctx, providerID, func(dropped []domain.BlobCleanup) []domain.AuditEvent {
		now := time.Now().UTC()
		event := func(bucket, key, detail string) domain.AuditEvent {
			return domain.AuditEvent{ID: newAuditID(), CreatedAt: now, Actor: actor, Action: domain.AuditActionProviderCleanupsAbandoned, Bucket: bucket, Key: key, TargetID: providerID, Detail: detail}
		}
		events := []domain.AuditEvent{event("", "", fmt.Sprintf("abandoned %d pending blob cleanups", len(dropped)))}
		for _, job := range dropped {
			state := "do not delete: referenced or unverified"
			if unreferenced[abandonedLocation(job)] {
				state = "orphaned"
			}
			events = append(events, event(job.Bucket, job.Key, fmt.Sprintf("%s: remote_bucket=%q remote_key=%q size=%d", state, job.RemoteBucket, job.RemoteKey, job.Size)))
		}
		return events
	})
	if err != nil {
		return report, err
	}
	report.Abandoned = len(abandoned)
	listed := map[string]bool{}
	for _, job := range abandoned {
		report.ReleasedBytes += job.Size
		if job.Attempts >= blobCleanupAlertAt {
			_ = s.Store.ResolveAlert(ctx, "blob-cleanup:"+job.ID)
		}
		// One blob can have several cleanups.
		location := abandonedLocation(job)
		if listed[location] {
			continue
		}
		listed[location] = true
		blob := AbandonedBlob{RemoteBucket: job.RemoteBucket, RemoteKey: job.RemoteKey, Bucket: job.Bucket, Key: job.Key, Size: job.Size, LastError: job.LastError}
		if unreferenced[location] {
			report.Orphaned = append(report.Orphaned, blob)
		} else {
			report.DoNotDelete = append(report.DoNotDelete, blob)
		}
	}
	return report, nil
}

// abandonedLocation names the blob of a cleanup. Local blobs of older releases
// lie under their logical bucket.
func abandonedLocation(job domain.BlobCleanup) string {
	bucket := job.Bucket
	if provider.IsGeneratedBlobKey(job.RemoteKey) {
		bucket = ""
	}
	return job.RemoteBucket + "\x00" + job.RemoteKey + "\x00" + bucket
}
