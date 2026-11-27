package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

// Physical blob lifecycle:
//
//  1. writeBlob records a durable intent, then uploads under a unique generated
//     key. No write ever targets a blob that already exists.
//  2. The index commit that references the blob consumes the intent in the same
//     transaction. Otherwise discardBlob, or the cleanup worker once the intent
//     expires, reclaims the blob.
//  3. An index change that removes a reference enqueues a cleanup in the same
//     transaction. A cleanup deletes the blob only when no current object,
//     version, trash entry or replica references it, on any provider.
//
// Nothing else deletes physical blobs.

const (
	// blobIntentTTL is how long an upload whose process stopped renewing its
	// intent keeps its blob before the cleanup worker reclaims it. The index
	// commit then fails instead of referencing it.
	blobIntentTTL = 24 * time.Hour
	// blobLatePutDelay is when a blob is deleted again after an upload failed
	// without saying whether the provider will still store it.
	blobLatePutDelay   = time.Hour
	blobCleanupLease   = 5 * time.Minute
	blobCleanupTimeout = 30 * time.Second
	blobCleanupAlertAt = 5
	blobCleanupBackoff = time.Hour

	blobCleanupWorkerInterval = 5 * time.Second
)

// writeBlob uploads one new generation under a fresh physical key and returns
// the intent that protects it. It overrides any remote key in input. A failed
// upload is queued for cleanup, as the provider may hold part of it.
func (s *Service) writeBlob(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, put func(domain.PutObjectInput) (domain.StoredObject, error)) (domain.StoredObject, string, error) {
	key, err := provider.NewBlobKey(input.Bucket)
	if err != nil {
		return domain.StoredObject{}, "", err
	}
	input.RemoteKey = key
	if input.ContentType == "" {
		// Physical keys carry no extension for providers to infer a type from.
		input.ContentType = mime.TypeByExtension(path.Ext(input.Key))
	}
	remoteBucket := account.Bucket
	if adapter, ok := s.Providers.Get(account.Kind); ok {
		if resolver, ok := adapter.(provider.RemoteBucketResolver); ok {
			remoteBucket = resolver.RemoteBucketFor(account)
		}
	}
	intentID := randomIdentifier("blob-intent-", 16)
	intent := domain.BlobCleanup{ID: intentID, ProviderAccountID: account.ID, Bucket: input.Bucket, Key: input.Key, RemoteBucket: remoteBucket, RemoteKey: key, NextAttemptAt: time.Now().UTC().Add(blobIntentTTL)}
	if err := s.Store.CreateBlobIntent(ctx, intent); err != nil {
		return domain.StoredObject{}, "", err
	}
	stopRenewing := s.keepBlobIntent(ctx, intentID)
	stored, err := put(input)
	stopRenewing()
	if err != nil {
		// Left to the worker: waiting here for a failing provider would delay
		// failover.
		activated, activateErr := s.Store.ActivateBlobCleanup(context.WithoutCancel(ctx), intentID)
		if activateErr != nil {
			s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("activate cleanup %s: %w", intentID, activateErr))
		} else if !activated {
			// The intent was reclaimed while the upload still ran.
			s.scheduleBlobCleanup(ctx, intent, intentID, 0)
		}
		if ambiguousPutFailure(account, err) {
			s.scheduleBlobCleanup(ctx, intent, intentID+"-late", blobLatePutDelay)
		}
		return domain.StoredObject{}, "", err
	}
	intent.RemoteBucket, intent.RemoteKey = stored.RemoteBucket, stored.RemoteKey
	// The verification that may follow gets a full lifetime again.
	err = s.Store.RenewBlobIntent(context.WithoutCancel(ctx), intentID, time.Now().UTC().Add(blobIntentTTL))
	if err == nil && (stored.RemoteBucket != remoteBucket || stored.RemoteKey != key) {
		err = s.Store.SetBlobIntentLocation(context.WithoutCancel(ctx), intentID, stored.RemoteBucket, stored.RemoteKey)
	}
	if err != nil {
		if errors.Is(err, store.ErrBlobIntentLost) {
			// The cleanup may have run before the blob existed.
			s.scheduleBlobCleanup(ctx, intent, intentID, 0)
			s.runBlobCleanups(ctx, []string{intentID})
		} else {
			s.discardBlob(ctx, intentID)
		}
		return domain.StoredObject{}, "", fmt.Errorf("record blob location: %w", err)
	}
	return stored, intentID, nil
}

// keepBlobIntent renews the intent while its upload runs, however long that
// takes. The returned function stops renewing.
func (s *Service) keepBlobIntent(ctx context.Context, intentID string) func() {
	every := s.blobIntentRenewEvery
	if every <= 0 {
		every = blobIntentTTL / 24
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				err := s.Store.RenewBlobIntent(ctx, intentID, time.Now().UTC().Add(blobIntentTTL))
				if errors.Is(err, store.ErrBlobIntentLost) {
					return
				}
				if err != nil && ctx.Err() == nil {
					s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("renew intent %s: %w", intentID, err))
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// scheduleBlobCleanup queues a delete of the blob of intent. Its size stays
// zero: usage was either never added or is released by the intent itself.
func (s *Service) scheduleBlobCleanup(ctx context.Context, intent domain.BlobCleanup, id string, delay time.Duration) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	intent.ID, intent.Size, intent.NextAttemptAt = id, 0, time.Now().UTC().Add(delay)
	if err := s.Store.ScheduleBlobCleanup(ctx, intent); err != nil {
		s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("blob %s/%s on %s may be orphaned: %w", intent.RemoteBucket, intent.RemoteKey, intent.ProviderAccountID, err))
	}
}

// ambiguousPutFailure reports whether a failed upload may still create its blob
// later: a remote provider that did not answer with a definitive rejection.
func ambiguousPutFailure(account domain.ProviderAccount, err error) bool {
	if account.Kind == domain.ProviderKindLocal {
		return false
	}
	var providerErr *provider.Error
	if !errors.As(err, &providerErr) {
		return true
	}
	status := providerErr.StatusCode
	return status < 400 || status >= 500 || status == http.StatusRequestTimeout
}

// discardBlob reclaims a blob that was written but not indexed. It does nothing
// when the intent was consumed, so it is safe after an ambiguous commit error.
// It outlives the request context; if it fails, the intent remains and the
// cleanup worker retries.
func (s *Service) discardBlob(ctx context.Context, intentID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	activated, err := s.Store.ActivateBlobCleanup(ctx, intentID)
	if err != nil {
		s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("activate cleanup %s: %w", intentID, err))
		return
	}
	if activated {
		s.runBlobCleanups(ctx, []string{intentID})
	}
}

// runBlobCleanups attempts freshly enqueued cleanups right away. Failures stay
// queued for the worker.
func (s *Service) runBlobCleanups(ctx context.Context, ids []string) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	for _, id := range ids {
		job, err := s.Store.GetBlobCleanup(ctx, id)
		if errors.Is(err, store.ErrNotFound) || err == nil && job.Status != domain.BlobCleanupPending {
			continue
		}
		if err == nil {
			err = s.claimAndRunBlobCleanup(ctx, job)
		}
		if err != nil {
			s.recordWorkerFailure(blobCleanupWorkerName, err)
		}
	}
}

func (s *Service) claimAndRunBlobCleanup(ctx context.Context, job domain.BlobCleanup) error {
	claimed, ok, err := s.Store.ClaimBlobCleanup(ctx, job, time.Now().UTC().Add(blobCleanupLease))
	if err != nil || !ok {
		return err
	}
	return s.executeBlobCleanup(ctx, claimed)
}

const blobCleanupWorkerName = "blob-cleanup"

// StartBlobCleanupWorker retries cleanups and reclaims abandoned uploads.
func (s *Service) StartBlobCleanupWorker(ctx context.Context) {
	s.runDurableWorker(ctx, durableWorker{
		name:     blobCleanupWorkerName,
		interval: blobCleanupWorkerInterval,
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			due, err := s.Store.ListDueBlobCleanups(ctx, time.Now().UTC(), 5)
			if err != nil {
				return durableWorkItem{}, false, err
			}
			for _, job := range due {
				claimed, ok, err := s.Store.ClaimBlobCleanup(ctx, job, time.Now().UTC().Add(blobCleanupLease))
				if err != nil {
					return durableWorkItem{}, false, err
				}
				if ok {
					return durableWorkItem{run: func(ctx context.Context) error {
						ctx, cancel := context.WithTimeout(ctx, blobCleanupLease)
						defer cancel()
						return s.executeBlobCleanup(ctx, claimed)
					}}, true, nil
				}
			}
			return durableWorkItem{}, false, nil
		},
	})
}

// RunDueBlobCleanups processes every cleanup that is due at now.
func (s *Service) RunDueBlobCleanups(ctx context.Context, now time.Time) error {
	due, err := s.Store.ListDueBlobCleanups(ctx, now, 1000)
	if err != nil {
		return err
	}
	var failures []error
	for _, job := range due {
		failures = append(failures, s.claimAndRunBlobCleanup(ctx, job))
	}
	return errors.Join(failures...)
}

func (s *Service) executeBlobCleanup(ctx context.Context, job domain.BlobCleanup) error {
	deleted, err := s.deleteUnreferencedBlob(ctx, job)
	if err == nil {
		if err := s.Store.CompleteBlobCleanup(ctx, job, deleted); err != nil {
			return fmt.Errorf("complete blob cleanup %s: %w", job.ID, err)
		}
		if job.Attempts > blobCleanupAlertAt {
			_ = s.Store.ResolveAlert(ctx, "blob-cleanup:"+job.ID)
		}
		return nil
	}
	delay := min(time.Duration(1<<min(job.Attempts, 12))*time.Second, blobCleanupBackoff)
	failErr := s.Store.FailBlobCleanup(ctx, job, err.Error(), time.Now().UTC().Add(delay))
	if job.Attempts >= blobCleanupAlertAt {
		s.raiseAlert(ctx, domain.Alert{DedupeKey: "blob-cleanup:" + job.ID, Type: domain.AlertTypeBlobCleanupFailed, Severity: domain.AlertSeverityWarning, ProviderAccountID: job.ProviderAccountID, Bucket: job.Bucket, Key: job.Key, Message: fmt.Sprintf("blob %s/%s could not be reclaimed: %v", job.RemoteBucket, job.RemoteKey, err)})
	}
	return errors.Join(fmt.Errorf("reclaim blob %s/%s on %s: %w", job.RemoteBucket, job.RemoteKey, job.ProviderAccountID, err), failErr)
}

func cleanupRecord(job domain.BlobCleanup) domain.ObjectRecord {
	return domain.ObjectRecord{Bucket: job.Bucket, Key: job.Key, ProviderAccountID: job.ProviderAccountID, RemoteBucket: job.RemoteBucket, RemoteKey: job.RemoteKey, ChecksumSHA256: job.ChecksumSHA256, Size: job.Size}
}

// blobInUse reports whether the index still references the blob of record,
// through any provider account.
func (s *Service) blobInUse(ctx context.Context, record domain.ObjectRecord) (bool, error) {
	locate, err := s.blobLocator(ctx)
	if err != nil {
		return false, err
	}
	legacy := !provider.IsGeneratedBlobKey(record.RemoteKey)
	var alias func(domain.ObjectRecord) bool
	if legacy {
		if alias, err = s.aliasMatcher(ctx, record); err != nil {
			return false, err
		}
	}
	return s.blobReferenced(ctx, locate, locate(record), record.RemoteKey, legacy, alias)
}

// deleteUnreferencedBlob reports whether it deleted the blob of job. It keeps
// any blob that the index still references.
func (s *Service) deleteUnreferencedBlob(ctx context.Context, job domain.BlobCleanup) (bool, error) {
	record := cleanupRecord(job)
	referenced, err := s.blobInUse(ctx, record)
	if err != nil || referenced {
		return false, err
	}
	account, adapter, err := s.providerForObject(ctx, record)
	if err != nil {
		return false, err
	}
	if err := adapter.Delete(ctx, account, record); err != nil {
		return false, err
	}
	return true, nil
}

// aliasMatcher matches references that may name the blob of record through
// another provider account. Two accounts of one kind can reach the same remote
// bucket through endpoint spellings that no comparison can prove equal, so a
// legacy blob, which several accounts may share, is kept when in doubt. A
// reference through an account that no longer exists is also kept.
func (s *Service) aliasMatcher(ctx context.Context, record domain.ObjectRecord) (func(domain.ObjectRecord) bool, error) {
	accounts, err := s.Store.ListProviders(ctx, false)
	if err != nil {
		return nil, err
	}
	kinds := make(map[string]domain.ProviderKind, len(accounts))
	for _, account := range accounts {
		kinds[account.ID] = account.Kind
	}
	own := kinds[record.ProviderAccountID]
	return func(candidate domain.ObjectRecord) bool {
		if candidate.ProviderAccountID == record.ProviderAccountID || candidate.RemoteBucket != record.RemoteBucket || cleanRemoteKey(candidate.RemoteKey) != cleanRemoteKey(record.RemoteKey) {
			return false
		}
		kind, known := kinds[candidate.ProviderAccountID]
		return !known || own == "" || kind == own
	}, nil
}

func cleanRemoteKey(remoteKey string) string {
	return strings.Trim(path.Clean("/"+strings.ReplaceAll(remoteKey, `\`, "/")), "/")
}

// blobReferenced reports whether an index row names the blob at location, or one
// that alias, when given, accepts. With aliases it also finds differently
// spelled keys written by older releases.
func (s *Service) blobReferenced(ctx context.Context, locate func(domain.ObjectRecord) string, location, remoteKey string, aliases bool, alias func(domain.ObjectRecord) bool) (bool, error) {
	cleaned := cleanRemoteKey(remoteKey)
	variants := []string{remoteKey, strings.Trim(remoteKey, "/"), cleaned, cleaned + "/", "/" + cleaned}
	slices.Sort(variants)
	segment := ""
	if aliases {
		segment = path.Base(strings.TrimSpace(cleaned))
		if segment == "." || segment == "/" {
			segment = ""
		}
	}
	candidates, err := s.Store.BlobReferences(ctx, slices.Compact(variants), segment)
	if err != nil {
		return false, err
	}
	for _, candidate := range candidates {
		if locate(candidate) == location || alias != nil && alias(candidate) {
			return true, nil
		}
	}
	return false, nil
}

// blobLocator returns a function naming the physical blob behind a record. The
// same location on two provider accounts is one blob.
func (s *Service) blobLocator(ctx context.Context) (func(domain.ObjectRecord) string, error) {
	accounts, err := s.Store.ListProviders(ctx, false)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]domain.ProviderAccount, len(accounts))
	for _, account := range accounts {
		// The secret only refines the identity of some providers.
		if decrypted, err := s.decryptAccount(account); err == nil {
			account = decrypted
		}
		byID[account.ID] = account
	}
	return func(record domain.ObjectRecord) string {
		if account, ok := byID[record.ProviderAccountID]; ok {
			if adapter, ok := s.Providers.Get(account.Kind); ok {
				if locator, ok := adapter.(provider.BlobLocator); ok {
					if location, err := locator.BlobLocation(account, record); err == nil {
						return location
					}
				}
			}
		}
		return record.ProviderAccountID + "\x00" + record.RemoteBucket + "\x00" + record.RemoteKey
	}, nil
}

// applyObjectChange commits change and attempts the cleanups it enqueued.
func (s *Service) applyObjectChange(ctx context.Context, change store.ObjectChange) error {
	cleanups, err := s.Store.ApplyObjectChange(ctx, change)
	if err != nil {
		return err
	}
	s.runBlobCleanups(ctx, cleanups)
	return nil
}

// verifyBlobContent downloads a blob and compares its bytes with the expected
// size and SHA-256. It is required before another copy is given up.
func verifyBlobContent(ctx context.Context, adapter provider.Adapter, account domain.ProviderAccount, record domain.ObjectRecord, size int64, checksum string) error {
	body, _, err := adapter.Get(ctx, account, record)
	if err != nil {
		return fmt.Errorf("read blob for verification: %w", err)
	}
	hash := sha256.New()
	written, copyErr := io.Copy(hash, body)
	if err := errors.Join(copyErr, body.Close()); err != nil {
		return fmt.Errorf("hash blob for verification: %w", err)
	}
	if got := hex.EncodeToString(hash.Sum(nil)); written != size || !strings.EqualFold(got, checksum) {
		return fmt.Errorf("blob verification mismatch: size=%d want=%d checksum=%q want=%q", written, size, got, checksum)
	}
	return nil
}
