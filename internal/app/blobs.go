package app

import (
	"cmp"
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
	"sync"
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
//     transaction, together with its capacity reservation. Otherwise discardBlob, or the cleanup worker once the intent
//     expires, reclaims the blob.
//  3. An index change that removes a reference enqueues a cleanup in the same
//     transaction. A cleanup deletes the blob only when no current object,
//     version, trash entry or replica references it, on any provider. The
//     cleanup worker runs it right after, in batches, so physical bytes and
//     quota are released shortly after the request returned.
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
	// blobCleanupSettle is how long a woken worker gathers further cleanups, so
	// that a stream of deletes costs a few transactions instead of two each.
	blobCleanupSettle = 100 * time.Millisecond
	// blobCleanupBatch cleanups share one claim and, unless deletes are slow,
	// one completion transaction.
	blobCleanupBatch       = 32
	blobCleanupConcurrency = 4
	blobCleanupFlushEvery  = time.Second
	// blobCleanupDrainLimit bounds how many cleanups one drain attempts.
	blobCleanupDrainLimit = 1000
)

// writeBlob records the intent of one new generation and uploads it under a
// fresh physical key. It returns the intent that protects the blob.
func (s *Service) writeBlob(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, put func(domain.PutObjectInput) (domain.StoredObject, error)) (domain.StoredObject, domain.BlobCleanup, error) {
	input, intent, err := s.planBlob(account, input)
	if err != nil {
		return domain.StoredObject{}, intent, err
	}
	if err := s.Store.CreateBlobIntent(ctx, intent); err != nil {
		return domain.StoredObject{}, intent, err
	}
	return s.uploadBlob(ctx, account, input, intent, put)
}

// planBlob chooses the physical key of a new blob, overriding any in input, and
// returns the intent that must be durable before it is uploaded.
func (s *Service) planBlob(account domain.ProviderAccount, input domain.PutObjectInput) (domain.PutObjectInput, domain.BlobCleanup, error) {
	key, err := provider.NewBlobKey(input.Bucket)
	if err != nil {
		return input, domain.BlobCleanup{}, err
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
	intent := domain.BlobCleanup{ID: randomIdentifier("blob-intent-", 16), ProviderAccountID: account.ID, Bucket: input.Bucket, Key: input.Key, RemoteBucket: remoteBucket, RemoteKey: key, NextAttemptAt: time.Now().UTC().Add(blobIntentTTL)}
	return input, intent, nil
}

// uploadBlob uploads the blob of a recorded intent. It returns the intent with
// the location the provider reported. A failed upload is queued for cleanup, as
// the provider may hold part of it.
func (s *Service) uploadBlob(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, intent domain.BlobCleanup, put func(domain.PutObjectInput) (domain.StoredObject, error)) (domain.StoredObject, domain.BlobCleanup, error) {
	stopRenewing := s.keepBlobIntent(ctx, intent.ID, intent.NextAttemptAt)
	stored, err := put(input)
	intent.NextAttemptAt = stopRenewing()
	if err != nil {
		// Left to the worker: waiting here for a failing provider would delay
		// failover.
		activated, activateErr := s.Store.ActivateBlobCleanup(context.WithoutCancel(ctx), intent.ID)
		if activateErr != nil {
			s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("activate cleanup %s: %w", intent.ID, activateErr))
		} else if !activated {
			// The intent was reclaimed while the upload still ran.
			s.scheduleBlobCleanup(ctx, intent, intent.ID, 0)
		}
		if ambiguousPutFailure(account, err) {
			s.scheduleBlobCleanup(ctx, intent, intent.ID+"-late", blobLatePutDelay)
		}
		signalWorker(s.blobCleanupWake)
		return domain.StoredObject{}, intent, err
	}
	moved := stored.RemoteBucket != intent.RemoteBucket || stored.RemoteKey != intent.RemoteKey
	intent.RemoteBucket, intent.RemoteKey = stored.RemoteBucket, stored.RemoteKey
	err = nil
	// The verification that may follow needs most of a lifetime. A fresh intent
	// still has it, and whatever consumes the intent fails if it was lost.
	// Round drops the monotonic clock, which stops while a host is suspended.
	if time.Until(intent.NextAttemptAt.Round(0)) <= blobIntentTTL-s.intentRenewInterval() {
		err = s.Store.RenewBlobIntent(context.WithoutCancel(ctx), intent.ID, time.Now().UTC().Add(blobIntentTTL))
	}
	if err == nil && moved {
		err = s.Store.SetBlobIntentLocation(context.WithoutCancel(ctx), intent.ID, stored.RemoteBucket, stored.RemoteKey)
	}
	if err != nil {
		s.discardBlob(ctx, intent)
		return domain.StoredObject{}, intent, fmt.Errorf("record blob location: %w", err)
	}
	return stored, intent, nil
}

func (s *Service) intentRenewInterval() time.Duration {
	if s.blobIntentRenewEvery > 0 {
		return s.blobIntentRenewEvery
	}
	return blobIntentTTL / 24
}

// keepBlobIntent renews the intent while its upload runs, however long that
// takes. The returned function stops renewing and reports when the intent now
// expires.
func (s *Service) keepBlobIntent(ctx context.Context, intentID string, expiresAt time.Time) func() time.Time {
	every := s.intentRenewInterval()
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
				next := time.Now().UTC().Add(blobIntentTTL)
				err := s.Store.RenewBlobIntent(ctx, intentID, next)
				if errors.Is(err, store.ErrBlobIntentLost) {
					return
				}
				if err == nil {
					expiresAt = next
				} else if ctx.Err() == nil {
					s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("renew intent %s: %w", intentID, err))
				}
			}
		}
	}()
	return func() time.Time {
		cancel()
		<-done
		return expiresAt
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

// discardBlob reclaims a blob that was written but not indexed. Callers use it
// only when their commit did not report success. The intent is then still there,
// or it was lost to a cleanup that may have run before the blob existed, or an
// ambiguous commit error hid a success. Scheduling another cleanup is safe in
// the last two cases, as no cleanup deletes a referenced blob. It outlives the
// request context; if it fails, the intent remains and the cleanup worker
// retries.
func (s *Service) discardBlob(ctx context.Context, intent domain.BlobCleanup) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	activated, err := s.Store.ActivateBlobCleanup(ctx, intent.ID)
	if err != nil {
		s.recordWorkerFailure(blobCleanupWorkerName, fmt.Errorf("activate cleanup %s: %w", intent.ID, err))
		return
	}
	if !activated {
		s.scheduleBlobCleanup(ctx, intent, intent.ID, 0)
	}
	s.runBlobCleanups(ctx, []string{intent.ID})
}

// abandonUpload gives up an uploaded blob whose index commit failed. Its bytes
// stay counted until the cleanup deletes it.
func (s *Service) abandonUpload(ctx context.Context, reservationID string, size int64, intent domain.BlobCleanup) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	if err := s.Store.CommitProviderReservationForBlob(ctx, reservationID, size, intent.ID); err != nil {
		if !errors.Is(err, store.ErrBlobIntentLost) && !errors.Is(err, store.ErrNotFound) {
			s.recordWorkerFailure("quota", fmt.Errorf("account abandoned upload %s: %w", intent.ID, err))
		}
		s.releaseReservation(ctx, reservationID)
	}
	s.discardBlob(ctx, intent)
}

// reserveCapacity reserves capacity and records intent, when given, with it.
// Deleted objects release their bytes only when the cleanup worker ran, so a
// refusal first runs the pending cleanups of the provider.
func (s *Service) reserveCapacity(ctx context.Context, reservation domain.ProviderReservation, marginBytes, monthlyLimitBytes int64, intent *domain.BlobCleanup) (bool, error) {
	reserve := func() (bool, error) {
		return s.Store.ReserveProviderCapacityForBlob(ctx, reservation, marginBytes, monthlyLimitBytes, time.Now().UTC().Format("2006-01"), intent)
	}
	reserved, err := reserve()
	if err != nil || reserved || !s.reclaimCapacity(ctx, reservation.ProviderAccountID) {
		return reserved, err
	}
	return reserve()
}

// reclaimCapacity runs the cleanups that still hold bytes of the providers and
// reports whether there were any. Cleanups that another instance claimed cannot
// be waited for.
func (s *Service) reclaimCapacity(ctx context.Context, providerIDs ...string) bool {
	reclaimable := map[string]bool{}
	for _, id := range providerIDs {
		found, err := s.Store.HasReclaimableBlobCleanups(ctx, id)
		if err != nil {
			s.recordWorkerFailure(blobCleanupWorkerName, err)
		} else if found {
			reclaimable[id] = true
		}
	}
	if len(reclaimable) == 0 {
		return false
	}
	err := s.drainBlobCleanups(ctx, time.Now().UTC(), func(job domain.BlobCleanup) bool { return reclaimable[job.ProviderAccountID] })
	if err != nil {
		s.recordWorkerFailure(blobCleanupWorkerName, err)
	}
	return true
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

// StartBlobCleanupWorker runs the cleanups that index changes enqueue, as soon
// as they wake it, retries failed ones and reclaims abandoned uploads.
func (s *Service) StartBlobCleanupWorker(ctx context.Context) {
	// Set after a batch that took everything due: what arrived meanwhile has
	// woken the worker again and gathers until then.
	caughtUp := false
	s.runDurableWorker(ctx, durableWorker{
		settle:   cmp.Or(s.blobCleanupSettleFor, blobCleanupSettle),
		name:     blobCleanupWorkerName,
		interval: cmp.Or(s.blobCleanupEvery, blobCleanupWorkerInterval),
		wake:     s.blobCleanupWake,
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			if caughtUp {
				caughtUp = false
				return durableWorkItem{}, false, nil
			}
			// Never wait here: the claim lease of the coordinator is held.
			unlock, free := s.cleanupLock.tryLock("", "")
			if !free {
				return durableWorkItem{}, false, nil
			}
			claimed, _, err := s.claimCleanupBatch(ctx, time.Now().UTC(), blobCleanupBatch, nil)
			if err != nil || len(claimed) == 0 {
				unlock()
				return durableWorkItem{}, false, err
			}
			return durableWorkItem{run: func(ctx context.Context) error {
				defer unlock()
				ctx, cancel := context.WithTimeout(ctx, blobCleanupLease)
				defer cancel()
				caughtUp = len(claimed) < blobCleanupBatch
				return s.executeBlobCleanups(ctx, claimed)
			}}, true, nil
		},
	})
}

// lockCleanups serialises the batches of this process, so that draining the
// outbox also waits for the batch that is already running. Unlocking wakes the
// worker, which skips its turn while the lock is held.
func (s *Service) lockCleanups(ctx context.Context) (func(), error) {
	unlock, err := s.cleanupLock.lock(ctx, "", "")
	if err != nil {
		return nil, err
	}
	return func() {
		unlock()
		signalWorker(s.blobCleanupWake)
	}, nil
}

// claimCleanupBatch claims up to limit cleanups that are due at now and, when
// want is given, accepted by it. It also reports whether it found any due.
func (s *Service) claimCleanupBatch(ctx context.Context, now time.Time, limit int, want func(domain.BlobCleanup) bool) ([]domain.BlobCleanup, bool, error) {
	scan := limit
	if want != nil {
		scan = blobCleanupDrainLimit
	}
	due, err := s.Store.ListDueBlobCleanups(ctx, now, scan)
	if err != nil {
		return nil, false, err
	}
	if want != nil {
		due = slices.DeleteFunc(due, func(job domain.BlobCleanup) bool { return !want(job) })
		due = due[:min(len(due), limit)]
	}
	claimed, err := s.Store.ClaimBlobCleanups(ctx, due, time.Now().UTC().Add(blobCleanupLease))
	return claimed, len(due) > 0, err
}

// RunDueBlobCleanups processes every cleanup that is due at now. When it
// returns, no batch of this process that started before it is still running.
func (s *Service) RunDueBlobCleanups(ctx context.Context, now time.Time) error {
	return s.drainBlobCleanups(ctx, now, nil)
}

func (s *Service) drainBlobCleanups(ctx context.Context, now time.Time, want func(domain.BlobCleanup) bool) error {
	unlock, err := s.lockCleanups(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	var failures []error
	// Each cleanup runs once: a failed one may still be due at now.
	attempted := map[string]bool{}
	fresh := func(job domain.BlobCleanup) bool { return !attempted[job.ID] && (want == nil || want(job)) }
	for len(attempted) < blobCleanupDrainLimit {
		claimed, due, err := s.claimCleanupBatch(ctx, now, blobCleanupBatch, fresh)
		if err != nil {
			return errors.Join(append(failures, err)...)
		}
		if !due || len(claimed) == 0 {
			break
		}
		for _, job := range claimed {
			attempted[job.ID] = true
		}
		// Claimed cleanups finish even if the caller gives up meanwhile.
		run, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
		failures = append(failures, s.executeBlobCleanups(run, claimed))
		cancel()
		if ctx.Err() != nil {
			failures = append(failures, ctx.Err())
			break
		}
	}
	return errors.Join(failures...)
}

// executeBlobCleanups runs claimed cleanups with bounded concurrency and
// completes them together. A slow provider does not delay the completion of the
// ones that already ran.
func (s *Service) executeBlobCleanups(ctx context.Context, jobs []domain.BlobCleanup) error {
	type outcome struct {
		job     domain.BlobCleanup
		deleted bool
		err     error
	}
	outcomes := make(chan outcome, len(jobs))
	slots := make(chan struct{}, blobCleanupConcurrency)
	var running sync.WaitGroup
	running.Go(func() {
		for _, job := range jobs {
			slots <- struct{}{}
			running.Go(func() {
				defer func() { <-slots }()
				deleted, err := s.deleteUnreferencedBlob(ctx, job)
				outcomes <- outcome{job: job, deleted: deleted, err: err}
			})
		}
	})
	go func() {
		running.Wait()
		close(outcomes)
	}()

	// What already ran is recorded even after ctx ended.
	record := context.WithoutCancel(ctx)
	var failures []error
	var finished []store.FinishedBlobCleanup
	flush := func() {
		ctx, cancel := context.WithTimeout(record, blobCleanupTimeout)
		defer cancel()
		if err := s.completeBlobCleanups(ctx, finished); err != nil {
			failures = append(failures, err)
		}
		finished = nil
	}
	ticker := time.NewTicker(blobCleanupFlushEvery)
	defer ticker.Stop()
	for {
		select {
		case done, more := <-outcomes:
			switch {
			case !more:
				flush()
				return errors.Join(failures...)
			case done.err != nil:
				failureCtx, cancel := context.WithTimeout(record, blobCleanupTimeout)
				failures = append(failures, s.failBlobCleanup(failureCtx, done.job, done.err))
				cancel()
			default:
				finished = append(finished, store.FinishedBlobCleanup{Job: done.job, Deleted: done.deleted})
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (s *Service) completeBlobCleanups(ctx context.Context, finished []store.FinishedBlobCleanup) error {
	if err := s.Store.CompleteBlobCleanups(ctx, finished); err != nil {
		// The rows keep their lease and run again once it expires.
		return fmt.Errorf("complete %d blob cleanups: %w", len(finished), err)
	}
	for _, done := range finished {
		if done.Job.Attempts > blobCleanupAlertAt {
			_ = s.Store.ResolveAlert(ctx, "blob-cleanup:"+done.Job.ID)
		}
	}
	return nil
}

func (s *Service) executeBlobCleanup(ctx context.Context, job domain.BlobCleanup) error {
	return s.executeBlobCleanups(ctx, []domain.BlobCleanup{job})
}

func (s *Service) failBlobCleanup(ctx context.Context, job domain.BlobCleanup, err error) error {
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

// applyObjectChange commits change. The cleanups it enqueued are durable and run
// in the cleanup worker, so that requests do not wait for physical deletes.
func (s *Service) applyObjectChange(ctx context.Context, change store.ObjectChange) error {
	cleanups, err := s.Store.ApplyObjectChange(ctx, change)
	if err != nil {
		return err
	}
	if s.afterObjectChange != nil {
		s.afterObjectChange(change)
	}
	if len(cleanups) > 0 {
		signalWorker(s.blobCleanupWake)
	}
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
