package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	"github.com/gnurub/bucketmux/internal/store"
)

var ErrProviderCapabilityUnsupported = errors.New("provider capability is not supported")

const inventoryWorkerInterval = 2 * time.Second
const inventoryHeartbeatInterval = 30 * time.Second
const inventoryWorkStaleAfter = 15 * time.Minute

// inventoryListingSkew widens the window in which a deletion invalidates a
// listing, to cover clock differences between instances and listings that lag
// behind deletes.
const inventoryListingSkew = 5 * time.Minute

type CreateInventoryJobInput struct {
	ProviderAccountID string
	Bucket            string
	RemoteBucket      string
	Prefix            string
	Mode              string
}

func (s *Service) TestProviderConnection(ctx context.Context, providerID string) (domain.ProviderHealth, error) {
	account, err := s.Store.GetProvider(ctx, strings.TrimSpace(providerID))
	if err != nil {
		return domain.ProviderHealth{}, err
	}
	validation, err := s.ValidateProvider(ctx, account)
	if err != nil {
		return domain.ProviderHealth{}, err
	}
	s.recordProviderHealth(ctx, account, validation.Health)
	return validation.Health, nil
}

func (s *Service) DiscoverProviderBuckets(ctx context.Context, providerID string) ([]domain.ProviderBucket, error) {
	account, adapter, err := s.providerAccountAndAdapter(ctx, providerID)
	if err != nil {
		return nil, err
	}
	discoverer, ok := adapter.(provider.BucketDiscoverer)
	if !ok {
		return nil, fmt.Errorf("%w: %s does not expose bucket discovery", ErrProviderCapabilityUnsupported, account.Kind)
	}
	return discoverer.DiscoverBuckets(ctx, account)
}

func (s *Service) CreateInventoryJob(ctx context.Context, input CreateInventoryJobInput) (domain.InventoryJob, error) {
	job := domain.InventoryJob{
		ID:                newInventoryID(),
		ProviderAccountID: strings.TrimSpace(input.ProviderAccountID),
		Bucket:            strings.TrimSpace(input.Bucket),
		RemoteBucket:      strings.TrimSpace(input.RemoteBucket),
		Prefix:            strings.TrimLeft(strings.TrimSpace(input.Prefix), "/"),
		Mode:              strings.TrimSpace(input.Mode),
		Status:            domain.InventoryStatusPending,
	}
	if job.Mode == "" {
		job.Mode = domain.InventoryModeImport
	}
	if job.ProviderAccountID == "" || job.Bucket == "" {
		return domain.InventoryJob{}, fmt.Errorf("provider_account_id and bucket are required")
	}
	if job.Mode != domain.InventoryModeImport && job.Mode != domain.InventoryModeReconcile {
		return domain.InventoryJob{}, fmt.Errorf("mode must be import or reconcile")
	}
	account, adapter, err := s.providerAccountAndAdapter(ctx, job.ProviderAccountID)
	if err != nil {
		return domain.InventoryJob{}, err
	}
	if _, ok := adapter.(provider.ObjectLister); !ok {
		return domain.InventoryJob{}, fmt.Errorf("%w: %s does not expose object inventory", ErrProviderCapabilityUnsupported, account.Kind)
	}
	if job.RemoteBucket == "" {
		job.RemoteBucket = account.Bucket
	}
	if job.RemoteBucket == "" {
		return domain.InventoryJob{}, fmt.Errorf("remote_bucket is required when the provider has no configured bucket")
	}
	if _, err := s.ensureBucket(ctx, job.Bucket); err != nil {
		return domain.InventoryJob{}, err
	}
	if err := s.Store.CreateInventoryJob(ctx, job); err != nil {
		return domain.InventoryJob{}, err
	}
	signalWorker(s.inventoryWake)
	return s.Store.GetInventoryJob(ctx, job.ID)
}

func (s *Service) StartInventoryWorker(ctx context.Context) {
	s.runDurableWorker(ctx, durableWorker{
		name:              "inventory",
		interval:          inventoryWorkerInterval,
		heartbeatInterval: inventoryHeartbeatInterval,
		staleAfter:        inventoryWorkStaleAfter,
		wake:              s.inventoryWake,
		recover: func(ctx context.Context, cutoff time.Time) error {
			_, err := s.Store.RecoverStaleInventoryJobs(ctx, cutoff)
			return err
		},
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			job, claimed, err := s.Store.ClaimNextInventoryJob(ctx)
			if err != nil || !claimed {
				return durableWorkItem{}, claimed, err
			}
			return durableWorkItem{
				run:       func(ctx context.Context) error { return s.RunInventoryJob(ctx, job.ID) },
				heartbeat: func(ctx context.Context) error { return s.Store.TouchInventoryJob(ctx, job.ID) },
			}, true, nil
		},
	})
}

func (s *Service) RunInventoryJob(ctx context.Context, id string) error {
	job, err := s.Store.GetInventoryJob(ctx, id)
	if err != nil {
		return err
	}
	if job.Status == domain.InventoryStatusCompleted || job.Status == domain.InventoryStatusFailed {
		return nil
	}
	job.Status = domain.InventoryStatusRunning
	if err := s.Store.UpdateInventoryJob(ctx, job); err != nil {
		return err
	}
	account, adapter, err := s.providerAccountAndAdapter(ctx, job.ProviderAccountID)
	if err != nil {
		return s.failInventoryJob(ctx, &job, err)
	}
	if job.RemoteBucket == "" {
		job.RemoteBucket = account.Bucket
	}
	if job.RemoteBucket == "" {
		return s.failInventoryJob(ctx, &job, fmt.Errorf("remote bucket is not configured"))
	}
	lister, ok := adapter.(provider.ObjectLister)
	if !ok {
		return s.failInventoryJob(ctx, &job, fmt.Errorf("%w: %s", ErrProviderCapabilityUnsupported, account.Kind))
	}
	locate, err := s.blobLocator(ctx)
	if err != nil {
		return s.failInventoryJob(ctx, &job, err)
	}
	// Also after a failure: what was imported stays.
	defer func() { s.reportPlacedImport(context.WithoutCancel(ctx), job) }()
	seen := map[string]struct{}{}
	token := ""
	for {
		listedAt := time.Now().UTC().Add(-inventoryListingSkew)
		page, err := lister.ListObjects(ctx, account, job.RemoteBucket, job.Prefix, token, 1000)
		if err != nil {
			return s.failInventoryJob(ctx, &job, err)
		}
		for _, remote := range page.Objects {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			seen[remote.Key] = struct{}{}
			// BucketMux's own blobs are not objects of the bucket.
			if provider.IsInternalBlobKey(remote.Key) {
				continue
			}
			job.DiscoveredObjects++
			imported, err := s.importRemoteObject(ctx, job, account, remote, listedAt, locate)
			if err != nil {
				return s.failInventoryJob(ctx, &job, err)
			}
			if imported {
				job.ImportedObjects++
			}
		}
		_ = s.Store.UpdateInventoryJob(ctx, job)
		if page.NextContinuationToken == "" || page.NextContinuationToken == token {
			break
		}
		token = page.NextContinuationToken
	}
	if job.Mode == domain.InventoryModeReconcile {
		listedNamespaces := map[string]map[string]struct{}{}
		startAfter := ""
		for {
			indexed, err := s.Store.ListObjectsAfter(ctx, job.Bucket, job.Prefix, startAfter, 1000)
			if err != nil {
				return s.failInventoryJob(ctx, &job, err)
			}
			for _, object := range indexed {
				if object.ProviderAccountID != account.ID {
					continue
				}
				present := seen
				// A generated key does not share the prefix of its object
				// key, so its namespace is listed separately.
				if provider.IsGeneratedBlobKey(object.RemoteKey) {
					listed, ok := listedNamespaces[object.RemoteBucket]
					if !ok {
						listed, err = listRemoteKeys(ctx, lister, account, object.RemoteBucket, provider.BlobKeyNamespace(job.Bucket))
						if err != nil {
							return s.failInventoryJob(ctx, &job, err)
						}
						listedNamespaces[object.RemoteBucket] = listed
					}
					present = listed
				}
				if _, ok := present[object.RemoteKey]; !ok {
					job.MissingObjects++
				}
			}
			if len(indexed) < 1000 {
				break
			}
			startAfter = indexed[len(indexed)-1].Key
		}
	}
	job.Status = domain.InventoryStatusCompleted
	job.FinishedAt = time.Now().UTC()
	job.LastError = ""
	return s.Store.UpdateInventoryJob(ctx, job)
}

// reportPlacedImport raises an alert when an import indexed objects that do not
// meet the placement of their bucket: primaries on a provider that is no shard,
// or primaries without their copies. An import only indexes what exists, often
// in bulk and without a checksum to verify a copy against, so it queues none.
func (s *Service) reportPlacedImport(ctx context.Context, job domain.InventoryJob) {
	if job.ImportedObjects == 0 {
		return
	}
	bucket, err := s.Store.GetBucket(ctx, job.Bucket)
	if err != nil {
		s.recordWorkerFailure("inventory", err)
		return
	}
	if bucket.Placement == nil {
		return
	}
	alert := domain.Alert{DedupeKey: offShardAlertKey(job.Bucket, job.ProviderAccountID), Type: domain.AlertTypePlacementOffShard, Severity: domain.AlertSeverityWarning, ProviderAccountID: job.ProviderAccountID, Bucket: job.Bucket}
	alert.Message = fmt.Sprintf("inventory %s indexed %d object(s) of bucket %q on provider %q, which is not a shard of its placement: they stay there, without copies, until they are moved to a shard or rewritten", job.ID, job.ImportedObjects, job.Bucket, job.ProviderAccountID)
	if slices.Contains(bucket.Placement.ShardIDs(), job.ProviderAccountID) {
		targets := bucket.Placement.ReplicaTargets(job.ProviderAccountID)
		if len(targets) == 0 {
			return
		}
		alert.DedupeKey, alert.Type = "placement-missing-copies:"+job.Bucket+":"+job.ProviderAccountID, domain.AlertTypePlacementMissingCopies
		alert.Message = fmt.Sprintf("inventory %s indexed %d object(s) of bucket %q on provider %q without the copies that its placement asks for on %s: an import queues none; add them with a copy migration to each target, or rewrite the objects", job.ID, job.ImportedObjects, job.Bucket, job.ProviderAccountID, strings.Join(targets, ", "))
	}
	log.Printf("placement: %s", alert.Message)
	s.raiseAlert(ctx, alert)
}

// importRemoteObject indexes a listed blob as a new object. It only inserts
// unknown keys, and never a blob that the index or a pending cleanup already
// refers to, so managed rows are never repointed and no byte is counted twice.
func (s *Service) importRemoteObject(ctx context.Context, job domain.InventoryJob, account domain.ProviderAccount, remote domain.ProviderObject, listedAt time.Time, locate func(domain.ObjectRecord) string) (bool, error) {
	if time.Since(listedAt) > store.BlobTombstoneRetention/2 {
		return false, fmt.Errorf("listing is too old to be imported safely")
	}
	if _, err := s.Store.GetObject(ctx, job.Bucket, remote.Key); !errors.Is(err, store.ErrNotFound) {
		return false, err
	}
	location := locate(domain.ObjectRecord{Bucket: job.RemoteBucket, ProviderAccountID: account.ID, RemoteBucket: job.RemoteBucket, RemoteKey: remote.Key})
	referenced, err := s.blobReferenced(ctx, locate, location, remote.Key, false, nil)
	if err != nil || referenced {
		return false, err
	}
	createdAt := remote.LastModified
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	return s.Store.ImportObject(ctx, domain.ObjectRecord{Bucket: job.Bucket, Key: remote.Key, ProviderAccountID: account.ID, RemoteBucket: job.RemoteBucket, RemoteKey: remote.Key, Size: remote.Size, ContentType: remote.ContentType, ETag: remote.ETag, ReplicaStatus: "none", Generation: newGeneration(), CreatedAt: createdAt}, listedAt)
}

func listRemoteKeys(ctx context.Context, lister provider.ObjectLister, account domain.ProviderAccount, bucket, prefix string) (map[string]struct{}, error) {
	keys := map[string]struct{}{}
	token := ""
	for {
		page, err := lister.ListObjects(ctx, account, bucket, prefix, token, 1000)
		if err != nil {
			return nil, err
		}
		for _, object := range page.Objects {
			keys[object.Key] = struct{}{}
		}
		if page.NextContinuationToken == "" || page.NextContinuationToken == token {
			return keys, nil
		}
		token = page.NextContinuationToken
	}
}

func (s *Service) failInventoryJob(ctx context.Context, job *domain.InventoryJob, cause error) error {
	job.Status = domain.InventoryStatusFailed
	job.LastError = cause.Error()
	job.FinishedAt = time.Now().UTC()
	_ = s.Store.UpdateInventoryJob(ctx, *job)
	return cause
}

func (s *Service) providerAccountAndAdapter(ctx context.Context, providerID string) (domain.ProviderAccount, provider.Adapter, error) {
	account, err := s.Store.GetProvider(ctx, strings.TrimSpace(providerID))
	if err != nil {
		return domain.ProviderAccount{}, nil, err
	}
	if !account.Enabled {
		return domain.ProviderAccount{}, nil, fmt.Errorf("provider is disabled")
	}
	return s.providerForReplica(ctx, account)
}

func newInventoryID() string {
	buffer := make([]byte, 8)
	_, _ = rand.Read(buffer)
	return "inv-" + hex.EncodeToString(buffer)
}
