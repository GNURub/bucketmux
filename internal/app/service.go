package app

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
	"github.com/gnurub/bucketmux/internal/coordination"
	secretcrypto "github.com/gnurub/bucketmux/internal/crypto"
	"github.com/gnurub/bucketmux/internal/domain"
	"github.com/gnurub/bucketmux/internal/provider"
	placement "github.com/gnurub/bucketmux/internal/router"
	"github.com/gnurub/bucketmux/internal/store"
	"github.com/gnurub/bucketmux/internal/wasmplugin"
)

type Service struct {
	Store       *store.Store
	Secrets     *secretcrypto.SecretBox
	Providers   *provider.Registry
	Router      *placement.PlacementRouter
	Config      config.Config
	WASMRuntime wasmplugin.Executor
	// MinMultipartPartBytes overrides the minimum size of non-final multipart
	// parts. Zero means S3MinMultipartPartBytes; only tests set it.
	MinMultipartPartBytes int64

	keyLocks keyedMutex
	// cleanupLock serialises the cleanup batches of each provider in this
	// process. Providers never wait for each other.
	cleanupLock keyedMutex
	// cleanupStalled marks providers whose cleanups outlasted a write that could
	// spill over to another provider. It is cleared when a batch of this process
	// ends.
	cleanupStalled sync.Map
	// sharedStorageAlerted holds when writes last raised the alert of a replica
	// target.
	sharedStorageAlerted sync.Map
	// background tracks the cleanup runs started on behalf of requests. Close
	// cancels closing and waits for them.
	backgroundMu sync.Mutex
	background   sync.WaitGroup
	closed       bool
	closing      context.Context
	beginClose   context.CancelFunc
	bucketMu     sync.Mutex
	// blobIntentRenewEvery overrides how often running uploads renew their
	// write intent.
	blobIntentRenewEvery time.Duration
	// blobCleanupEvery overrides how often the cleanup worker polls.
	blobCleanupEvery time.Duration
	// blobCleanupSettleFor overrides how long a woken cleanup worker gathers
	// further cleanups.
	blobCleanupSettleFor time.Duration
	// reclaimWaitFor and reclaimFallbackWaitFor override how long a write waits
	// for capacity held by pending cleanups, without and with another provider
	// that can take it.
	reclaimWaitFor         time.Duration
	reclaimFallbackWaitFor time.Duration
	// onReclaimBaseline, set only by tests, runs before a reclaim reads how many
	// bytes are pending (waiting false) and again before it starts to wait for
	// them, to interleave cleanups with it.
	onReclaimBaseline func(waiting bool)
	// onBucketRead, set only by tests, runs between reading a bucket to save it
	// and writing it.
	onBucketRead func()
	// bootstrapRetryDelay overrides how long Bootstrap waits after losing a
	// bucket write; only tests set it.
	bootstrapRetryDelay func(attempt int) time.Duration
	// beforeContentCommit, set only by tests, runs between deciding the copies of
	// content and the index commit that makes it current or moves it.
	beforeContentCommit func()
	// afterObjectChange, set only by tests, runs after an index change
	// committed, to interleave work with multi-step operations.
	afterObjectChange func(store.ObjectChange)
	// multipartTouchEvery overrides how often a transfer renews its multipart
	// upload.
	multipartTouchEvery time.Duration

	Coordinator     coordination.Coordinator
	WorkerLeaseTTL  time.Duration
	HookHTTPClient  *http.Client
	HookRetryDelay  func(attempts int) time.Duration
	hookWorkerWake  chan struct{}
	blobCleanupWake chan struct{}
	migrationWake   chan struct{}
	replicationWake chan struct{}
	inventoryWake   chan struct{}
	repairWake      chan struct{}
	wasmPluginWake  chan struct{}
	workerState     workerRuntimeState
	cancelWorkers   context.CancelFunc
	workerWG        sync.WaitGroup
}

var ErrUploadTooLarge = errors.New("upload exceeds configured size limit")

func NewService(ctx context.Context, cfg config.Config) (*Service, error) {
	cfg.Normalize()
	if err := os.MkdirAll(cfg.Server.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	if err := os.MkdirAll(cfg.Server.MultipartStagingDir, 0o750); err != nil {
		return nil, fmt.Errorf("create multipart staging dir: %w", err)
	}
	db, err := store.OpenConfig(cfg.Store, cfg.Server.DBPath)
	if err != nil {
		return nil, err
	}
	secrets, err := secretcrypto.NewSecretBox(cfg.Server.MasterKey)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	workerCtx, cancelWorkers := context.WithCancel(ctx)
	coordinator := coordination.Coordinator(coordination.NoopCoordinator{})
	if cfg.Coordination.Kind == "redis" {
		coordinator = coordination.NewRedis(coordination.RedisConfig{
			Addr:      cfg.Coordination.Redis.Addr,
			Password:  cfg.Coordination.Redis.Password,
			DB:        cfg.Coordination.Redis.DB,
			KeyPrefix: cfg.Coordination.Redis.KeyPrefix,
		})
	}
	svc := &Service{
		Store:   db,
		Secrets: secrets,
		Providers: provider.NewRegistry(
			provider.Entry(domain.ProviderKindLocal, provider.NewLocalAdapter(cfg.Server.DataDir)),
			provider.Entry(domain.ProviderKindS3Compat, provider.NewS3CompatAdapter()),
			provider.Entry(domain.ProviderKindAzureBlob, provider.NewAzureBlobAdapter()),
			provider.Entry(domain.ProviderKindCloudinary, provider.NewCloudinaryAdapter()),
			provider.Entry(domain.ProviderKindVercelBlob, provider.NewVercelBlobAdapter()),
		),
		Router:      placement.NewPlacementRouter(db),
		Config:      cfg,
		WASMRuntime: wasmplugin.NewRuntime(cfg.Server.DataDir),

		Coordinator:     coordinator,
		WorkerLeaseTTL:  time.Duration(cfg.Coordination.Redis.LeaseTTLSeconds) * time.Second,
		HookHTTPClient:  &http.Client{Timeout: defaultHookTimeout},
		hookWorkerWake:  make(chan struct{}, 1),
		blobCleanupWake: make(chan struct{}, 1),
		migrationWake:   make(chan struct{}, 1),
		replicationWake: make(chan struct{}, 1),
		inventoryWake:   make(chan struct{}, 1),
		repairWake:      make(chan struct{}, 1),
		wasmPluginWake:  make(chan struct{}, 1),
		workerState:     newWorkerRuntimeState(),
		cancelWorkers:   cancelWorkers,
	}
	// Not derived from ctx: cleanups claimed by requests still finish while the
	// server shuts down.
	svc.closing, svc.beginClose = context.WithCancel(context.Background())
	if err := svc.Bootstrap(ctx, cfg); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := svc.Store.RecoverExpiredProviderReservations(ctx, time.Now().UTC()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recover provider reservations: %w", err)
	}
	svc.workerWG.Go(func() {
		svc.StartHookDeliveryWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartMigrationWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartReplicationWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartInventoryWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartRepairWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartLifecycleWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartBlobCleanupWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartQuotaReconciliationWorker(workerCtx)
	})
	svc.workerWG.Go(func() {
		svc.StartMultipartExpiryWorker(workerCtx)
	})
	if cfg.WASMPlugins.Enabled {
		svc.workerWG.Go(func() {
			svc.StartWASMPluginWorker(workerCtx)
		})
	}
	return svc, nil
}

func (s *Service) Close() error {
	if s.cancelWorkers != nil {
		s.cancelWorkers()
	}
	s.workerWG.Wait()
	s.backgroundMu.Lock()
	s.closed = true
	if s.beginClose != nil {
		s.beginClose()
	}
	s.backgroundMu.Unlock()
	s.background.Wait()
	return s.Store.Close()
}

// Bootstrap applies the configured providers and buckets. Providers come first:
// bucket placements are validated against them.
func (s *Service) Bootstrap(ctx context.Context, cfg config.Config) error {
	if err := s.bootstrapProviders(ctx, cfg); err != nil {
		return err
	}
	for _, b := range cfg.Buckets {
		if b.Name == "" {
			continue
		}
		if err := s.bootstrapBucket(ctx, cfg.Providers, b); err != nil {
			return fmt.Errorf("bootstrap bucket %s: %w", b.Name, err)
		}
	}
	return nil
}

// Instances that start together write the same buckets, so Bootstrap retries far
// more often than a request, waiting longer each time. All the waits add up to
// at most about 20 seconds.
const (
	maxBootstrapAttempts     = 50
	firstBootstrapRetryDelay = 5 * time.Millisecond
	maxBootstrapRetryDelay   = 500 * time.Millisecond
)

// bootstrapBackoff is a random wait, so that instances which lost together do
// not collide again, below a ceiling that doubles with each lost attempt.
func bootstrapBackoff(attempt int) time.Duration {
	ceiling := firstBootstrapRetryDelay
	for i := 1; i < attempt && ceiling < maxBootstrapRetryDelay; i++ {
		ceiling *= 2
	}
	return rand.N(min(ceiling, maxBootstrapRetryDelay)) + 1
}

// waitBootstrapRetry waits before the retry that follows a lost attempt. It
// returns early with the error of ctx when that ends.
func (s *Service) waitBootstrapRetry(ctx context.Context, attempt int) error {
	delayFor := bootstrapBackoff
	if s.bootstrapRetryDelay != nil {
		delayFor = s.bootstrapRetryDelay
	}
	timer := time.NewTimer(delayFor(attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// bootstrapBucket applies a configured bucket over the stored one, and writes
// only when that changes it. The write is conditional on what was read, so that
// it cannot bring back settings that another instance changed or removed
// meanwhile. fileProviders are the providers of the same configuration.
func (s *Service) bootstrapBucket(ctx context.Context, fileProviders []config.ProviderConfig, b config.BucketConfig) error {
	for attempt := 1; ; attempt++ {
		bucket, err := s.Store.GetBucket(ctx, b.Name)
		missing := errors.Is(err, store.ErrNotFound)
		if err != nil && !missing {
			return fmt.Errorf("load: %w", err)
		}
		if missing {
			bucket = domain.Bucket{Name: b.Name}
		}
		// applyBucketConfig replaces the fields it changes and never edits them
		// in place, so stored keeps what was read.
		stored := bucket
		if err := s.applyBucketConfig(ctx, &bucket, fileProviders, b); err != nil {
			return err
		}
		if !missing {
			unchanged, err := store.SameBucketSettings(stored, bucket)
			if err != nil || unchanged {
				return err
			}
		}
		if s.onBucketRead != nil {
			s.onBucketRead()
		}
		write := s.Store.UpdateBucket
		if missing {
			write = s.Store.CreateBucket
		}
		written, err := write(ctx, bucket)
		if err != nil || written {
			return err
		}
		if attempt >= maxBootstrapAttempts {
			return fmt.Errorf("%w: the bucket kept changing", store.ErrBucketChanged)
		}
		if err := s.waitBootstrapRetry(ctx, attempt); err != nil {
			return err
		}
	}
}

// applyBucketConfig sets on bucket what the configuration mentions.
func (s *Service) applyBucketConfig(ctx context.Context, bucket *domain.Bucket, fileProviders []config.ProviderConfig, b config.BucketConfig) error {
	persistedLock := bucket.ObjectLockEnabled
	if err := s.bootstrapReplication(ctx, bucket, fileProviders, b); err != nil {
		return err
	}
	if b.VersioningEnabled != nil {
		bucket.VersioningEnabled = *b.VersioningEnabled
	}
	if b.TrashEnabled != nil {
		bucket.TrashEnabled = *b.TrashEnabled
	}
	if b.TrashRetentionDays != nil {
		bucket.TrashRetentionDays = *b.TrashRetentionDays
	}
	if b.ObjectLockEnabled != nil {
		bucket.ObjectLockEnabled = *b.ObjectLockEnabled
	}
	if b.DefaultRetentionMode != nil {
		bucket.DefaultRetentionMode = strings.ToUpper(*b.DefaultRetentionMode)
	}
	if b.DefaultRetentionDays != nil {
		bucket.DefaultRetentionDays = *b.DefaultRetentionDays
	}
	// Object lock is never disabled and always implies versioning. Resolve
	// contradictions in that direction instead of refusing to start.
	if persistedLock && !bucket.ObjectLockEnabled {
		log.Printf("bootstrap bucket %s: keeping object lock enabled; it cannot be disabled", b.Name)
		bucket.ObjectLockEnabled = true
	}
	if bucket.ObjectLockEnabled && !bucket.VersioningEnabled {
		log.Printf("bootstrap bucket %s: enabling versioning because object lock requires it", b.Name)
		bucket.VersioningEnabled = true
	}
	// Only values this configuration sets are refused. Bad values already
	// stored make uploads fail instead of stopping the service.
	if b.DefaultRetentionMode != nil || b.DefaultRetentionDays != nil {
		if err := domain.ValidateDefaultRetention(bucket.DefaultRetentionMode, bucket.DefaultRetentionDays); err != nil {
			return err
		}
	}
	if b.LifecycleRules != nil {
		bucket.LifecycleRules = make([]domain.LifecycleRule, 0, len(b.LifecycleRules))
		for _, rule := range b.LifecycleRules {
			bucket.LifecycleRules = append(bucket.LifecycleRules, domain.LifecycleRule{ID: rule.ID, Prefix: rule.Prefix, ExpireAfterDays: rule.ExpireAfterDays, PurgeTrashAfterDays: rule.PurgeTrashAfterDays, Enabled: rule.Enabled})
		}
	}
	return nil
}

// bootstrapReplication applies the replication settings of a configured bucket:
// its placement, or the legacy targets.
func (s *Service) bootstrapReplication(ctx context.Context, bucket *domain.Bucket, fileProviders []config.ProviderConfig, b config.BucketConfig) error {
	if b.Placement != nil {
		placement := b.Placement.Domain()
		if len(b.ReplicationProviderIDs) > 0 {
			return fmt.Errorf("placement: set replication_provider_ids or placement, not both")
		}
		// What stored providers did since a placement was stored must leave the
		// admin API up to fix it. So only a file that is invalid by itself, or a
		// bucket without a placement to fall back on, stops the startup.
		unchanged := placement.Equal(bucket.Placement)
		if !unchanged {
			if err := s.validatePlacement(ctx, placement); err != nil {
				file := config.Config{Server: config.ServerConfig{DataDir: s.Config.Server.DataDir}, Providers: fileProviders}
				if bucket.Placement == nil || !errors.Is(err, ErrInvalidBucketState) || file.CheckBucketPlacement(b) != nil {
					return fmt.Errorf("placement: %w", err)
				}
				log.Printf("WARNING: bootstrap bucket %s: THE PLACEMENT OF THE CONFIGURATION FILE IS NOT APPLIED, keeping the stored placement: %v; update the file or fix the provider accounts", b.Name, err)
				return nil
			}
		}
		accounts, err := s.placementAccounts(ctx)
		if err != nil {
			return err
		}
		if unchanged {
			problems := domain.CheckPlacementProviders(placement, accounts, s.Config.Server.DataDir, true)
			if err := placement.Validate(); err != nil {
				problems = append(problems, err.Error())
			}
			for _, problem := range problems {
				log.Printf("WARNING: bootstrap bucket %s: the stored placement is no longer valid: %s; fix the provider accounts or the placement", b.Name, problem)
			}
		}
		targets := placement.ReplicaProviders()
		replaced := domain.Bucket{Placement: bucket.Placement, ReplicationProviderIDs: bucket.ReplicationProviderIDs}
		losses := domain.ProtectionLosses(replaced, domain.Bucket{Placement: placement, ReplicationProviderIDs: targets})
		// A new strategy or weight loses no protection, but still undoes what
		// the store has.
		if rewrites := bucket.Placement != nil && !unchanged; rewrites || len(losses) > 0 {
			what := "replication targets"
			if bucket.Placement != nil {
				what = "placement"
			}
			lost := ""
			if len(losses) > 0 {
				lost = ". Lost: " + strings.Join(losses, "; ")
			}
			log.Printf("WARNING: bootstrap bucket %s: the configuration file replaces the stored %s and is authoritative, also over changes made through the admin API or CLI; update the file to keep them%s", b.Name, what, lost)
		}
		bucket.Placement, bucket.ReplicationProviderIDs, bucket.ReplicationEnabled = placement, targets, len(targets) > 0
		for _, warning := range domain.PlacementWarnings(placement, accounts, s.Config.Server.DataDir) {
			log.Printf("bootstrap bucket %s: placement: %s", b.Name, warning)
		}
		return nil
	}
	if bucket.Placement != nil {
		// The file never removes or contradicts a stored placement.
		if b.ReplicationProviderIDs != nil && !sameElements(normalizeProviderIDs(b.ReplicationProviderIDs), bucket.ReplicationProviderIDs) {
			log.Printf("bootstrap bucket %s: replication_provider_ids is ignored: the stored placement determines the replication targets; remove it through the admin API first", b.Name)
		}
		return nil
	}
	// Targets the file does not mention keep what the admin API set; an
	// explicit empty list clears them.
	if b.ReplicationProviderIDs != nil {
		bucket.ReplicationProviderIDs = normalizeProviderIDs(b.ReplicationProviderIDs)
		bucket.ReplicationEnabled = len(bucket.ReplicationProviderIDs) > 0
	}
	bucket.ReplicationEnabled = bucket.ReplicationEnabled || b.ReplicationEnabled
	return nil
}

func (s *Service) bootstrapProviders(ctx context.Context, cfg config.Config) error {
	for _, p := range cfg.Providers {
		enabled := true
		if p.Enabled != nil {
			enabled = *p.Enabled
		}
		stored, err := s.Store.GetProvider(ctx, p.ID)
		exists := err == nil
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("load provider %s: %w", p.ID, err)
		}
		// A file without a secret keeps the stored one.
		secretEncrypted := ""
		if exists {
			secretEncrypted = stored.SecretEncrypted
		}
		if p.SecretKey != "" {
			secretEncrypted, err = s.Secrets.Encrypt(p.SecretKey)
			if err != nil {
				return fmt.Errorf("encrypt provider %s secret: %w", p.ID, err)
			}
		}
		if p.Settings == nil {
			p.Settings = map[string]string{}
		}
		account := domain.ProviderAccount{
			ID:              p.ID,
			Name:            p.Name,
			Kind:            domain.ProviderKind(p.Kind),
			Endpoint:        p.Endpoint,
			Region:          p.Region,
			Bucket:          p.Bucket,
			AccessKey:       p.AccessKey,
			SecretEncrypted: secretEncrypted,
			CapacityBytes:   p.CapacityBytes,
			Priority:        p.Priority,
			Enabled:         enabled,
			Settings:        p.Settings,
		}
		keepVercelAccess(&account, stored)
		if err := s.Store.UpsertProvider(ctx, account); err != nil {
			return fmt.Errorf("bootstrap provider %s: %w", p.ID, err)
		}
		if exists && !stored.Enabled && enabled {
			s.wakeReplicas(ctx, p.ID)
			s.resolvePlacementTargetAlerts(ctx, p.ID)
		}
	}
	return nil
}

func (s *Service) PutObject(ctx context.Context, input domain.PutObjectInput, body io.Reader) (domain.ObjectRecord, error) {
	if input.Size > s.Config.Server.MaxUploadBytes {
		return domain.ObjectRecord{}, fmt.Errorf("%w: maximum is %d bytes", ErrUploadTooLarge, s.Config.Server.MaxUploadBytes)
	}
	if (input.RetentionMode == "") != input.RetainUntil.IsZero() {
		return domain.ObjectRecord{}, fmt.Errorf("%w: retention mode and retain-until date must be set together", ErrInvalidObjectLockRequest)
	}
	if input.RetentionMode != "" && !validRetentionMode(input.RetentionMode) {
		return domain.ObjectRecord{}, fmt.Errorf("%w: retention mode must be GOVERNANCE or COMPLIANCE", ErrInvalidObjectLockRequest)
	}
	if input.RetentionMode != "" && !input.RetainUntil.After(time.Now().UTC()) {
		return domain.ObjectRecord{}, fmt.Errorf("%w: retain-until date must be in the future", ErrInvalidObjectLockRequest)
	}
	if !domain.StorableRetainUntil(input.RetainUntil) && !input.RetainUntil.IsZero() {
		return domain.ObjectRecord{}, fmt.Errorf("%w: retain-until date is out of range", ErrInvalidObjectLockRequest)
	}
	spool, cleanup, err := s.spoolUpload(body)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	defer cleanup()
	// The body is spooled before locking so that a slow client never blocks
	// other writers of the same key.
	unlock, err := s.keyLocks.lock(ctx, input.Bucket, input.Key)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	defer unlock()
	// Bucket settings are read under the lock: they may change during a long
	// upload.
	bucket, err := s.ensureBucket(ctx, input.Bucket)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	existing, isNewObject, err := s.loadWritableObject(ctx, bucket, input.Key)
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if err := checkWriteCondition(input.Condition, existing, !isNewObject); err != nil {
		return domain.ObjectRecord{}, err
	}
	replacedNull, err := s.replacedNullVersion(ctx, bucket, input.Key, DeleteObjectOptions{})
	if err != nil {
		return domain.ObjectRecord{}, err
	}
	if bucket.ObjectLockEnabled && input.RetentionMode == "" {
		// Stored settings that cannot be applied must not yield an unprotected
		// object.
		if err := domain.ValidateDefaultRetention(bucket.DefaultRetentionMode, bucket.DefaultRetentionDays); err != nil {
			return domain.ObjectRecord{}, fmt.Errorf("%w: bucket %q: %v", ErrInvalidBucketState, bucket.Name, err)
		}
		if bucket.DefaultRetentionDays > 0 {
			input.RetentionMode = strings.ToUpper(bucket.DefaultRetentionMode)
			input.RetainUntil = time.Now().UTC().AddDate(0, 0, bucket.DefaultRetentionDays)
		}
	}
	if (input.RetentionMode != "" || input.LegalHold) && !bucket.ObjectLockEnabled {
		return domain.ObjectRecord{}, fmt.Errorf("%w: object lock is not enabled for bucket", ErrInvalidObjectLockRequest)
	}
	input.Size = spool.size
	input.ChecksumSHA256 = spool.checksumSHA256
	clientETag := quotedHex(spool.md5)
	if input.ETagOverride != nil {
		clientETag = input.ETagOverride()
	}

	excluded := map[string]bool{}
	var primary domain.ProviderAccount
	var stored domain.StoredObject
	var intent domain.BlobCleanup
	var reservationID string
	// reclaimed: the providers the router found short had their chance before
	// spilling over; shortAwaited: they were waited for as nobody else was left.
	reclaimed, shortAwaited := false, false
	// passedOver are the refused attempts whose cleanups the write may not have
	// waited for, as another provider could still take it.
	var passedOver []placementAttempt
	// One bound covers everything this write waits for pending cleanups.
	waited := &reclaimBudget{}
	// A placement restricts every choice of this write to its shards.
	router := s.Router.For(bucket.Placement)
	for {
		chosen, short, err := router.ChooseWithShortfall(ctx, input, excluded)
		var next placementAttempt
		switch {
		case err == nil && !reclaimed && len(short) > 0:
			reclaimed = true
			if err := s.reclaimCapacity(ctx, waited, reclaimBeforeSpillOver, short, routerChooses(ctx, router, input, excluded, short)); err != nil {
				return domain.ObjectRecord{}, err
			}
			continue
		case err == nil:
			if next, err = s.planAttempt(chosen, input); err != nil {
				return domain.ObjectRecord{}, err
			}
			mode := reclaimOrRefuse
			// The intent is durable together with the reservation.
			reserved, reserveErr := s.reserveCapacity(ctx, waited, func() reclaimMode {
				mode = reclaimModeFor(ctx, router, input, chosen, excluded)
				return mode
			}, next.reservation, next.marginBytes(), next.monthlyLimitBytes(), &next.intent)
			if reserveErr != nil {
				return domain.ObjectRecord{}, fmt.Errorf("reserve provider capacity: %w", reserveErr)
			}
			if !reserved {
				excluded[chosen.ID] = true
				if mode != reclaimOrRefuse {
					passedOver = append(passedOver, next)
				}
				continue
			}
		case errors.Is(err, placement.ErrNoProviderAvailable) && (len(passedOver) > 0 || !shortAwaited && len(short) > 0):
			// Before refusing the write, everything it passed over is waited for.
			var alsoShort []string
			if !shortAwaited {
				alsoShort = short
			}
			if len(alsoShort) > 0 {
				reclaimed, shortAwaited = true, true
			}
			won, reserveErr := s.reclaimPassedOver(ctx, waited, passedOver, alsoShort, routerChooses(ctx, router, input, excluded, alsoShort))
			if reserveErr != nil {
				return domain.ObjectRecord{}, fmt.Errorf("reserve provider capacity: %w", reserveErr)
			}
			if won < 0 {
				if len(alsoShort) > 0 {
					continue
				}
				return domain.ObjectRecord{}, err
			}
			// It stays excluded, so each attempt is reconsidered at most once.
			next = passedOver[won]
			passedOver = slices.Delete(passedOver, won, won+1)
		default:
			return domain.ObjectRecord{}, err
		}
		primary = next.account
		if err := spool.rewind(); err != nil {
			return domain.ObjectRecord{}, err
		}
		stored, intent, err = s.uploadBlob(ctx, primary, next.input, next.intent, func(attempt domain.PutObjectInput) (domain.StoredObject, error) {
			return s.putUploadSpoolOnProvider(ctx, primary, attempt, spool)
		})
		if err != nil {
			s.releaseReservation(ctx, next.reservation.ID)
			s.recordProviderWriteFailure(ctx, primary, err)
			if provider.FailoverEligible(err) {
				excluded[primary.ID] = true
				continue
			}
			return domain.ObjectRecord{}, err
		}
		reservationID = next.reservation.ID
		break
	}
	// From here on, a failure reclaims the new blob and leaves the previously
	// committed object untouched, even if an ambiguous commit error hid a
	// successful one.
	indexed := false
	defer func() {
		if !indexed {
			s.abandonUpload(ctx, reservationID, stored.Size, intent)
		}
	}()
	if stored.ChecksumSHA256 == "" {
		stored.ChecksumSHA256 = input.ChecksumSHA256
	}
	targets, sharedTargets := s.copyTargets(bucket, primary.ID, router.Accounts())
	replicaStatus := "none"
	if len(targets) > 0 {
		replicaStatus = "pending"
	}
	created := time.Now().UTC()
	// A short retention may elapse during a slow upload. Its deadline moves up
	// to the creation time, so that it has simply expired: a deadline before the
	// object it protects marks corruption and stays locked.
	if !input.RetainUntil.IsZero() && input.RetainUntil.Before(created) {
		input.RetainUntil = created
	}
	obj := domain.ObjectRecord{
		Bucket:            input.Bucket,
		Key:               input.Key,
		ProviderAccountID: stored.ProviderAccountID,
		RemoteBucket:      stored.RemoteBucket,
		RemoteKey:         stored.RemoteKey,
		Size:              stored.Size,
		ContentType:       stored.ContentType,
		ETag:              stored.ETag,
		S3ETag:            clientETag,
		ChecksumSHA256:    stored.ChecksumSHA256,
		Headers:           input.Headers,
		Metadata:          input.Metadata,
		Tags:              input.Tags,
		RetentionMode:     input.RetentionMode,
		RetainUntil:       input.RetainUntil,
		LegalHold:         input.LegalHold,
		ReplicaStatus:     replicaStatus,
		Generation:        newGeneration(),
		CreatedAt:         created,
		UpdatedAt:         created,
	}
	if bucket.VersioningEnabled {
		obj.VersionID = randomIdentifier("v-", 12)
	}
	// replaced: the placement changed during the upload.
	replaced := false
	for attempt := 1; ; attempt++ {
		change := store.ObjectChange{Bucket: obj.Bucket, Key: obj.Key, Next: &obj, ReplicaTargets: targets, Placement: &store.PlacementGuard{Expected: bucket.Placement}, IntentID: intent.ID, Reservation: &store.ReservationCommit{ID: reservationID, Bytes: stored.Size}, RemoveVersion: replacedNull}
		if !isNewObject {
			current := existing
			change.Current = &current
			if bucket.VersioningEnabled {
				preserved, add, refresh, err := s.preserveAsVersion(ctx, existing)
				if err != nil {
					return domain.ObjectRecord{}, err
				}
				change.RefreshVersion = refresh
				if add {
					change.AddVersions = append(change.AddVersions, preserved)
				}
			}
		}
		if bucket.VersioningEnabled {
			change.AddVersions = append(change.AddVersions, obj)
		}
		err = s.applyObjectChange(ctx, change)
		if err == nil {
			indexed = true
			break
		}
		// The accepted upload is kept where it is, with the copies the current
		// placement asks of that primary.
		if errors.Is(err, store.ErrPlacementChanged) && attempt < maxCommitAttempts {
			if bucket, err = s.latestReplication(ctx, bucket); err != nil {
				return domain.ObjectRecord{}, err
			}
			var accounts []domain.ProviderAccount
			if accounts, err = s.Store.ListProviders(ctx, false); err != nil {
				return domain.ObjectRecord{}, err
			}
			targets, sharedTargets = s.copyTargets(bucket, primary.ID, accounts)
			obj.ReplicaStatus = "none"
			if len(targets) > 0 {
				obj.ReplicaStatus = "pending"
			}
			replaced = true
			continue
		}
		// A replaced "null" version that disappeared is also a lost race.
		lostRace := errors.Is(err, store.ErrGenerationConflict) || replacedNull != nil && errors.Is(err, store.ErrNotFound)
		if !lostRace || attempt >= maxCommitAttempts {
			return domain.ObjectRecord{}, fmt.Errorf("index object: %w", err)
		}
		// Another writer changed the key. Unconditional writes still win, but
		// protection and preconditions apply to the new state.
		if existing, isNewObject, err = s.loadWritableObject(ctx, bucket, input.Key); err != nil {
			return domain.ObjectRecord{}, err
		}
		if err := checkWriteCondition(input.Condition, existing, !isNewObject); err != nil {
			return domain.ObjectRecord{}, err
		}
		if replacedNull, err = s.replacedNullVersion(ctx, bucket, input.Key, DeleteObjectOptions{}); err != nil {
			return domain.ObjectRecord{}, err
		}
	}
	if len(targets) > 0 {
		signalWorker(s.replicationWake)
	}
	s.alertSharedStorage(ctx, obj.Bucket, primary.ID, sharedTargets)
	if replaced {
		s.alertOffShardCommit(ctx, bucket, obj.Key, primary.ID)
	}
	s.dispatchObjectHook(ctx, domain.HookEventObjectCreated, obj)
	if s.Config.WASMPlugins.Enabled && !input.SkipWASMPipelines {
		if err := s.enqueueWASMPlugins(ctx, domain.WASMPluginEventObjectCreated, obj); err != nil {
			s.recordWorkerFailure("wasm-plugins", fmt.Errorf("enqueue object %s/%s: %w", obj.Bucket, obj.Key, err))
		}
	}
	return obj, nil
}

// loadWritableObject returns the current object of a key and whether the key is
// absent. Anything that prevents reading the object or its lock state aborts the
// write: it could otherwise destroy a protected object.
func (s *Service) loadWritableObject(ctx context.Context, bucket domain.Bucket, key string) (domain.ObjectRecord, bool, error) {
	existing, err := s.Store.GetObject(ctx, bucket.Name, key)
	if errors.Is(err, store.ErrNotFound) {
		return domain.ObjectRecord{}, true, nil
	}
	if err != nil {
		return domain.ObjectRecord{}, false, err
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &existing); err != nil {
		return existing, false, fmt.Errorf("load object lock state: %w", err)
	}
	if err := requireConsistentLockState(bucket); err != nil {
		return existing, false, err
	}
	// A versioned overwrite keeps the protected version; any other overwrite
	// would destroy it.
	if !bucket.VersioningEnabled {
		if err := validateObjectDeletion(existing, DeleteObjectOptions{}); err != nil {
			return existing, false, err
		}
	}
	return existing, false, nil
}

func (s *Service) releaseReservation(ctx context.Context, id string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCleanupTimeout)
	defer cancel()
	if err := s.Store.ReleaseProviderReservation(ctx, id); err != nil {
		s.recordWorkerFailure("quota", fmt.Errorf("release reservation %s: %w", id, err))
	}
}

func (s *Service) GetObject(ctx context.Context, bucket, key string) (io.ReadCloser, domain.ObjectRecord, error) {
	content, err := s.openCurrentObject(ctx, bucket, key, nil)
	return content.Body, content.Object, err
}

func (s *Service) openCurrentObject(ctx context.Context, bucket, key string, selected RangeSelector) (ObjectContent, error) {
	obj, account, err := s.Store.GetObjectWithProvider(ctx, bucket, key)
	if err != nil {
		return ObjectContent{Object: obj}, err
	}
	for {
		content, readErr := s.readCurrentObject(ctx, obj, account, selected)
		if readErr == nil {
			content.Object = asIndexed(content.Object, obj)
			_ = s.Store.HydrateObjectAttributes(ctx, &content.Object)
			return content, nil
		}
		// A concurrent change may have reclaimed the blob that was just looked
		// up; read the new location once it differs.
		latest, latestAccount, err := s.Store.GetObjectWithProvider(ctx, bucket, key)
		if err != nil || sameLocation(latest, obj) {
			return ObjectContent{Object: obj}, readErr
		}
		obj, account = latest, latestAccount
		if ctx.Err() != nil {
			return ObjectContent{Object: obj}, readErr
		}
	}
}

// readCurrentObject reads obj from its primary and from the replicas of the same
// generation, in the order readWithFailover gives them.
func (s *Service) readCurrentObject(ctx context.Context, obj domain.ObjectRecord, account domain.ProviderAccount, selected RangeSelector) (ObjectContent, error) {
	content, err := readWithFailover(readsUnlikely(account, time.Now()), func() (ObjectContent, error) {
		account, adapter, err := s.providerForReplica(ctx, account)
		if err != nil {
			return ObjectContent{}, err
		}
		return readBlob(ctx, adapter, account, obj, obj, selected)
	}, s.replicaCopies(ctx, obj, usableReplica), s.readCopy(ctx, obj, selected))
	if err != nil {
		return ObjectContent{Object: obj}, fmt.Errorf("read primary and replicas: %w", err)
	}
	return content, nil
}

// takesWrites reports whether ReserveProviderCapacity may accept the provider
// now: it is enabled, and has no availability status but an expired pause.
func takesWrites(account domain.ProviderAccount, now time.Time) bool {
	if !account.Enabled {
		return false
	}
	switch account.AvailabilityStatus {
	case "":
		return true
	case "throttled", "unavailable", "credentials":
		return !account.UnavailableUntil.IsZero() && !account.UnavailableUntil.After(now)
	default:
		return false
	}
}

// readsUnlikely reports a provider known to fail for now: after a recent failure
// whose pause still runs, or since a health test that failed, which sets no
// deadline. An exhausted quota only refuses writes.
func readsUnlikely(account domain.ProviderAccount, now time.Time) bool {
	switch account.AvailabilityStatus {
	case "throttled", "unavailable", "credentials":
		return account.UnavailableUntil.IsZero() || account.UnavailableUntil.After(now)
	default:
		return false
	}
}

// replicaCopy is a replica and the provider that holds it.
type replicaCopy struct {
	replica domain.ObjectReplica
	account domain.ProviderAccount
}

// replicaSet are the copies that may serve a record, those on providers that are
// known to fail apart. failures says why other usable replicas cannot be read.
type replicaSet struct {
	ready, down []replicaCopy
	failures    []error
}

// readWithFailover reads from the primary, then from the replicas. Copies on
// providers that are known to fail come after everything else. With primaryDown
// the primary is one of those, tried after the healthy replicas and before the
// others. The error joins the failure of the primary and those of the replicas.
func readWithFailover[T any](primaryDown bool, primary func() (T, error), replicas func() (replicaSet, error), read func(replicaCopy) (T, error)) (T, error) {
	var primaryErr error
	readPrimary := func() (T, bool) {
		result, err := primary()
		primaryErr = err
		return result, err == nil
	}
	if !primaryDown {
		if result, ok := readPrimary(); ok {
			return result, nil
		}
	}
	set, err := replicas()
	failures := set.failures
	if err != nil {
		failures = append(failures, err)
	}
	readFirstOf := func(copies []replicaCopy) (T, bool) {
		for _, candidate := range copies {
			result, err := read(candidate)
			if err == nil {
				return result, true
			}
			failures = append(failures, fmt.Errorf("replica %s: %w", candidate.replica.ProviderAccountID, err))
		}
		var none T
		return none, false
	}
	if result, ok := readFirstOf(set.ready); ok {
		return result, nil
	}
	if primaryDown {
		if result, ok := readPrimary(); ok {
			return result, nil
		}
	}
	if result, ok := readFirstOf(set.down); ok {
		return result, nil
	}
	if len(failures) == 0 {
		failures = []error{errors.New("no completed replicas are available")}
	}
	var none T
	return none, errors.Join(primaryErr, errors.Join(failures...))
}

// replicaCopies lists, when asked to, the replicas that usable accepts for
// record.
func (s *Service) replicaCopies(ctx context.Context, record domain.ObjectRecord, usable replicaFilter) func() (replicaSet, error) {
	return func() (replicaSet, error) {
		var set replicaSet
		replicas, err := s.Store.ListObjectReplicas(ctx, record.Bucket, record.Key)
		if err != nil {
			return set, err
		}
		now := time.Now()
		for _, replica := range replicas {
			if !usable(record, replica) {
				continue
			}
			account, err := s.Store.GetProvider(ctx, replica.ProviderAccountID)
			switch {
			case err != nil:
				set.failures = append(set.failures, fmt.Errorf("replica %s unavailable: %w", replica.ProviderAccountID, err))
			case !account.Enabled:
				set.failures = append(set.failures, fmt.Errorf("replica %s is disabled", replica.ProviderAccountID))
			case readsUnlikely(account, now):
				set.down = append(set.down, replicaCopy{replica: replica, account: account})
			default:
				set.ready = append(set.ready, replicaCopy{replica: replica, account: account})
			}
		}
		return set, nil
	}
}

// readCopy reads the selected content of record from one replica.
func (s *Service) readCopy(ctx context.Context, record domain.ObjectRecord, selected RangeSelector) func(replicaCopy) (ObjectContent, error) {
	return func(source replicaCopy) (ObjectContent, error) {
		account, adapter, err := s.providerForReplica(ctx, source.account)
		if err != nil {
			return ObjectContent{}, err
		}
		return readBlob(ctx, adapter, account, objectRecordForReplica(record, source.replica), record, selected)
	}
}

// headCopy asks one replica about record.
func (s *Service) headCopy(ctx context.Context, record domain.ObjectRecord) func(replicaCopy) (domain.ObjectRecord, error) {
	return func(source replicaCopy) (domain.ObjectRecord, error) {
		account, adapter, err := s.providerForReplica(ctx, source.account)
		if err != nil {
			return record, err
		}
		return adapter.Head(ctx, account, objectRecordForReplica(record, source.replica))
	}
}

func sameLocation(a, b domain.ObjectRecord) bool {
	return a.Generation == b.Generation && a.ProviderAccountID == b.ProviderAccountID && a.RemoteBucket == b.RemoteBucket && a.RemoteKey == b.RemoteKey
}

// usableReplica reports whether replica is a finished copy of the current
// content of primary.
func usableReplica(primary domain.ObjectRecord, replica domain.ObjectReplica) bool {
	if replica.Status != replicaStatusSucceeded || replica.Generation != primary.Generation {
		return false
	}
	return replica.ChecksumSHA256 == "" || primary.ChecksumSHA256 == "" || strings.EqualFold(replica.ChecksumSHA256, primary.ChecksumSHA256)
}

func (s *Service) HeadObject(ctx context.Context, bucket, key string) (domain.ObjectRecord, error) {
	obj, account, err := s.Store.GetObjectWithProvider(ctx, bucket, key)
	if err != nil {
		return obj, err
	}
	head, err := readWithFailover(readsUnlikely(account, time.Now()), func() (domain.ObjectRecord, error) {
		account, adapter, err := s.providerForReplica(ctx, account)
		if err != nil {
			return obj, err
		}
		return adapter.Head(ctx, account, obj)
	}, s.replicaCopies(ctx, obj, usableReplica), s.headCopy(ctx, obj))
	if err != nil {
		return obj, fmt.Errorf("head primary and replicas: %w", err)
	}
	head = asIndexed(head, obj)
	_ = s.Store.HydrateObjectAttributes(ctx, &head)
	return head, nil
}

// replicaFilter reports whether a replica may serve the content of a record.
type replicaFilter func(domain.ObjectRecord, domain.ObjectReplica) bool

// asIndexed completes what a provider or replica reported with what the index
// says about the object. Clients must see the same ETag, size, type, headers and
// modification time from every read path.
func asIndexed(served, index domain.ObjectRecord) domain.ObjectRecord {
	served.S3ETag = index.ClientETag()
	served.Headers = index.Headers
	served.CreatedAt, served.UpdatedAt = index.CreatedAt, index.UpdatedAt
	if index.ContentType != "" {
		served.ContentType = index.ContentType
	}
	if index.Size >= 0 {
		served.Size = index.Size
	}
	return served
}

func objectRecordForReplica(primary domain.ObjectRecord, replica domain.ObjectReplica) domain.ObjectRecord {
	primary.ProviderAccountID = replica.ProviderAccountID
	primary.RemoteBucket = replica.RemoteBucket
	primary.RemoteKey = replica.RemoteKey
	if replica.Size > 0 {
		primary.Size = replica.Size
	}
	if replica.ETag != "" {
		primary.ETag = replica.ETag
	}
	if replica.ChecksumSHA256 != "" {
		primary.ChecksumSHA256 = replica.ChecksumSHA256
	}
	return primary
}

func (s *Service) DeleteObject(ctx context.Context, bucket, key string) error {
	_, err := s.DeleteObjectWithOptions(ctx, bucket, key, DeleteObjectOptions{})
	return err
}

func (s *Service) ListObjects(ctx context.Context, bucket, prefix string, limit int) ([]domain.ObjectRecord, error) {
	return s.ListObjectsAfter(ctx, bucket, prefix, "", limit)
}

// ListObjectsAfter lists an existing bucket. Reads never create buckets.
func (s *Service) ListObjectsAfter(ctx context.Context, bucket, prefix, startAfter string, limit int) ([]domain.ObjectRecord, error) {
	if _, err := s.Store.GetBucket(ctx, bucket); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("%w: %s", ErrNoSuchBucket, bucket)
		}
		return nil, err
	}
	return s.Store.ListObjectsAfter(ctx, bucket, prefix, startAfter, limit)
}

func (s *Service) UpsertProviderFromAdmin(ctx context.Context, account domain.ProviderAccount, secretKey string) error {
	if secretKey != "" {
		encrypted, err := s.Secrets.Encrypt(secretKey)
		if err != nil {
			return err
		}
		account.SecretEncrypted = encrypted
	}
	switch existing, err := s.Store.GetProvider(ctx, account.ID); {
	case err == nil:
		if secretKey == "" {
			account.SecretEncrypted = existing.SecretEncrypted
		}
		keepVercelAccess(&account, existing)
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	validation, err := s.ValidateProvider(ctx, account)
	if err != nil {
		return err
	}
	if account.Enabled && validation.Health.Status != domain.ProviderHealthHealthy {
		return fmt.Errorf("provider cannot be enabled before onboarding succeeds: %s", validation.Health.Message)
	}
	if err := s.Store.UpsertProvider(ctx, account); err != nil {
		return err
	}
	if account.Enabled {
		s.recordProviderHealth(ctx, account, validation.Health)
	}
	return nil
}

// DeleteProvider removes a provider that nothing needs any more and no bucket
// placement names. Its due cleanups run first, so that a provider that was just
// emptied can go.
func (s *Service) DeleteProvider(ctx context.Context, id string) error {
	drain, cancel := context.WithTimeout(ctx, blobCleanupTimeout)
	defer cancel()
	if err := s.drainBlobCleanups(drain, time.Now().UTC(), id); err != nil {
		// Failed cleanups stay pending, which the check below reports.
		s.recordWorkerFailure(blobCleanupWorkerName, err)
	}
	// No placement of this instance may be saved between the check that none
	// names the provider and the delete.
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	return s.Store.DeleteProvider(ctx, id)
}

func (s *Service) putOnProvider(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, body io.Reader) (domain.StoredObject, error) {
	account, err := s.decryptAccount(account)
	if err != nil {
		return domain.StoredObject{}, err
	}
	adapter, ok := s.Providers.Get(account.Kind)
	if !ok {
		return domain.StoredObject{}, fmt.Errorf("provider kind %s is not registered", account.Kind)
	}
	return adapter.Put(ctx, account, input, body)
}

func (s *Service) putUploadSpoolOnProvider(ctx context.Context, account domain.ProviderAccount, input domain.PutObjectInput, spool *uploadSpool) (domain.StoredObject, error) {
	account, err := s.decryptAccount(account)
	if err != nil {
		return domain.StoredObject{}, err
	}
	adapter, ok := s.Providers.Get(account.Kind)
	if !ok {
		return domain.StoredObject{}, fmt.Errorf("provider kind %s is not registered", account.Kind)
	}
	if prepared, ok := adapter.(provider.PreparedPutAdapter); ok {
		return prepared.PutPrepared(ctx, account, input, provider.PreparedUpload{File: spool.file, Size: spool.size, ChecksumSHA256: spool.checksumSHA256})
	}
	return adapter.Put(ctx, account, input, spool.file)
}

func (s *Service) providerForObject(ctx context.Context, obj domain.ObjectRecord) (domain.ProviderAccount, provider.Adapter, error) {
	account, err := s.Store.GetProvider(ctx, obj.ProviderAccountID)
	if err != nil {
		return domain.ProviderAccount{}, nil, err
	}
	return s.providerForReplica(ctx, account)
}

func (s *Service) providerForReplica(ctx context.Context, account domain.ProviderAccount) (domain.ProviderAccount, provider.Adapter, error) {
	account, err := s.decryptAccount(account)
	if err != nil {
		return domain.ProviderAccount{}, nil, err
	}
	adapter, ok := s.Providers.Get(account.Kind)
	if !ok {
		return domain.ProviderAccount{}, nil, fmt.Errorf("provider kind %s is not registered", account.Kind)
	}
	return account, adapter, nil
}

func (s *Service) decryptAccount(account domain.ProviderAccount) (domain.ProviderAccount, error) {
	if account.SecretEncrypted == "" {
		return account, nil
	}
	plain, err := s.Secrets.Decrypt(account.SecretEncrypted)
	if err != nil {
		return account, fmt.Errorf("decrypt provider %s secret: %w", account.ID, err)
	}
	account.SecretKey = plain
	return account, nil
}

func (s *Service) ensureBucket(ctx context.Context, name string) (domain.Bucket, error) {
	bucket, err := s.Store.GetBucket(ctx, name)
	if err == nil {
		return bucket, nil
	}
	if errors.Is(err, store.ErrNotFound) {
		// Insert-if-absent: a concurrent creation must keep its settings.
		if _, err := s.Store.CreateBucket(ctx, domain.Bucket{Name: name}); err != nil {
			return domain.Bucket{}, err
		}
		return s.Store.GetBucket(ctx, name)
	}
	return domain.Bucket{}, err
}

type uploadSpool struct {
	file           *os.File
	size           int64
	checksumSHA256 string
	md5            []byte
}

// quotedHex is the form of an S3 ETag made from a digest.
func quotedHex(digest []byte) string { return `"` + hex.EncodeToString(digest) + `"` }

func (spool *uploadSpool) rewind() error {
	if _, err := spool.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind upload spool: %w", err)
	}
	return nil
}

func (s *Service) spoolUpload(body io.Reader) (*uploadSpool, func(), error) {
	return s.spoolBody(body, s.Config.Server.MaxUploadBytes)
}

func (s *Service) spoolBody(body io.Reader, limit int64) (*uploadSpool, func(), error) {
	file, err := os.CreateTemp(s.Config.Server.DataDir, "bucketmux-upload-*.tmp")
	if err != nil {
		return nil, nil, fmt.Errorf("create upload spool: %w", err)
	}
	cleanup := func() {
		name := file.Name()
		_ = file.Close()
		_ = os.Remove(name)
	}
	hash, md5Hash := sha256.New(), md5.New()
	written, err := io.Copy(file, io.TeeReader(io.LimitReader(body, limit+1), io.MultiWriter(hash, md5Hash)))
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("spool upload: %w", err)
	}
	if written > limit {
		cleanup()
		return nil, nil, fmt.Errorf("%w: maximum is %d bytes", ErrUploadTooLarge, limit)
	}
	spool := &uploadSpool{file: file, size: written, checksumSHA256: hex.EncodeToString(hash.Sum(nil)), md5: md5Hash.Sum(nil)}
	if err := spool.rewind(); err != nil {
		cleanup()
		return nil, nil, err
	}
	return spool, cleanup, nil
}

func replicaTargets(bucket domain.Bucket, primaryProviderID string) []string {
	targets := normalizeProviderIDs(bucket.ReplicationProviderIDs)
	out := make([]string, 0, len(targets))
	for _, id := range targets {
		if id == primaryProviderID {
			continue
		}
		out = append(out, id)
	}
	return out
}

func normalizeProviderIDs(ids []string) []string {
	out := []string{}
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" || slices.Contains(out, id) {
			continue
		}
		out = append(out, id)
	}
	return out
}
