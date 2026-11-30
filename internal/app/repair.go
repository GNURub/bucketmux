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

const repairWorkerInterval = 2 * time.Second
const repairHeartbeatInterval = 30 * time.Second
const repairWorkStaleAfter = 15 * time.Minute

type RepairResult struct {
	Bucket   string `json:"bucket"`
	Key      string `json:"key"`
	Repaired bool   `json:"repaired"`
	Message  string `json:"message"`
}

// RepairObject restores a primary blob that is missing or visibly damaged from a
// verified replica. A provider failure that leaves the primary state unknown is
// returned as is: it is no evidence of corruption.
func (s *Service) RepairObject(ctx context.Context, bucket, key string) (RepairResult, error) {
	object, account, err := s.Store.GetObjectWithProvider(ctx, bucket, key)
	if err != nil {
		return RepairResult{}, err
	}
	decrypted, adapter, err := s.providerForReplica(ctx, account)
	if err != nil {
		return RepairResult{}, fmt.Errorf("check primary object: %w", err)
	}
	head, headErr := adapter.Head(ctx, decrypted, object)
	if headErr != nil && !provider.IsNotFound(headErr) {
		return RepairResult{}, fmt.Errorf("check primary object: %w", headErr)
	}
	if headErr == nil && (head.Size < 0 || head.Size == object.Size) && (head.ChecksumSHA256 == "" || object.ChecksumSHA256 == "" || strings.EqualFold(head.ChecksumSHA256, object.ChecksumSHA256)) {
		return RepairResult{Bucket: bucket, Key: key, Message: "primary object is healthy"}, nil
	}
	if err := s.Store.HydrateObjectAttributes(ctx, &object); err != nil {
		return RepairResult{}, err
	}
	spool, cleanup, checksum, err := s.spoolVerifiedReplica(ctx, object)
	if err != nil {
		return RepairResult{}, fmt.Errorf("no readable replica is available: %w", err)
	}
	defer cleanup()
	input := domain.PutObjectInput{Bucket: object.Bucket, Key: object.Key, Size: object.Size, ContentType: object.ContentType, Metadata: object.Metadata, Tags: object.Tags, ChecksumSHA256: checksum}
	stored, intent, err := s.writeBlob(ctx, account, input, func(attempt domain.PutObjectInput) (domain.StoredObject, error) {
		return s.putOnProvider(ctx, account, attempt, spool.file)
	})
	if err != nil {
		return RepairResult{}, fmt.Errorf("restore primary object: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			s.discardBlob(ctx, intent)
		}
	}()
	// Reclaiming the damaged blob releases its bytes, so the new one is added.
	if err := s.Store.AccountBlobIntent(ctx, intent.ID, stored.Size); err != nil {
		return RepairResult{}, fmt.Errorf("restore primary object: %w", err)
	}
	restored := object
	restored.RemoteBucket = stored.RemoteBucket
	restored.RemoteKey = stored.RemoteKey
	restored.ETag = stored.ETag
	restored.Size = stored.Size
	restored.ChecksumSHA256 = checksum
	if err := verifyBlobContent(ctx, adapter, decrypted, restored, object.Size, checksum); err != nil {
		return RepairResult{}, fmt.Errorf("restore primary object: %w", err)
	}
	var owed, cleanups []string
	var placed domain.Bucket
	var note string
	replaced := false
	for attempt := 1; ; attempt++ {
		if owed, placed, note, err = s.repairedCopies(ctx, bucket, account); err != nil {
			return RepairResult{}, fmt.Errorf("restore primary object: %w", err)
		}
		if s.beforeContentCommit != nil {
			s.beforeContentCommit()
		}
		cleanups, err = s.Store.RelocateObject(ctx, store.Relocation{From: object, To: restored, IntentID: intent.ID, RepointVersions: true, ReplicaTargets: owed, Placement: &store.PlacementGuard{Expected: placed.Placement}})
		if !errors.Is(err, store.ErrPlacementChanged) || attempt >= maxCommitAttempts {
			break
		}
		replaced = true
	}
	if err != nil {
		return RepairResult{}, fmt.Errorf("restore primary object: %w", err)
	}
	committed = true
	if replaced {
		s.alertOffShardCommit(ctx, placed, key, account.ID)
	}
	s.runBlobCleanups(ctx, cleanups)
	if len(owed) > 0 {
		signalWorker(s.replicationWake)
		if err := s.refreshObjectReplicaStatus(ctx, bucket, key); err != nil {
			return RepairResult{}, err
		}
	}
	if note != "" {
		log.Printf("repair %s/%s: %s", bucket, key, note)
		note = "; " + note
	}
	return RepairResult{Bucket: bucket, Key: key, Repaired: true, Message: "primary object restored from a replica" + note}, nil
}

// repairedCopies returns the copies that a repaired primary of a bucket with a
// placement owes, and the bucket that decided them; those it already has stay as
// they are. A repair restores the primary where it is, so the note says when
// that is outside the shards.
func (s *Service) repairedCopies(ctx context.Context, bucketName string, primary domain.ProviderAccount) ([]string, domain.Bucket, string, error) {
	bucket, err := s.Store.GetBucket(ctx, bucketName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, domain.Bucket{}, "", nil
	}
	if err != nil || bucket.Placement == nil {
		return nil, bucket, "", err
	}
	note := ""
	if !slices.Contains(bucket.Placement.ShardIDs(), primary.ID) {
		note = fmt.Sprintf("it stays on %q, which is not a shard of the bucket placement", primary.ID)
	}
	targets, err := s.readCopyTargets(ctx, bucket, primary.ID)
	return targets, bucket, note, err
}

// spoolVerifiedReplica stages the first replica of the current generation whose
// bytes match the recorded size and checksum.
func (s *Service) spoolVerifiedReplica(ctx context.Context, object domain.ObjectRecord) (*uploadSpool, func(), string, error) {
	replicas, err := s.Store.ListObjectReplicas(ctx, object.Bucket, object.Key)
	if err != nil {
		return nil, nil, "", err
	}
	failures := []error{errors.New("no completed replica holds a verifiable copy")}
	for _, replica := range replicas {
		if !usableReplica(object, replica) {
			continue
		}
		expected := object.ChecksumSHA256
		if expected == "" {
			expected = replica.ChecksumSHA256
		}
		if expected == "" {
			failures = append(failures, fmt.Errorf("replica %s has no checksum to verify against", replica.ProviderAccountID))
			continue
		}
		candidate := objectRecordForReplica(object, replica)
		account, adapter, err := s.providerForObject(ctx, candidate)
		if err != nil || !account.Enabled {
			failures = append(failures, fmt.Errorf("replica %s is unavailable: %w", replica.ProviderAccountID, err))
			continue
		}
		body, _, err := adapter.Get(ctx, account, candidate)
		if err != nil {
			failures = append(failures, fmt.Errorf("replica %s: %w", replica.ProviderAccountID, err))
			continue
		}
		// One extra byte exposes a copy that is longer than the object.
		spool, cleanup, err := s.spoolBody(body, object.Size)
		_ = body.Close()
		if err != nil {
			failures = append(failures, fmt.Errorf("replica %s: %w", replica.ProviderAccountID, err))
			continue
		}
		if spool.size != object.Size || !strings.EqualFold(spool.checksumSHA256, expected) {
			cleanup()
			failures = append(failures, fmt.Errorf("replica %s does not match the object checksum", replica.ProviderAccountID))
			continue
		}
		return spool, cleanup, spool.checksumSHA256, nil
	}
	return nil, nil, "", errors.Join(failures...)
}

func (s *Service) CreateRepairJob(ctx context.Context, bucket, prefix string) (domain.RepairJob, error) {
	bucket = strings.TrimSpace(bucket)
	prefix = strings.TrimLeft(strings.TrimSpace(prefix), "/")
	if bucket == "" {
		return domain.RepairJob{}, fmt.Errorf("bucket is required")
	}
	if _, err := s.ensureBucket(ctx, bucket); err != nil {
		return domain.RepairJob{}, err
	}
	job := domain.RepairJob{ID: newRepairID(), Bucket: bucket, Prefix: prefix, Status: domain.RepairStatusPending}
	if err := s.Store.CreateRepairJob(ctx, job); err != nil {
		return domain.RepairJob{}, err
	}
	signalWorker(s.repairWake)
	return s.Store.GetRepairJob(ctx, job.ID)
}

func (s *Service) StartRepairWorker(ctx context.Context) {
	s.runDurableWorker(ctx, durableWorker{
		name:              "repair",
		interval:          repairWorkerInterval,
		heartbeatInterval: repairHeartbeatInterval,
		staleAfter:        repairWorkStaleAfter,
		wake:              s.repairWake,
		recover: func(ctx context.Context, cutoff time.Time) error {
			_, err := s.Store.RecoverStaleRepairJobs(ctx, cutoff)
			return err
		},
		claim: func(ctx context.Context) (durableWorkItem, bool, error) {
			job, claimed, err := s.Store.ClaimNextRepairJob(ctx)
			if err != nil || !claimed {
				return durableWorkItem{}, claimed, err
			}
			return durableWorkItem{
				run:       func(ctx context.Context) error { return s.RunRepairJob(ctx, job.ID) },
				heartbeat: func(ctx context.Context) error { return s.Store.TouchRepairJob(ctx, job.ID) },
			}, true, nil
		},
	})
}

func (s *Service) RunRepairJob(ctx context.Context, id string) error {
	job, err := s.Store.GetRepairJob(ctx, id)
	if err != nil {
		return err
	}
	if job.Status == domain.RepairStatusCompleted || job.Status == domain.RepairStatusFailed {
		return nil
	}
	job.Status = domain.RepairStatusRunning
	if err := s.Store.UpdateRepairJob(ctx, job); err != nil {
		return err
	}
	startAfter := ""
	for {
		objects, err := s.Store.ListObjectsAfter(ctx, job.Bucket, job.Prefix, startAfter, 500)
		if err != nil {
			return s.failRepairJob(ctx, &job, err)
		}
		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				return err
			}
			job.CurrentKey = object.Key
			job.CheckedObjects++
			result, repairErr := s.RepairObject(ctx, object.Bucket, object.Key)
			if repairErr != nil {
				job.FailedObjects++
				job.LastError = fmt.Sprintf("%s: %v", object.Key, repairErr)
			} else if result.Repaired {
				job.RepairedObjects++
			}
		}
		if err := s.Store.UpdateRepairJob(ctx, job); err != nil {
			return s.failRepairJob(ctx, &job, err)
		}
		if len(objects) < 500 {
			break
		}
		startAfter = objects[len(objects)-1].Key
	}
	job.Status = domain.RepairStatusCompleted
	job.CurrentKey = ""
	job.FinishedAt = time.Now().UTC()
	return s.Store.UpdateRepairJob(ctx, job)
}

func (s *Service) failRepairJob(ctx context.Context, job *domain.RepairJob, cause error) error {
	job.Status = domain.RepairStatusFailed
	job.LastError = cause.Error()
	job.FinishedAt = time.Now().UTC()
	_ = s.Store.UpdateRepairJob(ctx, *job)
	return cause
}

func newRepairID() string {
	buffer := make([]byte, 8)
	_, _ = rand.Read(buffer)
	return "repair-" + hex.EncodeToString(buffer)
}
