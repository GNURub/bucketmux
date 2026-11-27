package app

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/gnurub/bucketmux/internal/store"
)

const (
	multipartExpiryWorkerName = "multipart-expiry"
	multipartExpiryBatch      = 1000
	// A transfer renews its upload at least this often.
	maxMultipartTouchInterval = time.Hour
)

// multipartUploadTTL is how long an upload without activity is kept, or zero
// when uploads never expire.
func (s *Service) multipartUploadTTL() time.Duration {
	return max(0, time.Duration(s.Config.Server.MultipartUploadTTLHours)*time.Hour)
}

// StartMultipartExpiryWorker removes abandoned multipart uploads. Every
// instance may run it: each removal is decided by the database.
func (s *Service) StartMultipartExpiryWorker(ctx context.Context) {
	ttl := s.multipartUploadTTL()
	if ttl == 0 {
		return
	}
	s.runDurableWorker(ctx, durableWorker{
		name:       multipartExpiryWorkerName,
		interval:   min(ttl/4, time.Hour),
		staleAfter: ttl,
		recover:    s.expireMultipartUploads,
		claim: func(context.Context) (durableWorkItem, bool, error) {
			return durableWorkItem{}, false, nil
		},
	})
}

// RunMultipartExpiry removes the uploads that are abandoned at now.
func (s *Service) RunMultipartExpiry(ctx context.Context, now time.Time) error {
	ttl := s.multipartUploadTTL()
	if ttl == 0 {
		return nil
	}
	return s.expireMultipartUploads(ctx, now.UTC().Add(-ttl))
}

func (s *Service) expireMultipartUploads(ctx context.Context, cutoff time.Time) error {
	ids, err := s.Store.ListMultipartUploadsIdleSince(ctx, cutoff, multipartExpiryBatch)
	if err != nil {
		return fmt.Errorf("list idle multipart uploads: %w", err)
	}
	var failures []error
	for _, id := range ids {
		expired, err := s.Store.ExpireMultipartUpload(ctx, id, cutoff)
		if err != nil {
			failures = append(failures, fmt.Errorf("expire multipart upload %s: %w", id, err))
			continue
		}
		if expired {
			log.Printf("removed multipart upload %s, which had no activity since before %s", id, cutoff.Format(time.RFC3339))
			failures = append(failures, s.removeStagingDirectory(id))
		}
	}
	return errors.Join(append(failures, s.removeOrphanedStaging(ctx, cutoff))...)
}

func (s *Service) removeStagingDirectory(uploadID string) error {
	directory, err := s.multipartUploadDir(uploadID)
	if err != nil {
		return err
	}
	return os.RemoveAll(directory)
}

// removeOrphanedStaging removes directories of uploads that no longer exist:
// those of a process that stopped half way through a removal, or of uploads that
// another instance expired when replicas do not share the staging directory.
// Only directories named like an upload and unchanged since cutoff qualify.
func (s *Service) removeOrphanedStaging(ctx context.Context, cutoff time.Time) error {
	entries, err := os.ReadDir(s.Config.Server.MultipartStagingDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read multipart staging: %w", err)
	}
	var failures []error
	for _, entry := range entries {
		if !entry.IsDir() || !validUploadID(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil || info.ModTime().After(cutoff) {
			continue
		}
		switch _, err := s.Store.GetMultipartUpload(ctx, entry.Name()); {
		case errors.Is(err, store.ErrNotFound):
			failures = append(failures, s.removeStagingDirectory(entry.Name()))
		case err != nil:
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// keepMultipartAlive renews the activity of an upload while a transfer for it
// runs, so that it cannot expire however long that takes. The returned function
// stops the renewal.
func (s *Service) keepMultipartAlive(ctx context.Context, uploadID string) (func(), error) {
	ttl := s.multipartUploadTTL()
	if ttl == 0 {
		return func() {}, nil
	}
	if err := s.Store.TouchMultipartUpload(ctx, uploadID); err != nil {
		return nil, fmt.Errorf("renew multipart upload: %w", err)
	}
	every := s.multipartTouchEvery
	if every <= 0 {
		every = min(ttl/4, maxMultipartTouchInterval)
	}
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Go(func() {
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.Store.TouchMultipartUpload(ctx, uploadID); err != nil && ctx.Err() == nil {
					s.recordWorkerFailure(multipartExpiryWorkerName, fmt.Errorf("renew multipart upload %s: %w", uploadID, err))
				}
			}
		}
	})
	return func() {
		cancel()
		running.Wait()
	}, nil
}
