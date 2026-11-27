package app

import (
	"context"
	"sync"
)

// keyedMutex serializes work per object key inside one process. The zero value
// is ready to use. Guarantees across instances come from conditional database
// writes, never from this lock.
type keyedMutex struct {
	mu      sync.Mutex
	entries map[objectKey]*keyedMutexEntry
}

type objectKey struct{ bucket, key string }

type keyedMutexEntry struct {
	held    chan struct{}
	waiters int
}

func (m *keyedMutex) lock(ctx context.Context, bucket, key string) (func(), error) {
	id := objectKey{bucket: bucket, key: key}
	m.mu.Lock()
	if m.entries == nil {
		m.entries = map[objectKey]*keyedMutexEntry{}
	}
	entry := m.entries[id]
	if entry == nil {
		entry = &keyedMutexEntry{held: make(chan struct{}, 1)}
		m.entries[id] = entry
	}
	entry.waiters++
	m.mu.Unlock()

	release := func() {
		m.mu.Lock()
		entry.waiters--
		if entry.waiters == 0 {
			delete(m.entries, id)
		}
		m.mu.Unlock()
	}
	select {
	case entry.held <- struct{}{}:
		return func() {
			<-entry.held
			release()
		}, nil
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
}
