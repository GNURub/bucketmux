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

// heldBuckets returns the bucket part of every lock that is held.
func (m *keyedMutex) heldBuckets() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var held []string
	for id, entry := range m.entries {
		if len(entry.held) > 0 {
			held = append(held, id.bucket)
		}
	}
	return held
}

// tryLock takes the lock only when it is free.
func (m *keyedMutex) tryLock(bucket, key string) (func(), bool) {
	id, entry, release := m.enter(bucket, key)
	select {
	case entry.held <- struct{}{}:
		return func() {
			<-entry.held
			release(id)
		}, true
	default:
		release(id)
		return nil, false
	}
}

// enter returns the entry of a key and the function that gives it up.
func (m *keyedMutex) enter(bucket, key string) (objectKey, *keyedMutexEntry, func(objectKey)) {
	id := objectKey{bucket: bucket, key: key}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries == nil {
		m.entries = map[objectKey]*keyedMutexEntry{}
	}
	entry := m.entries[id]
	if entry == nil {
		entry = &keyedMutexEntry{held: make(chan struct{}, 1)}
		m.entries[id] = entry
	}
	entry.waiters++
	return id, entry, func(id objectKey) {
		m.mu.Lock()
		defer m.mu.Unlock()
		entry.waiters--
		if entry.waiters == 0 {
			delete(m.entries, id)
		}
	}
}

func (m *keyedMutex) lock(ctx context.Context, bucket, key string) (func(), error) {
	id, entry, release := m.enter(bucket, key)
	select {
	case entry.held <- struct{}{}:
		return func() {
			<-entry.held
			release(id)
		}, nil
	case <-ctx.Done():
		release(id)
		return nil, ctx.Err()
	}
}
