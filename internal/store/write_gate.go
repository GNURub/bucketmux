package store

import (
	"context"
	"fmt"
	"time"

	turso "turso.tech/database/tursogo"
)

// tursoBusyTimeout bounds how long a write waits for another writer.
const tursoBusyTimeout = 5 * time.Second

// writeGate admits one writer of this process to the embedded database at a
// time. The database has a single writer anyway, but its Go driver waits for it
// by retrying in a loop: every blocked writer burns a CPU core, keeps a pooled
// connection that readers need, ignores that the lock was freed until its next
// retry, and does not stop when its context ends. Writers queue here instead.
//
// The gate orders only the writers of this process. No other process can write:
// the engine locks the database file, and opening it a second time from another
// process fails. A nil gate admits everyone, which is what PostgreSQL needs.
//
// A goroutine that holds the gate must not enter it again: inside a write
// transaction, every write goes through that transaction.
type writeGate struct {
	turn chan struct{}
	wait time.Duration
}

func newWriteGate(wait time.Duration) *writeGate {
	return &writeGate{turn: make(chan struct{}, 1), wait: wait}
}

// enter waits for the turn of the caller, and returns how to give it up.
func (g *writeGate) enter(ctx context.Context) (leave func(), err error) {
	if g == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	leave = func() { <-g.turn }
	select {
	case g.turn <- struct{}{}:
		return leave, nil
	default:
	}
	timer := time.NewTimer(g.wait)
	defer timer.Stop()
	select {
	case g.turn <- struct{}{}:
		return leave, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("%w: another write held the database for %v", turso.ErrTursoBusy, g.wait)
	}
}
