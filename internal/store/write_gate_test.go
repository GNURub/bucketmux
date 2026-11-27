//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	turso "turso.tech/database/tursogo"
)

const gateTestWrite = `INSERT INTO maintenance_leases (name, leased_until, updated_at) VALUES (?, '', '') ON CONFLICT(name) DO UPDATE SET updated_at = excluded.updated_at`

// holdWriteTransaction starts a transaction that has written, so it owns the
// database write lock, and keeps it until the returned function is called.
func holdWriteTransaction(t *testing.T, s *Store) (commit func()) {
	t.Helper()
	held, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- s.inTx(context.Background(), func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(context.Background(), gateTestWrite, "holder"); err != nil {
				return err
			}
			close(held)
			<-release
			return nil
		})
	}()
	select {
	case <-held:
	case err := <-done:
		t.Fatalf("holding transaction: %v", err)
	}
	var once sync.Once
	commit = func() {
		once.Do(func() {
			close(release)
			if err := <-done; err != nil {
				t.Errorf("commit of the holding transaction: %v", err)
			}
		})
	}
	t.Cleanup(commit)
	return commit
}

func openGateTestStore(t *testing.T, connections int) *Store {
	t.Helper()
	s, err := openTurso(filepath.Join(t.TempDir(), "gate.db"), connections, connections)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func processCPUTime(t *testing.T) time.Duration {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// The engine retries a blocked write in a loop, so a writer that waits inside it
// burns a whole CPU core. Writers of one process must wait outside it.
func TestWaitingTursoWritersDoNotBurnCPU(t *testing.T) {
	for _, tt := range []struct {
		name  string
		write func(*Store, string) error
	}{
		{name: "single statement", write: func(s *Store, name string) error {
			_, err := s.exec(context.Background(), gateTestWrite, name)
			return err
		}},
		{name: "transaction", write: func(s *Store, name string) error {
			return s.inTx(context.Background(), func(tx *sql.Tx) error {
				_, err := tx.ExecContext(context.Background(), gateTestWrite, name)
				return err
			})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := openGateTestStore(t, 4)
			commit := holdWriteTransaction(t, s)
			const waiters = 3
			results := make(chan error, waiters)
			for _, name := range []string{"a", "b", "c"} {
				go func() { results <- tt.write(s, name) }()
			}
			time.Sleep(50 * time.Millisecond)
			const window = 500 * time.Millisecond
			before := processCPUTime(t)
			time.Sleep(window)
			burned := processCPUTime(t) - before
			commit()
			for range waiters {
				if err := <-results; err != nil {
					t.Errorf("waiting write: %v", err)
				}
			}
			// A single spinning writer burns the whole window.
			if burned > window/2 {
				t.Errorf("%d waiting writers burned %v of CPU in %v", waiters, burned, window)
			}
		})
	}
}

func TestWaitingTursoWritersLeaveConnectionsToReaders(t *testing.T) {
	s := openGateTestStore(t, 2)
	commit := holdWriteTransaction(t, s)
	const waiters = 4
	results := make(chan error, waiters)
	for _, name := range []string{"a", "b", "c", "d"} {
		go func() {
			_, err := s.exec(context.Background(), gateTestWrite, name)
			results <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var count int
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM maintenance_leases`).Scan(&count); err != nil {
		t.Errorf("read while writers wait: %v", err)
	}
	commit()
	for range waiters {
		if err := <-results; err != nil {
			t.Errorf("waiting write: %v", err)
		}
	}
}

func TestWaitingTursoWriterStopsWhenItsContextEnds(t *testing.T) {
	s := openGateTestStore(t, 4)
	commit := holdWriteTransaction(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := s.exec(ctx, gateTestWrite, "canceled"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("exec while another transaction writes: %v, want %v", err, context.DeadlineExceeded)
	}
	err := s.inTx(ctx, func(*sql.Tx) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("transaction while another transaction writes: %v, want %v", err, context.DeadlineExceeded)
	}
	commit()
	if _, err := s.exec(context.Background(), gateTestWrite, "after"); err != nil {
		t.Errorf("write after the holder committed: %v", err)
	}
}

// The gate replaces the engine's busy wait, so it keeps its bound and its error.
func TestWaitingTursoWriterGivesUpAfterTheBusyTimeout(t *testing.T) {
	s := openGateTestStore(t, 4)
	if s.writeGate.wait != tursoBusyTimeout {
		t.Fatalf("write wait = %v, want the busy timeout %v", s.writeGate.wait, tursoBusyTimeout)
	}
	s.writeGate.wait = 50 * time.Millisecond
	commit := holdWriteTransaction(t, s)
	if _, err := s.exec(context.Background(), gateTestWrite, "late"); !errors.Is(err, turso.ErrTursoBusy) {
		t.Errorf("exec: %v, want %v", err, turso.ErrTursoBusy)
	}
	commit()
}

// Every way a write ends must let the next writer in.
func TestFailedTursoWritesLetTheNextWriterIn(t *testing.T) {
	s := openGateTestStore(t, 4)
	s.writeGate.wait = 50 * time.Millisecond
	ctx := context.Background()
	failure := errors.New("apply failed")
	if err := s.inTx(ctx, func(*sql.Tx) error { return failure }); !errors.Is(err, failure) {
		t.Fatalf("failed transaction: %v", err)
	}
	if _, err := s.exec(ctx, `INSERT INTO no_such_table VALUES (1)`); err == nil {
		t.Fatal("invalid statement succeeded")
	}
	func() {
		defer func() { _ = recover() }()
		_ = s.inTx(ctx, func(*sql.Tx) error { panic("apply panicked") })
	}()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.inTx(canceled, func(*sql.Tx) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled transaction: %v", err)
	}
	if _, err := s.exec(ctx, gateTestWrite, "next"); err != nil {
		t.Errorf("next write: %v", err)
	}
}

// The writer whose turn it is holds up every other writer, so it must not queue
// for a connection behind readers.
func TestTursoWritersDoNotWaitForReadersToFreeAConnection(t *testing.T) {
	s := openGateTestStore(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for range 2 {
		reader, err := s.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Close() })
	}
	if _, err := s.exec(ctx, gateTestWrite, "statement"); err != nil {
		t.Errorf("write statement while readers hold every connection: %v", err)
	}
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, gateTestWrite, "transaction")
		return err
	})
	if err != nil {
		t.Errorf("write transaction while readers hold every connection: %v", err)
	}
}
