package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gnurub/bucketmux/internal/config"
)

// countdownContext reports itself canceled from its (alive+1)th Err call on.
// Sweeping alive ends the context at every point where it is checked, without
// timing. Done stays nil, so nothing reacts to it asynchronously.
type countdownContext struct {
	context.Context
	alive atomic.Int64
}

func endsAfter(checks int) *countdownContext {
	ctx := &countdownContext{Context: context.Background()}
	ctx.alive.Store(int64(checks))
	return ctx
}

func (c *countdownContext) Err() error {
	if c.alive.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

const contextSweep = 12

// writeLedger records which writes were acknowledged, to compare them with what
// a reopened database holds.
type writeLedger struct {
	path         string
	acknowledged []string
}

func openLedgerStore(t *testing.T) (*Store, *writeLedger) {
	t.Helper()
	ledger := &writeLedger{path: filepath.Join(t.TempDir(), "ledger.db")}
	s, err := openTurso(ledger.path, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, ledger
}

func (l *writeLedger) record(name string, err error) {
	if err == nil {
		l.acknowledged = append(l.acknowledged, name)
	}
}

// verify requires the reopened database to hold exactly the acknowledged writes:
// none lost, and none reported as failed but committed.
func (l *writeLedger) verify(t *testing.T, s *Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openTurso(l.path, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	rows, err := reopened.query(context.Background(), `SELECT name FROM maintenance_leases`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	stored := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		stored[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var lost []string
	for _, name := range l.acknowledged {
		if !stored[name] {
			lost = append(lost, name)
		}
		delete(stored, name)
	}
	if len(lost) > 0 {
		t.Errorf("%d of %d acknowledged writes are gone after reopen, first %q", len(lost), len(l.acknowledged), lost[0])
	}
	if len(stored) > 0 {
		t.Errorf("%d writes reported as failed were committed", len(stored))
	}
}

// requireUsable fails the test unless the next transaction begins and its write
// is acknowledged.
func requireUsable(t *testing.T, s *Store, ledger *writeLedger, name string) {
	t.Helper()
	err := s.inTx(context.Background(), func(tx *sql.Tx) error {
		_, err := tx.ExecContext(context.Background(), gateTestWrite, name)
		return err
	})
	if err != nil {
		t.Fatalf("transaction %s: %v", name, err)
	}
	ledger.record(name, nil)
}

func TestTursoContextEndingDuringBeginLeavesNoTransaction(t *testing.T) {
	s, ledger := openLedgerStore(t)
	for checks := range contextSweep {
		name := "tx-" + string(rune('a'+checks))
		err := s.inTx(endsAfter(checks), func(tx *sql.Tx) error {
			_, err := tx.ExecContext(context.Background(), gateTestWrite, name)
			return err
		})
		ledger.record(name, err)
		requireUsable(t, s, ledger, "next-"+name)
		statement := "exec-" + name
		_, err = s.exec(context.Background(), gateTestWrite, statement)
		ledger.record(statement, err)
	}
	ledger.verify(t, s)
}

// On a poisoned writer, later statements succeed inside the abandoned
// transaction and disappear with the connection.
func TestTursoWritesAfterAnEndedBeginAreDurable(t *testing.T) {
	s, ledger := openLedgerStore(t)
	for checks := range contextSweep {
		if _, end, err := s.begin(endsAfter(checks)); err == nil {
			end()
		}
		name := "later-" + strconv.Itoa(checks)
		_, err := s.exec(context.Background(), gateTestWrite, name)
		ledger.record(name, err)
	}
	ledger.verify(t, s)
}

func TestTursoReaderBeginWithEndingContextLeavesNoTransaction(t *testing.T) {
	s, _ := openLedgerStore(t)
	for checks := range contextSweep {
		if tx, err := s.db.BeginTx(endsAfter(checks), nil); err == nil {
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback after %d checks: %v", checks, err)
			}
		}
		tx, err := s.db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("next reader transaction after %d checks: %v", checks, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}

// A statement that ran must not be reported as failed because its context ended
// meanwhile: the caller would believe nothing was committed.
func TestTursoStatementsReportWhatTheyDid(t *testing.T) {
	for _, tt := range []struct {
		name  string
		write func(*testing.T, *Store, context.Context, string) error
	}{
		{name: "statement", write: func(_ *testing.T, s *Store, ctx context.Context, name string) error {
			_, err := s.exec(ctx, gateTestWrite, name)
			return err
		}},
		{name: "prepared statement", write: func(t *testing.T, s *Store, ctx context.Context, name string) error {
			statement, err := s.writer.PrepareContext(context.Background(), gateTestWrite)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = statement.Close() }()
			_, err = statement.ExecContext(ctx, name)
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, ledger := openLedgerStore(t)
			for checks := range contextSweep {
				name := "row-" + string(rune('a'+checks))
				ledger.record(name, tt.write(t, s, endsAfter(checks), name))
			}
			if len(ledger.acknowledged) == 0 {
				t.Fatal("no write of the sweep succeeded")
			}
			ledger.verify(t, s)
		})
	}
}

// Real deadlines hit the driver at arbitrary points, including those the
// countdown cannot reach, such as database/sql rolling back on its own.
func TestTursoRandomDeadlinesKeepAcknowledgedWrites(t *testing.T) {
	iterations := 10_000
	if testing.Short() {
		iterations = 2_000
	}
	s, ledger := openLedgerStore(t)
	// Deadlines are drawn around how long one transaction takes here, so that
	// they end inside it on both fast and instrumented builds.
	const samples = 50
	start := time.Now()
	for i := range samples {
		requireUsable(t, s, ledger, "sample-"+strconv.Itoa(i))
	}
	span := min(max(2*time.Since(start)/samples, 50*time.Microsecond), 1200*time.Microsecond)
	budget := time.Now().Add(20 * time.Second)
	for i := 0; i < iterations && time.Now().Before(budget); i++ {
		name := "random-" + strconv.Itoa(i)
		ctx, cancel := context.WithTimeout(context.Background(), rand.N(span))
		var err error
		switch i % 3 {
		case 0:
			_, err = s.exec(ctx, gateTestWrite, name)
		case 1:
			err = s.inTx(ctx, func(tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, gateTestWrite, name)
				return err
			})
		default:
			err = s.inTx(ctx, func(tx *sql.Tx) error {
				_, err := tx.ExecContext(context.Background(), gateTestWrite, name)
				return err
			})
		}
		ledger.record(name, err)
		if tx, err := s.db.BeginTx(ctx, nil); err == nil {
			_ = tx.Rollback()
		}
		cancel()
		requireUsable(t, s, ledger, "after-"+name)
		tx, err := s.db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("reader transaction after iteration %d: %v", i, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	ledger.verify(t, s)
}

// BEGIN runs without the caller's cancellation, so it must not wait for a lock.
func TestTursoBeginDoesNotWaitForTheWriteLock(t *testing.T) {
	s := openGateTestStore(t, 4)
	holdWriteTransaction(t, s)
	start := time.Now()
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(start); waited > tursoBusyTimeout/5 {
		t.Errorf("BEGIN waited %v while another connection held the write lock", waited)
	}
}

// A script that ends inside a transaction would otherwise acknowledge writes
// that are never committed.
func TestTursoRefusesAStatementThatLeavesATransactionOpen(t *testing.T) {
	for _, tt := range []struct{ name, query string }{
		{name: "bare begin", query: `BEGIN`},
		{name: "script", query: `BEGIN; INSERT INTO maintenance_leases (name, leased_until, updated_at) VALUES ('open', '', '')`},
		{name: "failing script", query: `BEGIN; INSERT INTO no_such_table VALUES (1)`},
		{name: "savepoint", query: `  savepoint abandoned`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, ledger := openLedgerStore(t)
			if _, err := s.exec(context.Background(), tt.query); err == nil {
				t.Error("a statement that left a transaction open succeeded")
			}
			_, err := s.exec(context.Background(), gateTestWrite, "later")
			if err != nil {
				t.Fatalf("later write: %v", err)
			}
			ledger.record("later", nil)
			requireUsable(t, s, ledger, "later-transaction")
			ledger.verify(t, s)
		})
	}
}

// fakeDriver injects the transaction failures the real engine cannot be made to
// produce on demand, and tracks which connections were reused.
type fakeDriver struct {
	fail    map[string]bool
	opened  []*fakeConn
	openRow int
}

type fakeConn struct {
	driver     *fakeDriver
	statements []string
	inTx       bool
	closed     bool
}

func (d *fakeDriver) Open(string) (driver.Conn, error) {
	conn := &fakeConn{driver: d}
	d.opened = append(d.opened, conn)
	return conn, nil
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *fakeConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, errors.New("unused")
}
func (c *fakeConn) Close() error { c.closed = true; return nil }
func (c *fakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *fakeConn) Ping(context.Context) error { return nil }
func (c *fakeConn) Commit() error              { return c.run("COMMIT") }
func (c *fakeConn) Rollback() error            { return c.run("ROLLBACK") }
func (c *fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if err := c.run("BEGIN"); err != nil {
		return nil, err
	}
	return c, nil
}

// run keeps the transaction open when a statement fails, as the engine does for
// a COMMIT that finds the database busy.
func (c *fakeConn) run(statement string) error {
	c.statements = append(c.statements, statement)
	if statement == "BEGIN" && c.inTx {
		return errors.New("cannot start a transaction within a transaction")
	}
	if c.driver.fail[statement] {
		delete(c.driver.fail, statement)
		if statement == "BEGIN" {
			c.inTx = true
		}
		return errors.New("injected " + statement + " failure")
	}
	switch statement {
	case "BEGIN":
		c.inTx = true
	case "COMMIT", "ROLLBACK":
		c.inTx = false
	}
	return nil
}

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if err := c.run(query); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (c *fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.driver.openRow++
	return &fakeRows{driver: c.driver}, nil
}

type fakeRows struct{ driver *fakeDriver }

func (r *fakeRows) Columns() []string         { return nil }
func (r *fakeRows) Close() error              { r.driver.openRow--; return nil }
func (r *fakeRows) Next([]driver.Value) error { return io.EOF }

func TestTursoDiscardsConnectionsWhoseTransactionStateIsUnknown(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name, fail string
		use        func(*sql.DB) error
	}{
		{name: "failed begin", fail: "BEGIN", use: func(db *sql.DB) error {
			_, err := db.BeginTx(ctx, nil)
			return err
		}},
		{name: "failed commit", fail: "COMMIT", use: func(db *sql.DB) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return nil
			}
			return tx.Commit()
		}},
		{name: "failed rollback", fail: "ROLLBACK", use: func(db *sql.DB) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return nil
			}
			return tx.Rollback()
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeDriver{fail: map[string]bool{}}
			db := sql.OpenDB(&tursoConnector{driver: fake, dsn: "fake"})
			defer func() { _ = db.Close() }()
			db.SetMaxOpenConns(1)
			if err := db.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
			fake.fail[tt.fail] = true
			if err := tt.use(db); err == nil || !strings.Contains(err.Error(), "injected") {
				t.Fatalf("error = %v, want the injected failure", err)
			}
			if !fake.opened[0].closed {
				t.Error("the connection was kept")
			}
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("next transaction: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Discarding is for unknown state only: an ordinary failed statement or a rolled
// back transaction keeps the connection.
func TestTursoKeepsCleanConnections(t *testing.T) {
	fake := &fakeDriver{fail: map[string]bool{"SELECT broken": true}}
	db := sql.OpenDB(&tursoConnector{driver: fake, dsn: "fake"})
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithCancel(context.Background())
	if _, err := db.ExecContext(ctx, "SELECT broken"); err == nil {
		t.Fatal("injected failure was lost")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = tx.Rollback()
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fake.opened) != 1 {
		t.Errorf("opened %d connections, want 1", len(fake.opened))
	}
	if slices.Contains(fake.opened[0].statements, "COMMIT") {
		t.Error("a canceled transaction was committed")
	}
	if fake.openRow != 0 {
		t.Errorf("%d result sets left open", fake.openRow)
	}
}

// Every connection to :memory: is a database of its own, so the writer and the
// readers would not see each other.
func TestOpenTursoRejectsInMemoryDatabases(t *testing.T) {
	for name, open := range map[string]func() (*Store, error){
		"path": func() (*Store, error) { return OpenTurso(":memory:") },
		"config": func() (*Store, error) {
			return OpenConfig(config.StoreConfig{Kind: "sqlite"}, ":memory:")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := open()
			if err == nil {
				_ = s.Close()
				t.Fatal("opened an in-memory database")
			}
			if !strings.Contains(err.Error(), "in-memory databases are not supported") {
				t.Errorf("error = %v, want one that says in-memory databases are not supported", err)
			}
		})
	}
}
