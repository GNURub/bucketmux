package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
)

// tursoConnector initializes connection-local safety settings before a
// connection becomes visible to database/sql. PRAGMA foreign_keys is not a
// database-wide setting in Turso, so running it once on *sql.DB is insufficient
// when the pool opens additional connections. Every connection it hands out is a
// tursoConn.
type tursoConnector struct {
	driver driver.Driver
	dsn    string
}

func newTursoDB(dsn string) (*sql.DB, error) {
	probe, err := sql.Open("turso", dsn)
	if err != nil {
		return nil, err
	}
	underlying := probe.Driver()
	if err := probe.Close(); err != nil {
		return nil, err
	}
	return sql.OpenDB(&tursoConnector{driver: underlying, dsn: dsn}), nil
}

func (c *tursoConnector) Connect(ctx context.Context) (driver.Conn, error) {
	connection, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	engine, ok := connection.(tursoEngineConn)
	if !ok {
		_ = connection.Close()
		return nil, fmt.Errorf("turso driver connection %T lacks a required context interface", connection)
	}
	for _, pragma := range []struct {
		query       string
		description string
	}{
		{query: `PRAGMA foreign_keys = ON`, description: "foreign keys"},
		{query: `PRAGMA synchronous = NORMAL`, description: "normal synchronous mode"},
		{query: fmt.Sprintf(`PRAGMA busy_timeout = %d`, tursoBusyTimeout.Milliseconds()), description: "busy timeout"},
	} {
		if _, err := engine.ExecContext(ctx, pragma.query, nil); err != nil {
			_ = connection.Close()
			return nil, fmt.Errorf("configure Turso %s on pooled connection: %w", pragma.description, err)
		}
	}
	return &tursoConn{engine: engine}, nil
}

func (c *tursoConnector) Driver() driver.Driver { return c.driver }

// tursoEngineConn is what a connection of the Turso driver implements. It has no
// other optional interface; add any new one to tursoConn too.
type tursoEngineConn interface {
	driver.Conn
	driver.ConnPrepareContext
	driver.ConnBeginTx
	driver.ExecerContext
	driver.QueryerContext
}

// tursoConn corrects how the driver treats contexts. The driver runs a
// statement in one blocking call that a context cannot interrupt, but checks the
// context again once the statement has run. A context that ends meanwhile turns
// a success into an error: BEGIN fails and leaves its transaction open, so that
// every later statement of the connection is acknowledged but never committed,
// and an autocommit write is reported as failed although it was committed.
//
// tursoConn therefore looks at the context only before a statement starts. It
// also makes database/sql discard a connection that may be inside a transaction
// nobody owns; closing it rolls that transaction back.
//
// database/sql never uses a driver connection from two goroutines at once, so
// the state needs no lock.
type tursoConn struct {
	engine tursoEngineConn
	// inTx is set while database/sql owns a transaction of this connection.
	inTx bool
	// broken is set once the transaction state of the engine is unknown.
	broken bool
}

var (
	_ tursoEngineConn        = (*tursoConn)(nil)
	_ driver.Pinger          = (*tursoConn)(nil)
	_ driver.Validator       = (*tursoConn)(nil)
	_ driver.SessionResetter = (*tursoConn)(nil)
)

var errTursoTransactionLeftOpen = errors.New("turso: a statement left a transaction open; it is rolled back")

// IsValid and ResetSession also tell database/sql that it may keep the
// connection after rolling back the transaction of an ended context.
func (c *tursoConn) IsValid() bool { return !c.broken && !c.inTx }

func (c *tursoConn) ResetSession(context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	return nil
}

func (c *tursoConn) Close() error { return c.engine.Close() }

// Ping closes its result set, which the driver's own Ping does not.
func (c *tursoConn) Ping(ctx context.Context) error {
	rows, err := c.engine.QueryContext(ctx, `SELECT 1`, nil)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (c *tursoConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx cannot block: BEGIN is deferred and takes no lock. database/sql still
// rolls the transaction back if ctx ends after it started.
func (c *tursoConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if !c.IsValid() {
		return nil, driver.ErrBadConn
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tx, err := c.engine.BeginTx(context.WithoutCancel(ctx), options)
	if err != nil {
		c.broken = true
		return nil, err
	}
	c.inTx = true
	return &tursoTx{conn: c, engine: tx}, nil
}

func (c *tursoConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	countStatement(ctx)
	return c.execute(ctx, query, func(ctx context.Context) (driver.Result, error) {
		return c.engine.ExecContext(ctx, query, args)
	})
}

// execute runs a statement to its end once it has started, so that the result is
// what the engine did. A script therefore does not stop between its statements.
// Waiting for a lock is still bounded by the busy timeout.
func (c *tursoConn) execute(ctx context.Context, query string, run func(context.Context) (driver.Result, error)) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, err := run(context.WithoutCancel(ctx))
	if c.inTx || (err == nil && !mayLeaveTransactionOpen(query)) {
		return result, err
	}
	if c.autocommit() {
		return result, err
	}
	c.broken = true
	if err == nil {
		err = errTursoTransactionLeftOpen
	}
	return nil, err
}

// mayLeaveTransactionOpen reports whether a successful statement could have
// started a transaction: it opens one itself, or it is a script.
func mayLeaveTransactionOpen(query string) bool {
	statement := strings.TrimSpace(query)
	if first := strings.IndexByte(statement, ';'); first >= 0 && first < len(statement)-1 {
		return true
	}
	for _, keyword := range []string{"BEGIN", "SAVEPOINT"} {
		if len(statement) >= len(keyword) && strings.EqualFold(statement[:len(keyword)], keyword) {
			return true
		}
	}
	return false
}

// autocommit asks the engine whether the connection is outside a transaction.
// The driver does not export that state, but BEGIN succeeds only then.
func (c *tursoConn) autocommit() bool {
	for _, statement := range []string{`BEGIN`, `ROLLBACK`} {
		if _, err := c.engine.ExecContext(context.Background(), statement, nil); err != nil {
			return false
		}
	}
	return true
}

// QueryContext passes ctx on: the driver checks it only before preparing, and
// runs nothing until the rows are read.
func (c *tursoConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	countStatement(ctx)
	return c.engine.QueryContext(ctx, query, args)
}

func (c *tursoConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext wraps the statement, which otherwise executes on the engine
// connection and bypasses tursoConn.
func (c *tursoConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	statement, err := c.engine.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	engine, ok := statement.(tursoEngineStmt)
	if !ok {
		_ = statement.Close()
		return nil, fmt.Errorf("turso driver statement %T lacks a required context interface", statement)
	}
	return &tursoStmt{tursoEngineStmt: engine, conn: c, query: query}, nil
}

type tursoEngineStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

type tursoStmt struct {
	tursoEngineStmt
	conn  *tursoConn
	query string
}

func (s *tursoStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	countStatement(ctx)
	return s.conn.execute(ctx, s.query, func(ctx context.Context) (driver.Result, error) {
		return s.tursoEngineStmt.ExecContext(ctx, args)
	})
}

func (s *tursoStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	countStatement(ctx)
	return s.tursoEngineStmt.QueryContext(ctx, args)
}

// tursoTx gives the connection up for good unless the transaction verifiably
// ended: a failed COMMIT or ROLLBACK can leave it open.
type tursoTx struct {
	conn   *tursoConn
	engine driver.Tx
}

func (t *tursoTx) Commit() error { return t.end(t.engine.Commit()) }

func (t *tursoTx) Rollback() error { return t.end(t.engine.Rollback()) }

func (t *tursoTx) end(err error) error {
	t.conn.inTx = false
	if err != nil {
		t.conn.broken = true
	}
	return err
}
