package store

import (
	"context"
	"sync/atomic"
)

type statementCounterKey struct{}

// StatementCounter counts the SQL statements, reads and writes alike and
// including those inside transactions, that run for one context. Transaction
// control is not a statement. It exists so that tests can enforce the statement
// budget of a request; background work does not use the context of a request,
// so it is never counted.
type StatementCounter struct{ statements atomic.Uint64 }

// Statements returns how many statements ran so far.
func (c *StatementCounter) Statements() uint64 { return c.statements.Load() }

// WithStatementCounter returns a context whose statements, and those of the
// contexts derived from it, are counted. Only the embedded database counts them.
func WithStatementCounter(ctx context.Context) (context.Context, *StatementCounter) {
	counter := &StatementCounter{}
	return context.WithValue(ctx, statementCounterKey{}, counter), counter
}

// countStatement costs one context lookup when no counter is attached.
func countStatement(ctx context.Context) {
	if counter, ok := ctx.Value(statementCounterKey{}).(*StatementCounter); ok {
		counter.statements.Add(1)
	}
}
