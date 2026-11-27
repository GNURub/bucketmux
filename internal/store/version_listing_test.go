package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gnurub/bucketmux/internal/domain"
)

// interleavingConnector runs a hook once, right before the second read of
// object_versions, as a concurrent writer would between two statements.
type interleavingConnector struct {
	driver.Connector
	mu    sync.Mutex
	reads int
	hook  func()
}

func (c *interleavingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &interleavingConn{Conn: conn, connector: c}, nil
}

type interleavingConn struct {
	driver.Conn
	connector *interleavingConnector
}

func (c *interleavingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	var hook func()
	c.connector.mu.Lock()
	if strings.Contains(query, "FROM object_versions") {
		if c.connector.reads++; c.connector.reads == 2 {
			hook, c.connector.hook = c.connector.hook, nil
		}
	}
	c.connector.mu.Unlock()
	if hook != nil {
		hook()
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *interleavingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func TestVersionsByKeyDoesNotEndWhenABatchIsDeletedMidway(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, key := range []string{"a", "b", "c"} {
		if err := s.PutObjectVersion(t.Context(), domain.ObjectRecord{Bucket: "images", Key: key, VersionID: "v-" + key}); err != nil {
			t.Fatal(err)
		}
	}
	// A second handle plays the concurrent writer.
	writer, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	connector := &interleavingConnector{Connector: &tursoConnector{driver: s.db.Driver(), dsn: path}}
	connector.hook = func() {
		for _, key := range []string{"a", "b"} {
			if err := writer.DeleteObjectVersion(context.Background(), "images", key, "v-"+key); err != nil {
				t.Error(err)
			}
		}
	}
	original := s.db
	s.db = sql.OpenDB(connector)
	t.Cleanup(func() { _ = original.Close() })

	groups, err := s.VersionsByKey(t.Context(), "images", "", "", false, 2)
	if err != nil {
		t.Fatal(err)
	}
	// An empty page tells the caller that no key follows.
	if len(groups) == 0 {
		t.Fatal(`VersionsByKey() is empty although "c" still exists`)
	}
}
