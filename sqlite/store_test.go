package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/internal/testdb"
	"github.com/Ali127Dev/xinbox/sqlite"
	"github.com/Ali127Dev/xinbox/storetest"
	_ "modernc.org/sqlite"
)

func open(t *testing.T) *sql.DB {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "inbox.db") + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestConformance(t *testing.T) {
	db := open(t)
	storetest.Run(t, testdb.Harness(db, testdb.NoRebind, func(table string, cfg storetest.Config) *sqlite.Store {
		opts := []sqlite.Option{sqlite.WithTable(table)}
		if cfg.Ordered {
			opts = append(opts, sqlite.WithOrdering())
		}
		return sqlite.New(db, opts...)
	}))
}

func TestIdempotencyConformance(t *testing.T) {
	db := open(t)
	storetest.RunIdempotency(t, testdb.NewIdempotency(db, func(table string) *sqlite.IdempotencyStore {
		return sqlite.NewIdempotencyStore(db, sqlite.WithTable(table))
	}))
	var _ idempotency.Store = (*sqlite.IdempotencyStore)(nil)
}

func TestQualifiedTableRejected(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	sqlite.WithTable("main.inbox")
}
