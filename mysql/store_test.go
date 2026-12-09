package mysql_test

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	"github.com/Ali127Dev/xinbox/internal/testdb"
	"github.com/Ali127Dev/xinbox/mysql"
	"github.com/Ali127Dev/xinbox/storetest"
	_ "github.com/go-sql-driver/mysql"
)

// XINBOX_MYSQL_DSN=root:root@tcp(localhost:53306)/inbox
func open(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("XINBOX_MYSQL_DSN")
	if dsn == "" {
		t.Skip("XINBOX_MYSQL_DSN not set")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestConformance(t *testing.T) {
	db := open(t)
	storetest.Run(t, testdb.Harness(db, testdb.NoRebind, func(table string, cfg storetest.Config) *mysql.Store {
		opts := []mysql.Option{mysql.WithTable(table)}
		if cfg.Ordered {
			opts = append(opts, mysql.WithOrdering())
		}
		return mysql.New(db, opts...)
	}))
}

func TestIdempotencyConformance(t *testing.T) {
	db := open(t)
	storetest.RunIdempotency(t, testdb.NewIdempotency(db, func(table string) *mysql.IdempotencyStore {
		return mysql.NewIdempotencyStore(db, mysql.WithTable(table))
	}))
}

// With clientFoundRows=true MySQL reports a skipped duplicate as one affected
// row; the idempotency store must still detect that the key is taken.
func TestIdempotencyConformanceClientFoundRows(t *testing.T) {
	dsn := os.Getenv("XINBOX_MYSQL_DSN")
	if dsn == "" {
		t.Skip("XINBOX_MYSQL_DSN not set")
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("mysql", dsn+sep+"clientFoundRows=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	storetest.RunIdempotency(t, testdb.NewIdempotency(db, func(table string) *mysql.IdempotencyStore {
		return mysql.NewIdempotencyStore(db, mysql.WithTable(table))
	}))
}
