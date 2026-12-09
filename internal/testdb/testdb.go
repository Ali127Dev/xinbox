// Package testdb shares setup code between the SQL store tests.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/storetest"
)

var seq atomic.Int64

// TableName returns a table name unique to this test run.
func TableName(prefix string) string {
	return fmt.Sprintf("%s_test_%d_%d", prefix, time.Now().UnixNano()%1e6, seq.Add(1))
}

// SQLStore is the API shared by the SQL inbox stores.
type SQLStore interface {
	storetest.Store
	Insert(ctx context.Context, ex xinbox.Execer, msgs ...xinbox.Message) (int64, error)
	Migrate(ctx context.Context) error
}

// Harness builds a storetest harness for a SQL store. newStore receives the
// unique table name and the requested configuration; rebind converts "?"
// placeholders for the database.
func Harness[S SQLStore](db *sql.DB, rebind func(string) string, newStore func(table string, cfg storetest.Config) S) storetest.Harness[S] {
	effects := map[any]string{}
	return storetest.Harness[S]{
		New: func(t *testing.T, cfg storetest.Config) S {
			t.Helper()
			name := TableName("inbox")
			s := newStore(name, cfg)
			for range 2 { // Migrate must be idempotent
				if err := s.Migrate(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			side := name + "_fx"
			if _, err := db.ExecContext(context.Background(), "CREATE TABLE "+side+" (id VARCHAR(255) NOT NULL)"); err != nil {
				t.Fatal(err)
			}
			effects[any(s)] = side
			t.Cleanup(func() {
				_, _ = db.ExecContext(context.Background(), "DROP TABLE "+name)
				_, _ = db.ExecContext(context.Background(), "DROP TABLE "+side)
			})
			return s
		},
		Insert: func(ctx context.Context, s S, msgs ...xinbox.Message) (int64, error) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return 0, err
			}
			n, err := s.Insert(ctx, tx, msgs...)
			if err != nil {
				_ = tx.Rollback()
				return 0, err
			}
			return n, tx.Commit()
		},
		InsertRolledBack: func(ctx context.Context, s S, msgs ...xinbox.Message) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			if _, err := s.Insert(ctx, tx, msgs...); err != nil {
				_ = tx.Rollback()
				return err
			}
			return tx.Rollback()
		},
		Effect: func(ctx context.Context, s S, tx xinbox.Tx, id string) error {
			_, err := tx.ExecContext(ctx, rebind("INSERT INTO "+effects[any(s)]+" (id) VALUES (?)"), id)
			return err
		},
		Effects: func(ctx context.Context, s S, id string) (int, error) {
			var n int
			err := db.QueryRowContext(ctx, rebind("SELECT COUNT(*) FROM "+effects[any(s)]+" WHERE id = ?"), id).Scan(&n)
			return n, err
		},
	}
}

// IdempotencyStore is the API shared by the SQL idempotency stores.
type IdempotencyStore interface {
	idempotency.Store
	Migrate(ctx context.Context) error
}

// NewIdempotency returns a factory for storetest.RunIdempotency.
func NewIdempotency[S IdempotencyStore](db *sql.DB, newStore func(table string) S) func(t *testing.T) idempotency.Store {
	return func(t *testing.T) idempotency.Store {
		t.Helper()
		name := TableName("idem")
		s := newStore(name)
		for range 2 {
			if err := s.Migrate(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+name) })
		return s
	}
}

// Rebind converts "?" placeholders to "$1", "$2", ...
func Rebind(q string) string {
	out := make([]byte, 0, len(q)+8)
	n := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			n++
			out = append(out, fmt.Sprintf("$%d", n)...)
			continue
		}
		out = append(out, q[i])
	}
	return string(out)
}

// NoRebind keeps "?" placeholders.
func NoRebind(q string) string { return q }
