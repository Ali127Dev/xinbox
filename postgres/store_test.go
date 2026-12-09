package postgres_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/testdb"
	"github.com/Ali127Dev/xinbox/postgres"
	"github.com/Ali127Dev/xinbox/storetest"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// XINBOX_POSTGRES_DSN=postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable
func open(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("XINBOX_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("XINBOX_POSTGRES_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestConformance(t *testing.T) {
	db := open(t)
	storetest.Run(t, testdb.Harness(db, testdb.Rebind, func(table string, cfg storetest.Config) *postgres.Store {
		opts := []postgres.Option{postgres.WithTable(table)}
		if cfg.Ordered {
			opts = append(opts, postgres.WithOrdering())
		}
		return postgres.New(db, opts...)
	}))
}

func TestIdempotencyConformance(t *testing.T) {
	db := open(t)
	storetest.RunIdempotency(t, testdb.NewIdempotency(db, func(table string) *postgres.IdempotencyStore {
		return postgres.NewIdempotencyStore(db, postgres.WithTable(table))
	}))
}

func TestSchemaQualifiedTable(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS xinbox_it"); err != nil {
		t.Fatal(err)
	}
	table := "xinbox_it." + testdb.TableName("inbox")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	s := postgres.New(db, postgres.WithTable(table))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Insert(ctx, db, xinbox.NewMessage("1", "t", "x", nil)); err != nil || n != 1 {
		t.Fatalf("insert = %d, %v", n, err)
	}
	if got, err := s.Claim(ctx, "w", 10, time.Minute); err != nil || len(got) != 1 {
		t.Fatalf("claim = %v, %v", got, err)
	}
}

func TestDiscardPayloadAndNotify(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	table := testdb.TableName("inbox")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	s := postgres.New(db, postgres.WithTable(table), postgres.WithDiscardPayload(), postgres.WithNotify("xinbox_test"))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	m := xinbox.NewMessage("1", "t", "x", []byte("secret")).WithHeader("h", "v")
	if _, err := s.Insert(ctx, db, m); err != nil {
		t.Fatal(err)
	}
	if out, _, _, err := s.Process(ctx, m, func(context.Context, xinbox.Tx) error { return nil }); err != nil || out != xinbox.OutcomeProcessed {
		t.Fatalf("process = %v, %v", out, err)
	}
	var (
		payload []byte
		headers sql.NullString
	)
	if err := db.QueryRowContext(ctx, "SELECT payload, headers FROM "+table+" WHERE id = '1'").Scan(&payload, &headers); err != nil {
		t.Fatal(err)
	}
	if len(payload) != 0 || headers.Valid {
		t.Fatalf("payload %q headers %v not discarded", payload, headers)
	}
}
