package pgnotify_test

import (
	"context"
	"database/sql"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/postgres"
	"github.com/Ali127Dev/xinbox/postgres/pgnotify"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestListenValidates(t *testing.T) {
	ctx := context.Background()
	if err := pgnotify.Listen(ctx, "postgres://x", "", func() {}); err == nil {
		t.Fatal("empty channel accepted")
	}
	if err := pgnotify.Listen(ctx, "::not a dsn::", "c", func() {}); err == nil {
		t.Fatal("bad dsn accepted")
	}
}

// XINBOX_POSTGRES_DSN=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
func TestNotifyWakesWorkerOnCommitOnly(t *testing.T) {
	dsn := os.Getenv("XINBOX_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("XINBOX_POSTGRES_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	table := "inbox_notify_" + xinbox.NewID()[24:]
	channel := "xinbox_" + xinbox.NewID()[24:]
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	store := postgres.New(db, postgres.WithTable(table), postgres.WithNotify(channel))
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	var wakes atomic.Int64
	go func() { _ = pgnotify.Listen(ctx, dsn, channel, func() { wakes.Add(1) }) }()
	waitFor(t, func() bool { return wakes.Load() == 1 }) // initial call after LISTEN

	tx, _ := db.BeginTx(ctx, nil)
	if _, err := store.Insert(ctx, tx, xinbox.NewMessage(xinbox.NewID(), "t", "x", nil)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if wakes.Load() != 1 {
		t.Fatal("rolled back insert must not notify")
	}

	tx, _ = db.BeginTx(ctx, nil)
	if _, err := store.Insert(ctx, tx, xinbox.NewMessage(xinbox.NewID(), "t", "x", nil)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return wakes.Load() == 2 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
