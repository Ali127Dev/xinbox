// Package postgres is the xinbox inbox store and idempotency-key store for
// PostgreSQL 12+, using database/sql (works with pgx/stdlib and lib/pq).
//
// Claims take a single round trip (UPDATE ... FOR UPDATE SKIP LOCKED), so any
// number of workers on any number of hosts share one table without blocking
// each other. Handlers run in READ COMMITTED transactions.
package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"strconv"
	"strings"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/internal/sqlstore"
)

var (
	//go:embed schema.sql
	schema string
	//go:embed idempotency.sql
	idemSchema string
)

var dialect = sqlstore.Dialect{
	Rebind:            rebind,
	Now:               "NOW()",
	Interval:          "(?::double precision * INTERVAL '1 millisecond')",
	IntervalArg:       func(d time.Duration) any { return float64(d) / float64(time.Millisecond) },
	Micros:            "(EXTRACT(EPOCH FROM {x}) * 1000000)::bigint",
	SecondsSince:      "EXTRACT(EPOCH FROM (NOW() - {x}))::double precision",
	DeleteLimit:       "DELETE FROM {t} WHERE {pk} IN (SELECT {pk} FROM {t} WHERE {cond} LIMIT 1000)",
	InsertIgnore:      " ON CONFLICT ({pk}) DO NOTHING",
	ForUpdate:         " FOR UPDATE",
	TxOptions:         &sql.TxOptions{Isolation: sql.LevelReadCommitted},
	Notify:            "SELECT pg_notify(?, '')",
	Schema:            schema,
	IdempotencySchema: idemSchema,
}

// Option configures the store.
type Option = sqlstore.Option

// WithTable sets the table name, optionally schema-qualified. It panics on anything but a plain or schema-qualified
// SQL identifier. For NewIdempotencyStore it is the only option that applies.
func WithTable(name string) Option {
	return sqlstore.WithTable(name)
}

// WithOrdering enables strict per-key ordering: a message is not claimed while
// an older message with the same Key is pending or in flight (head-of-line
// blocking).
func WithOrdering() Option { return sqlstore.WithOrdering() }

// WithMaxAttempts sets the default attempt limit for new messages (default 10).
func WithMaxAttempts(n int) Option { return sqlstore.WithMaxAttempts(n) }

// WithDiscardPayload empties a message's payload and headers once it is
// processed, so de-duplication records stay small. Processed messages can then
// no longer be inspected.
func WithDiscardPayload() Option { return sqlstore.WithDiscardPayload() }

// WithNotify makes Insert also run pg_notify(channel) whenever it stored new
// messages. PostgreSQL delivers the notification only when the transaction
// commits, so workers subscribed with package postgres/pgnotify wake up the
// moment messages become visible — across processes.
func WithNotify(channel string) Option { return sqlstore.WithNotify(channel) }

// Store is the inbox on PostgreSQL. It implements xinbox.Store,
// xinbox.DirectStore, xinbox.Writer and xinbox.Cleaner.
type Store struct{ b *sqlstore.Base }

var _ interface {
	xinbox.Store
	xinbox.DirectStore
	xinbox.Writer
	xinbox.Cleaner
} = (*Store)(nil)

// New creates an inbox store on db (default table "inbox"). It panics if db
// is nil or an option is invalid.
func New(db *sql.DB, opts ...Option) *Store { return &Store{sqlstore.New(db, dialect, opts)} }

// Insert stores msgs through ex — a *sql.DB, or a *sql.Tx to store them
// atomically with other writes — and returns how many were new. Messages whose
// ID is already in the inbox are skipped.
func (s *Store) Insert(ctx context.Context, ex xinbox.Execer, msgs ...xinbox.Message) (int64, error) {
	return s.b.Insert(ctx, ex, msgs...)
}

// Complete runs fn in a transaction that also marks the message processed, if
// owner still holds its lease. The row stays locked while fn runs.
func (s *Store) Complete(ctx context.Context, owner, id string, fn xinbox.TxFunc) error {
	return s.b.Complete(ctx, owner, id, fn)
}

// MarkFailed records a failed attempt; a no-op if owner no longer holds the lease.
func (s *Store) MarkFailed(ctx context.Context, owner string, f xinbox.Failure) error {
	return s.b.MarkFailed(ctx, owner, f)
}

// Process records m, runs fn and marks m processed in one transaction, unless
// m was already processed (see xinbox.DirectStore).
func (s *Store) Process(ctx context.Context, m xinbox.Message, fn xinbox.TxFunc) (xinbox.Outcome, int, int, error) {
	return s.b.Process(ctx, m, fn)
}

// RecordFailure persists a failed inline attempt (see xinbox.DirectStore).
func (s *Store) RecordFailure(ctx context.Context, m xinbox.Message, f xinbox.Failure) error {
	return s.b.RecordFailure(ctx, m, f)
}

// Cleanup dead-letters expired leases of exhausted messages and, if
// retention > 0, deletes processed messages older than retention in batches.
func (s *Store) Cleanup(ctx context.Context, retention time.Duration) (int64, error) {
	return s.b.Cleanup(ctx, retention)
}

// Requeue moves dead messages back to pending with a fresh attempt budget.
// With no ids, every dead message is requeued.
func (s *Store) Requeue(ctx context.Context, ids ...string) (int64, error) {
	return s.b.Requeue(ctx, ids...)
}

// Stats returns backlog counters, cheap enough to scrape as metrics.
func (s *Store) Stats(ctx context.Context) (xinbox.Stats, error) { return s.b.Stats(ctx) }

// Lookup returns the status of the message with id; false if it is not in the
// inbox (never received, or deleted by retention).
func (s *Store) Lookup(ctx context.Context, id string) (xinbox.Status, bool, error) {
	return s.b.Lookup(ctx, id)
}

// Migrate creates the table and indexes if they do not exist.
func (s *Store) Migrate(ctx context.Context) error { return s.b.Migrate(ctx) }

// SchemaSQL returns the DDL for the configured table, for your migration tool.
func (s *Store) SchemaSQL() string { return s.b.SchemaSQL() }

// IdempotencyStore implements idempotency.Store and idempotency.Cleaner on
// PostgreSQL.
type IdempotencyStore struct{ k *sqlstore.Keys }

var _ interface {
	idempotency.Store
	idempotency.Cleaner
} = (*IdempotencyStore)(nil)

// NewIdempotencyStore creates an idempotency-key store on db (default table
// "idempotency_keys"; only WithTable applies). It panics if db is nil.
func NewIdempotencyStore(db *sql.DB, opts ...Option) *IdempotencyStore {
	return &IdempotencyStore{sqlstore.NewKeys(db, dialect, opts)}
}

// Acquire implements idempotency.Store.
func (s *IdempotencyStore) Acquire(ctx context.Context, key, fingerprint string, lock, ttl time.Duration) (idempotency.Record, bool, error) {
	return s.k.Acquire(ctx, key, fingerprint, lock, ttl)
}

// Extend implements idempotency.Store.
func (s *IdempotencyStore) Extend(ctx context.Context, key, token string, lock time.Duration) error {
	return s.k.Extend(ctx, key, token, lock)
}

// Complete implements idempotency.Store.
func (s *IdempotencyStore) Complete(ctx context.Context, key, token string, response []byte, ttl time.Duration) error {
	return s.k.Complete(ctx, key, token, response, ttl)
}

// Release implements idempotency.Store.
func (s *IdempotencyStore) Release(ctx context.Context, key, token string) error {
	return s.k.Release(ctx, key, token)
}

// Cleanup deletes expired records in batches. Run it periodically, e.g. hourly.
func (s *IdempotencyStore) Cleanup(ctx context.Context) (int64, error) { return s.k.Cleanup(ctx) }

// Migrate creates the table and indexes if they do not exist.
func (s *IdempotencyStore) Migrate(ctx context.Context) error { return s.k.Migrate(ctx) }

// SchemaSQL returns the DDL for the configured table, for your migration tool.
func (s *IdempotencyStore) SchemaSQL() string { return s.k.SchemaSQL() }

// Claim atomically leases due rows in a single round trip using FOR UPDATE SKIP LOCKED.
func (s *Store) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]xinbox.Message, error) {
	q := s.b.Q(`WITH c AS (
		SELECT o.seq AS claim_seq FROM {t} o WHERE ` + s.b.Filter() + `
		ORDER BY o.seq LIMIT ? FOR UPDATE SKIP LOCKED)
	UPDATE {t} SET status = 'processing', locked_by = ?, locked_until = {now} + {dur}, attempts = attempts + 1
	FROM c WHERE seq = c.claim_seq
	RETURNING ` + s.b.Cols())
	rows, err := s.b.DB.QueryContext(ctx, q, limit, owner, dialect.IntervalArg(lease))
	if err != nil {
		return nil, err
	}
	return sqlstore.Scan(rows)
}

// rebind turns ? placeholders into $1, $2, ... The library's own SQL never
// contains a literal "?", so a plain scan is sufficient.
func rebind(q string) string {
	var sb strings.Builder
	sb.Grow(len(q) + 16)
	n := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			n++
			sb.WriteString("$" + strconv.Itoa(n))
			continue
		}
		sb.WriteByte(q[i])
	}
	return sb.String()
}
