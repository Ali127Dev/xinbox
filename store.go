package xinbox

import (
	"context"
	"database/sql"
	"time"
)

// Tx is the transaction a handler runs in. Every database write the handler
// makes through it commits atomically with the inbox marking the message
// processed — that is what makes processing exactly-once. With the SQL stores
// it is a *sql.Tx (see SQLTx), and it satisfies the DBTX interface generated
// by sqlc, so generated queries can use it directly: db.New(tx).
//
// memstore has no transactions and passes a nil Tx.
type Tx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

// SQLTx returns tx as a *sql.Tx, or nil if it is not one.
func SQLTx(tx Tx) *sql.Tx {
	t, _ := tx.(*sql.Tx)
	return t
}

// TxFunc is the unit of work a store runs inside its transaction.
type TxFunc func(ctx context.Context, tx Tx) error

// Store is the durable inbox table, as used by Worker. Implementations must be
// safe for concurrent use by many workers across many processes.
type Store interface {
	// Claim leases up to limit due messages to owner for the lease duration,
	// increments their attempt counter and returns them in receive order.
	// Messages whose lease expired (crashed worker) are claimable again.
	Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]Message, error)
	// Complete runs fn in a transaction and, in the same transaction, marks the
	// message processed — but only if owner still holds its lease; otherwise it
	// rolls back and returns ErrLeaseLost. If fn fails, Complete rolls back and
	// returns fn's error unchanged. The store must keep other workers from
	// claiming the message while fn runs (SQL stores hold the row lock).
	Complete(ctx context.Context, owner, id string, fn TxFunc) error
	// MarkFailed records a failed attempt. It must be a no-op if owner no
	// longer holds the lease.
	MarkFailed(ctx context.Context, owner string, f Failure) error
}

// Failure describes a failed processing attempt.
type Failure struct {
	ID       string
	Attempts int           // attempt counter to persist
	Delay    time.Duration // time until the message becomes claimable again
	Error    string        // last error message, stored for operators
	Dead     bool          // move to the dead-letter state instead of retrying
}

// Writer stores received messages, skipping those already stored. Every
// built-in store implements it.
type Writer interface {
	// Insert stores msgs through ex and returns how many were new; messages
	// whose ID is already in the inbox — in any state — are skipped silently.
	// Pass a *sql.DB to commit at once, or a *sql.Tx to store messages
	// atomically with other writes.
	Insert(ctx context.Context, ex Execer, msgs ...Message) (inserted int64, err error)
}

// DirectStore processes messages inline, without a Worker (see Processor).
type DirectStore interface {
	// Process runs fn exactly once for m.ID: in one transaction it records the
	// message, runs fn and marks the message processed. It returns
	// OutcomeDuplicate (fn not run) if the message was already processed,
	// OutcomeDead if it is dead-lettered, ErrBusy if a worker holds its lease,
	// and fn's error unchanged after rolling back if fn fails. attempt is the
	// number of this attempt, maxAttempts the message's limit.
	Process(ctx context.Context, m Message, fn TxFunc) (out Outcome, attempt, maxAttempts int, err error)
	// RecordFailure persists a failed inline attempt — storing the message if
	// it is not stored yet — so it can be retried by a Worker or a redelivery,
	// or dead-lettered.
	RecordFailure(ctx context.Context, m Message, f Failure) error
}

// Cleaner is implemented by stores that support housekeeping. Cleanup
// dead-letters messages whose lease expired after exhausting their attempts
// and, if retention > 0, deletes processed messages older than retention.
//
// Deleting a processed message deletes its de-duplication record: a
// redelivery after that is processed again. Keep retention longer than any
// redelivery or replay window of your brokers.
type Cleaner interface {
	Cleanup(ctx context.Context, retention time.Duration) (deleted int64, err error)
}

// Stats is a snapshot of the inbox backlog. It does not count processed
// messages: that would scan the whole de-duplication history on every scrape.
type Stats struct {
	Pending    int64 // waiting to be processed, including delayed and backing-off messages
	Processing int64 // currently leased to a worker
	Dead       int64 // dead-lettered, waiting for Requeue
	// OldestPending is how long the oldest *due* pending message has been
	// waiting since it became available — the processing lag to alert on.
	// Messages scheduled in the future do not count. Zero when nothing is due.
	OldestPending time.Duration
}

// Execer is satisfied by *sql.DB, *sql.Tx and *sql.Conn.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}
