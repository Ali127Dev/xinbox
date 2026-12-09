// Package pgnotify wakes inbox workers the instant messages are stored, using
// PostgreSQL LISTEN/NOTIFY — across processes and hosts, with no polling delay.
//
// Writers opt in with postgres.WithNotify(channel): Insert then also runs
// pg_notify(channel) in the caller's transaction, and PostgreSQL delivers the
// notification only if and when that transaction commits. Workers subscribe:
//
//	store := postgres.New(db, postgres.WithNotify("inbox"))
//	worker := xinbox.NewWorker(store, handler, xinbox.WithPollInterval(30*time.Second))
//	go pgnotify.Listen(ctx, dsn, "inbox", worker.Notify)
//	go worker.Run(ctx)
//
// Notifications are a latency optimization, never a correctness requirement:
// keep polling enabled (a longer interval is fine) — a notification sent while
// the listener is reconnecting is simply lost, and the next poll picks the
// messages up. Listen also calls onNotify after every (re)connect for that reason.
//
// Listen holds one dedicated connection (it cannot go through a transaction
// pooler such as PgBouncer in transaction mode; point it at PostgreSQL directly
// or at a session-mode pool).
package pgnotify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// Option configures Listen.
type Option func(*options)

type options struct {
	logger     *slog.Logger
	minBackoff time.Duration
	maxBackoff time.Duration
}

// WithLogger sets the logger used for connection errors (default slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithReconnectBackoff sets the reconnect delay bounds (default 500ms .. 30s).
func WithReconnectBackoff(minDelay, maxDelay time.Duration) Option {
	return func(o *options) { o.minBackoff, o.maxBackoff = minDelay, maxDelay }
}

// Listen subscribes to channel and calls onNotify for every notification until
// ctx is cancelled, reconnecting with exponential backoff on any error. It
// returns nil when ctx is cancelled, or an error immediately if connString is
// invalid. onNotify must not block — worker.Notify is the intended callback.
func Listen(ctx context.Context, connString, channel string, onNotify func(), opts ...Option) error {
	if channel == "" || onNotify == nil {
		return errors.New("pgnotify: channel and onNotify are required")
	}
	cfg, err := pgx.ParseConfig(connString)
	if err != nil {
		return fmt.Errorf("pgnotify: %w", err)
	}
	o := options{logger: slog.Default(), minBackoff: 500 * time.Millisecond, maxBackoff: 30 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	o.minBackoff = max(o.minBackoff, 10*time.Millisecond) // never a hot reconnect loop
	o.maxBackoff = max(o.maxBackoff, o.minBackoff)

	backoff := o.minBackoff
	for {
		err := listenOnce(ctx, cfg, channel, onNotify, func() { backoff = o.minBackoff })
		if ctx.Err() != nil {
			return nil //nolint:nilerr // cancellation is the normal way to stop listening
		}
		o.logger.Warn("pgnotify: listener disconnected", "channel", channel, "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, o.maxBackoff)
	}
}

func listenOnce(ctx context.Context, cfg *pgx.ConnConfig, channel string, onNotify, connected func()) error {
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return err
	}
	connected()
	onNotify() // cover anything committed while we were not listening
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return err
		}
		onNotify()
	}
}
