package xinbox

import (
	"context"
	"fmt"
	"log/slog"
)

// Receiver accepts messages from a broker consumer. A nil error means the
// consumer may acknowledge the message; a Permanent error means it can never
// be accepted (the consumer drops or rejects it); any other error means it
// should be redelivered later.
//
// The built-in consumers (kafka, nats, rabbitmq, redis, sqs, gcppubsub) feed
// a Receiver. Use an Enqueuer to store messages in the durable inbox for a
// Worker, or a Processor to process them inline.
type Receiver interface {
	Receive(ctx context.Context, m Message) error
}

// BatchReceiver is an optional fast path that accepts many messages at once.
// ReceiveBatch must return exactly one entry per message, in order.
type BatchReceiver interface {
	Receiver
	ReceiveBatch(ctx context.Context, msgs []Message) []error
}

// ReceiverFunc adapts a function to the Receiver interface.
type ReceiverFunc func(ctx context.Context, m Message) error

// Receive calls f(ctx, m).
func (f ReceiverFunc) Receive(ctx context.Context, m Message) error { return f(ctx, m) }

// Enqueuer is a BatchReceiver that stores messages in the durable inbox, where
// a Worker processes them. Duplicates are dropped by the store's unique ID, so
// the broker can be acknowledged as soon as Receive returns: the message is
// safe in your database. This decouples consuming from processing — a slow or
// failing handler never blocks the broker, and retries happen on the inbox's
// own schedule.
type Enqueuer struct {
	w  Writer
	ex Execer
	o  options
}

var _ BatchReceiver = (*Enqueuer)(nil)

// NewEnqueuer creates an enqueuer writing through ex (usually the *sql.DB).
// Options: WithNotify (wake workers), WithHooks (OnReceived, OnStoreError),
// WithStoreTimeout, WithLogger. It panics if w or ex is nil.
func NewEnqueuer(w Writer, ex Execer, opts ...Option) *Enqueuer {
	if w == nil || ex == nil {
		panic("xinbox: NewEnqueuer: writer and execer must not be nil")
	}
	return &Enqueuer{w: w, ex: ex, o: newOptions(opts)}
}

// Receive stores m.
func (q *Enqueuer) Receive(ctx context.Context, m Message) error {
	return q.ReceiveBatch(ctx, []Message{m})[0]
}

// ReceiveBatch stores msgs in one statement per 1000 messages. Messages with
// an invalid ID fail with ErrInvalidID (permanent); the others are stored.
func (q *Enqueuer) ReceiveBatch(ctx context.Context, msgs []Message) []error {
	errs := make([]error, len(msgs))
	valid := make([]Message, 0, len(msgs))
	idx := make([]int, 0, len(msgs))
	for i, m := range msgs {
		if err := m.Validate(); err != nil {
			errs[i] = err
			continue
		}
		valid = append(valid, m)
		idx = append(idx, i)
	}
	if len(valid) == 0 {
		return errs
	}
	ctx, cancel := context.WithTimeout(ctx, q.o.storeTimeout)
	defer cancel()
	n, err := q.w.Insert(ctx, q.ex, valid...)
	if err != nil {
		q.o.storeError("insert", err)
		err = fmt.Errorf("xinbox: store received messages: %w", err)
		for _, i := range idx {
			errs[i] = err
		}
		return errs
	}
	dups := len(valid) - int(n)
	if dups > 0 {
		q.o.logger.Debug("xinbox: duplicate messages skipped", "count", dups)
	}
	q.o.eachHook(func(h Hooks) {
		if h.OnReceived != nil {
			h.OnReceived(int(n), dups)
		}
	})
	if n > 0 {
		for _, fn := range q.o.notify {
			fn()
		}
	}
	return errs
}

func levelFor(dead bool) slog.Level {
	if dead {
		return slog.LevelError
	}
	return slog.LevelWarn
}
