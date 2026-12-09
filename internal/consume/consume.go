// Package consume holds the delivery logic shared by the broker consumers.
package consume

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Ali127Dev/xinbox"
)

// Action is what a consumer does with a broker message after delivery.
type Action int

const (
	// Ack: the receiver accepted the message; acknowledge it.
	Ack Action = iota
	// Retry: delivery failed transiently; redeliver it later.
	Retry
	// Drop: the message can never be accepted (permanent error); acknowledge
	// or reject it so it is not redelivered forever.
	Drop
)

// Classify maps a Receive error to an Action.
func Classify(err error) Action {
	switch {
	case err == nil:
		return Ack
	case xinbox.IsPermanent(err):
		return Drop
	}
	return Retry
}

// Order says which messages of a batch must not overtake a failed one.
type Order int

const (
	// Unordered: every message is delivered whatever happens to the others.
	Unordered Order = iota
	// InOrder: after a retryable failure, the rest of the batch is not
	// delivered (Kafka partitions).
	InOrder
	// PerKey: after a retryable failure, later messages with the same Key are
	// not delivered (SQS FIFO message groups).
	PerKey
)

// ErrNotAttempted is the retryable error given to messages held back behind
// an earlier failure.
var ErrNotAttempted = errors.New("xinbox: not delivered: an earlier message in its order failed")

// Deliver hands msgs to r and returns one error per message, in order. It
// uses BatchReceiver when r implements it and turns panics into errors.
func Deliver(ctx context.Context, r xinbox.Receiver, msgs []xinbox.Message) []error {
	return DeliverOrdered(ctx, r, msgs, Unordered)
}

// DeliverOrdered is Deliver with an ordering constraint for receivers that
// take one message at a time (a batch receiver stores the whole batch at once,
// so nothing can overtake anything).
func DeliverOrdered(ctx context.Context, r xinbox.Receiver, msgs []xinbox.Message, order Order) []error {
	errs := make([]error, len(msgs))
	if br, ok := r.(xinbox.BatchReceiver); ok && len(msgs) > 1 {
		res, perr := safe(func() []error { return br.ReceiveBatch(ctx, msgs) })
		if perr == nil && len(res) != len(msgs) {
			perr = fmt.Errorf("xinbox: ReceiveBatch returned %d results for %d messages", len(res), len(msgs))
		}
		if perr != nil {
			for i := range errs {
				errs[i] = perr
			}
			return errs
		}
		return res
	}
	return deliverEach(ctx, r, msgs, order)
}

// deliverEach hands msgs to r one at a time, holding back messages that must
// not overtake a retryable failure.
func deliverEach(ctx context.Context, r xinbox.Receiver, msgs []xinbox.Message, order Order) []error {
	errs := make([]error, len(msgs))
	var (
		stopped bool
		blocked = map[string]bool{}
	)
	for i, m := range msgs {
		if stopped || (order == PerKey && m.Key != "" && blocked[m.Key]) {
			errs[i] = ErrNotAttempted
			continue
		}
		_, perr := safe(func() []error {
			errs[i] = r.Receive(ctx, m)
			return nil
		})
		if perr != nil {
			errs[i] = perr
		}
		if Classify(errs[i]) == Retry {
			switch order {
			case InOrder:
				stopped = true
			case PerKey:
				blocked[m.Key] = m.Key != ""
			}
		}
	}
	return errs
}

func safe(fn func() []error) (res []error, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("xinbox: receiver panic: %v", r)
		}
	}()
	return fn(), nil
}

// ApplyHeaders fills m's ID, Type and Key from the xoutbox metadata headers
// when present (xoutbox → broker → xinbox de-duplicates on the producer's
// event ID), and keeps the remaining headers.
func ApplyHeaders(m *xinbox.Message, h map[string]string) {
	if v := h[xinbox.HeaderID]; v != "" {
		m.ID = v
	}
	if v := h[xinbox.HeaderType]; v != "" && m.Type == "" {
		m.Type = v
	}
	if v := h[xinbox.HeaderKey]; v != "" && m.Key == "" {
		m.Key = v
	}
	if len(h) > 0 {
		m.Headers = h
	}
}

// Sleep waits d or until ctx is done; it reports whether the full delay elapsed.
func Sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// LogDrop logs a message that is dropped because it can never be accepted.
func LogDrop(l *slog.Logger, system string, m xinbox.Message, err error) {
	l.Error("xinbox: dropping message that can never be accepted", "system", system,
		"message_id", m.ID, "topic", m.Topic, "type", m.Type, "err", err)
}
