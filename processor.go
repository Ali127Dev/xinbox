package xinbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Processor processes messages inline, in the caller's goroutine — typically
// inside a broker consumer callback, before the message is acknowledged. Each
// message is recorded, handled and marked processed in one transaction, so a
// redelivered message is recognized and skipped: exactly-once database effects
// with no Worker in between.
//
// Failures are counted in the inbox, so a poison message is dead-lettered
// after its attempt limit instead of being redelivered forever. With
// WithHandoff, retryable failures are handed to a Worker instead of the broker.
type Processor struct {
	store DirectStore
	h     Handler
	o     options
}

var _ Receiver = (*Processor)(nil)

// NewProcessor creates a processor. It panics if store or h is nil.
func NewProcessor(store DirectStore, h Handler, opts ...Option) *Processor {
	if store == nil || h == nil {
		panic("xinbox: NewProcessor: store and handler must not be nil")
	}
	return &Processor{store: store, h: h, o: newOptions(opts)}
}

// Process handles m exactly once and reports what happened. A nil error means
// the broker may acknowledge the message — including OutcomeDuplicate,
// OutcomeDead (the message is kept in the inbox for inspection and Requeue) and,
// with WithHandoff, OutcomeRetry. A non-nil error means it should be
// redelivered (ErrBusy, a store failure, or the handler's error).
func (p *Processor) Process(ctx context.Context, m Message) (Outcome, error) {
	if err := m.Validate(); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.o.handlerTimeout+p.o.storeTimeout)
	defer cancel()

	var herr error
	start := time.Now()
	out, attempt, maxAttempts, err := p.store.Process(ctx, m, func(ctx context.Context, tx Tx) error {
		herr = callHandler(ctx, p.h, tx, m, p.o.handlerTimeout)
		return herr
	})
	m.Attempts = attempt
	if m.MaxAttempts <= 0 {
		m.MaxAttempts = maxAttempts
	}
	switch {
	case err == nil:
		if out == OutcomeProcessed {
			p.o.processed(m, time.Since(start))
		} else {
			p.o.eachHook(func(h Hooks) {
				if h.OnDuplicate != nil {
					h.OnDuplicate(m)
				}
			})
		}
		return out, nil
	case errors.Is(err, ErrBusy):
		return 0, err
	case herr == nil:
		p.o.storeError("process", err)
		return 0, fmt.Errorf("xinbox: process %s: %w", m.ID, err)
	}

	f := p.o.failure(m, herr)
	if !f.Dead && !p.o.handoff {
		// The broker redelivers; the inbox only keeps the attempt count.
		f.Delay = 0
	}
	if err := storeCall(ctx, p.o.storeTimeout, func(ctx context.Context) error {
		return p.store.RecordFailure(ctx, m, f)
	}); err != nil {
		p.o.storeError("record_failure", err)
		// %v, not %w: the failure was not recorded, so even a permanent
		// handler error must stay retryable, or the consumer would drop a
		// message the inbox never dead-lettered.
		return OutcomeRetry, fmt.Errorf("xinbox: record failure of %s: %w (handler error: %v)", m.ID, err, herr)
	}
	lvl := "retry"
	if f.Dead {
		lvl = "dead"
	}
	p.o.logger.Log(ctx, levelFor(f.Dead), "xinbox: processing failed", "message_id", m.ID, "topic", m.Topic,
		"type", m.Type, "attempt", m.Attempts, "outcome", lvl, "err", herr)
	p.o.failed(m, herr, f.Dead)
	switch {
	case f.Dead:
		return OutcomeDead, nil
	case p.o.handoff:
		return OutcomeRetry, nil
	}
	return OutcomeRetry, herr
}

// Receive implements Receiver: it processes m and returns nil when the broker
// may acknowledge it.
func (p *Processor) Receive(ctx context.Context, m Message) error {
	_, err := p.Process(ctx, m)
	return err
}
