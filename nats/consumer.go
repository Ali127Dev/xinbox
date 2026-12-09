// Package nats consumes a NATS JetStream pull consumer into an xinbox
// Receiver.
//
// Each message is acknowledged only after the Receiver accepted it. A message
// the Receiver refuses with a retryable error is negatively acknowledged with
// a delay (the consumer's backoff for its delivery count), so JetStream
// redelivers it later while other messages keep flowing; a message refused
// permanently is terminated (Term) and logged. Configure MaxDeliver on the
// JetStream consumer to bound redeliveries on the broker side too.
//
// Pair the consumer with xinbox.Enqueuer to store messages in the durable
// inbox for a Worker (recommended), or xinbox.Processor to process them inline.
//
// The message ID is the Nats-Msg-Id header (set by xoutbox and any publisher
// using JetStream de-duplication), else the outbox-id header, else
// "stream/sequence" — stable across redeliveries of the same stream message.
// Override it with Config.ID. Topic is the subject.
package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config configures a Consumer.
type Config struct {
	// BatchSize is the most messages fetched and handed to the Receiver at once (default 100).
	BatchSize int
	// MaxWait bounds how long one fetch waits for messages (default 5s).
	MaxWait time.Duration
	// Backoff is the redelivery delay for a refused message, given its
	// delivery count (default xinbox.ExponentialBackoff(time.Second, time.Minute)).
	// It also spaces out retries after fetch errors.
	Backoff xinbox.Backoff
	// ID overrides how the message ID is derived.
	ID func(jetstream.Msg) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// Consumer feeds a JetStream consumer's messages to a Receiver.
type Consumer struct {
	cons jetstream.Consumer
	r    xinbox.Receiver
	cfg  Config
}

// New creates a consumer on cons, a pull consumer with explicit acks (the
// JetStream default). It panics if cons or r is nil.
func New(cons jetstream.Consumer, r xinbox.Receiver, cfg Config) *Consumer {
	if cons == nil || r == nil {
		panic("xinbox/nats: New: consumer and receiver must not be nil")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 5 * time.Second
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Consumer{cons: cons, r: r, cfg: cfg}
}

// Run fetches and delivers messages until ctx is cancelled, then returns nil.
// A batch already fetched is always finished and acknowledged first.
func (c *Consumer) Run(ctx context.Context) error {
	attempt := 0
	for ctx.Err() == nil {
		msgs, err := c.fetch(ctx)
		if ctx.Err() != nil && len(msgs) == 0 {
			return nil
		}
		if err != nil && len(msgs) == 0 {
			attempt++
			delay := c.cfg.Backoff(attempt)
			c.cfg.Logger.Warn("xinbox/nats: fetch failed", "err", err, "retry_in", delay)
			consume.Sleep(ctx, delay)
			continue
		}
		attempt = 0
		if len(msgs) > 0 {
			c.deliver(context.WithoutCancel(ctx), msgs)
		}
	}
	return nil
}

func (c *Consumer) fetch(ctx context.Context) ([]jetstream.Msg, error) {
	fctx, cancel := context.WithTimeout(ctx, c.cfg.MaxWait)
	defer cancel()
	batch, err := c.cons.Fetch(c.cfg.BatchSize, jetstream.FetchContext(fctx))
	if err != nil {
		return nil, err
	}
	var msgs []jetstream.Msg
	for m := range batch.Messages() {
		msgs = append(msgs, m)
	}
	err = batch.Error()
	if err == nil || errors.Is(err, natsgo.ErrTimeout) || errors.Is(err, jetstream.ErrNoMessages) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return msgs, nil
	}
	return msgs, err
}

func (c *Consumer) deliver(ctx context.Context, batch []jetstream.Msg) {
	msgs := make([]xinbox.Message, len(batch))
	for i, jm := range batch {
		msgs[i] = c.message(jm)
	}
	errs := consume.Deliver(ctx, c.r, msgs)
	for i, jm := range batch {
		var err error
		switch consume.Classify(errs[i]) {
		case consume.Ack:
			err = jm.Ack()
		case consume.Drop:
			consume.LogDrop(c.cfg.Logger, "nats", msgs[i], errs[i])
			err = jm.Term()
		case consume.Retry:
			n := 1
			if meta, merr := jm.Metadata(); merr == nil {
				n = int(meta.NumDelivered) //nolint:gosec // delivery counts are small
			}
			delay := c.cfg.Backoff(n)
			c.cfg.Logger.Warn("xinbox/nats: receive failed; redelivering later", "subject", jm.Subject(),
				"message_id", msgs[i].ID, "delivery", n, "retry_in", delay, "err", errs[i])
			err = jm.NakWithDelay(delay)
		}
		if err != nil {
			// The message is redelivered after the consumer's AckWait; the
			// inbox recognizes it if it was already accepted.
			c.cfg.Logger.Warn("xinbox/nats: acknowledgement failed", "message_id", msgs[i].ID, "err", err)
		}
	}
}

// Message converts a JetStream message into an inbox message: Topic is the
// subject, Payload the data, Headers the first value of each header; ID, Type
// and Key come from Nats-Msg-Id and xoutbox's outbox-* headers when present.
func Message(jm jetstream.Msg) xinbox.Message {
	m := xinbox.Message{Topic: jm.Subject(), Payload: jm.Data()}
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	var h map[string]string
	if hdr := jm.Headers(); len(hdr) > 0 {
		h = make(map[string]string, len(hdr))
		for k, v := range hdr {
			if len(v) > 0 {
				h[k] = v[0]
			}
		}
	}
	consume.ApplyHeaders(&m, h)
	if id := h[natsgo.MsgIdHdr]; id != "" {
		m.ID = id
	}
	if m.ID == "" {
		if meta, err := jm.Metadata(); err == nil {
			m.ID = fmt.Sprintf("%s/%d", meta.Stream, meta.Sequence.Stream)
		}
	}
	return m
}

func (c *Consumer) message(jm jetstream.Msg) xinbox.Message {
	m := Message(jm)
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(jm)
	}
	return m
}
