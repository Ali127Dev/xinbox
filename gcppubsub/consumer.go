// Package gcppubsub consumes a Google Cloud Pub/Sub subscription and hands
// each message to an xinbox.Receiver.
//
//	inbox := postgres.New(db)
//	worker := xinbox.NewWorker(inbox, handler)
//	recv := xinbox.NewEnqueuer(inbox, db, xinbox.WithNotify(worker.Notify))
//	c := gcppubsub.New(client.Subscriber("billing-orders"), recv, gcppubsub.Config{})
//	go worker.Run(ctx)
//	go c.Run(ctx)
//
// Pair it with an xinbox.Enqueuer (store first, process later in a Worker —
// recommended) or an xinbox.Processor (process inline, then acknowledge).
// Concurrency and flow control come from the Subscriber's ReceiveSettings.
//
// # Acknowledgement
//
// A message is acked once the Receiver accepted it. After a retryable error it
// is nacked, and Pub/Sub redelivers it — configure a retry policy (minimum and
// maximum backoff) on the subscription, otherwise redelivery is immediate. A
// message the Receiver can never accept (permanent error) is logged and
// acked so it is not redelivered forever; to keep such messages instead,
// configure a dead-letter topic on the subscription and wrap the Receiver so
// that it returns a retryable error. Redeliveries are de-duplicated by the
// inbox on the message ID.
//
// # Mapping
//
// Messages written by the xoutbox gcppubsub publisher carry the outbox-id,
// outbox-type and outbox-key attributes, which fill Message.ID, Type and Key,
// so the inbox de-duplicates on the producer's event ID. Otherwise the ID is
// the Pub/Sub message ID, which is the same for every redelivery of a
// message. Key falls back to the ordering key. Attributes become
// Message.Headers; Topic is Config.Topic, or the subscription ID.
package gcppubsub

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
)

// Config configures the consumer.
type Config struct {
	// Topic is set as Message.Topic (default: the subscription ID).
	Topic string
	// ID overrides how the message ID is derived.
	ID func(m *pubsub.Message) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Backoff is the delay before restarting Receive after it failed, by
	// consecutive failure count (default xinbox.ExponentialBackoff(time.Second,
	// time.Minute)). Redelivery delays come from the subscription's retry policy.
	Backoff xinbox.Backoff
}

// Consumer receives from one subscription. Create it with New.
type Consumer struct {
	sub *pubsub.Subscriber
	r   xinbox.Receiver
	cfg Config
}

// New creates a consumer. It panics if sub or r is nil.
func New(sub *pubsub.Subscriber, r xinbox.Receiver, cfg Config) *Consumer {
	if sub == nil || r == nil {
		panic("xinbox/gcppubsub: nil subscriber or receiver")
	}
	if cfg.Topic == "" {
		cfg.Topic = sub.ID()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	return &Consumer{sub: sub, r: r, cfg: cfg}
}

// Run receives until ctx is cancelled and then returns nil. If Receive fails
// (for example the subscription does not exist yet), it is restarted with
// backoff.
func (c *Consumer) Run(ctx context.Context) error {
	failures := 0
	for {
		start := time.Now()
		err := c.sub.Receive(ctx, c.handle)
		if ctx.Err() != nil {
			return nil //nolint:nilerr // cancellation is the normal way to stop
		}
		if time.Since(start) > time.Minute {
			failures = 0 // it ran fine for a while before failing
		}
		failures++
		if err == nil {
			err = errors.New("receive returned")
		}
		d := c.cfg.Backoff(failures)
		c.cfg.Logger.Error("xinbox/gcppubsub: receive failed", "subscription", c.sub.String(), "err", err, "retry_in", d)
		if !consume.Sleep(ctx, d) {
			return nil
		}
	}
}

func (c *Consumer) handle(ctx context.Context, pm *pubsub.Message) {
	m := c.message(pm)
	err := consume.Deliver(ctx, c.r, []xinbox.Message{m})[0]
	switch consume.Classify(err) {
	case consume.Ack:
		pm.Ack()
	case consume.Drop:
		consume.LogDrop(c.cfg.Logger, "gcppubsub", m, err)
		pm.Ack()
	case consume.Retry:
		c.cfg.Logger.Warn("xinbox/gcppubsub: delivery failed; message will be redelivered",
			"subscription", c.sub.String(), "message_id", m.ID, "err", err)
		pm.Nack()
	}
}

func (c *Consumer) message(pm *pubsub.Message) xinbox.Message {
	m := Message(pm, c.cfg.Topic)
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(pm)
	}
	return m
}

// Message converts a Pub/Sub message to an inbox message with the mapping
// described in the package documentation.
func Message(pm *pubsub.Message, topic string) xinbox.Message {
	m := xinbox.Message{ID: pm.ID, Topic: topic, Payload: pm.Data}
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	var h map[string]string
	if len(pm.Attributes) > 0 {
		h = make(map[string]string, len(pm.Attributes))
		for k, v := range pm.Attributes {
			h[k] = v
		}
	}
	consume.ApplyHeaders(&m, h)
	if m.Key == "" {
		m.Key = pm.OrderingKey
	}
	return m
}
