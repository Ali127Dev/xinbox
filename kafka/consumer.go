// Package kafka consumes Apache Kafka topics into an xinbox Receiver, using an
// IBM/sarama consumer group.
//
// A message's offset is marked only after the Receiver accepted it, so a
// message is never lost: after a crash or a rebalance, the next owner of the
// partition receives every unmarked message again, and the inbox recognizes
// the ones it already has. Pair the consumer with
//
//   - xinbox.Enqueuer (recommended): messages are stored in the durable inbox
//     and the partition moves on at database speed; a Worker processes them,
//     with retries and dead-lettering that never block the partition; or
//   - xinbox.Processor: messages are processed inline. Use WithHandoff so a
//     failing message is handed to the inbox instead of blocking the
//     partition.
//
// Kafka has no per-message acknowledgement: a message the Receiver refuses with
// a retryable error is retried in place, with backoff, and holds up the rest of
// its partition until it succeeds. A message it refuses permanently (for
// example one without a usable ID) is logged and skipped.
//
// The message ID is the outbox-id header written by xoutbox, so an xoutbox →
// Kafka → xinbox pipeline de-duplicates end to end on the producer's event ID.
// Without that header it is "topic/partition/offset", which is stable across
// redeliveries of the same record. Override it with Config.ID.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
	"github.com/IBM/sarama"
)

// Config configures a Consumer.
type Config struct {
	// BatchSize is the most messages handed to the Receiver at once, taken from
	// what the partition has already fetched without waiting (default 100).
	BatchSize int
	// Backoff is the delay before retrying a message the Receiver refused
	// (default xinbox.ExponentialBackoff(time.Second, time.Minute)). It also
	// spaces out consumer group reconnects.
	Backoff xinbox.Backoff
	// ID overrides how the message ID is derived from a record.
	ID func(*sarama.ConsumerMessage) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// NewSaramaConfig returns a consumer group config with the defaults this
// package expects: start from the oldest offset when the group has none,
// auto-commit marked offsets every second, and report errors on Errors().
func NewSaramaConfig() *sarama.Config {
	c := sarama.NewConfig()
	c.Consumer.Offsets.Initial = sarama.OffsetOldest
	c.Consumer.Offsets.AutoCommit.Enable = true
	c.Consumer.Offsets.AutoCommit.Interval = time.Second
	c.Consumer.Return.Errors = true
	return c
}

// Consumer feeds a consumer group's messages to a Receiver. It implements
// sarama.ConsumerGroupHandler.
type Consumer struct {
	group  sarama.ConsumerGroup
	topics []string
	r      xinbox.Receiver
	cfg    Config
}

var _ sarama.ConsumerGroupHandler = (*Consumer)(nil)

// New creates a consumer. Create the group with NewSaramaConfig (or a config
// with Consumer.Return.Errors enabled). New panics if group or r is nil or no
// topic is given.
func New(group sarama.ConsumerGroup, topics []string, r xinbox.Receiver, cfg Config) *Consumer {
	if group == nil || r == nil || len(topics) == 0 {
		panic("xinbox/kafka: New: group, receiver and at least one topic are required")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Consumer{group: group, topics: topics, r: r, cfg: cfg}
}

// Run joins the group and consumes until ctx is cancelled, rejoining after
// rebalances and errors. It returns nil when ctx is cancelled, or
// sarama.ErrClosedConsumerGroup if the group was closed.
func (c *Consumer) Run(ctx context.Context) error {
	errDone := make(chan struct{})
	defer close(errDone)
	go func() {
		errs := c.group.Errors()
		for {
			select {
			case <-errDone:
				return
			case err, ok := <-errs:
				if !ok {
					return
				}
				c.cfg.Logger.Warn("xinbox/kafka: consumer group error", "err", err)
			}
		}
	}()

	attempt := 0
	for {
		err := c.group.Consume(ctx, c.topics, c)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, sarama.ErrClosedConsumerGroup) {
			return err
		}
		if err == nil {
			attempt = 0 // a rebalance ended the session; rejoin at once
			continue
		}
		attempt++
		delay := c.cfg.Backoff(attempt)
		c.cfg.Logger.Warn("xinbox/kafka: consume failed", "err", err, "retry_in", delay)
		if !consume.Sleep(ctx, delay) {
			return nil
		}
	}
}

// Setup implements sarama.ConsumerGroupHandler.
func (c *Consumer) Setup(sarama.ConsumerGroupSession) error { return nil }

// Cleanup implements sarama.ConsumerGroupHandler.
func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim implements sarama.ConsumerGroupHandler: it hands the claim's
// messages to the Receiver in batches and marks each accepted offset.
func (c *Consumer) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := sess.Context()
	msgs := claim.Messages()
	for {
		var batch []*sarama.ConsumerMessage
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-msgs:
			if !ok {
				return nil
			}
			batch = append(batch, m)
		}
		closed := false
	drain:
		for len(batch) < c.cfg.BatchSize {
			select {
			case m, ok := <-msgs:
				if !ok {
					closed = true
					break drain
				}
				batch = append(batch, m)
			default:
				break drain
			}
		}
		if !c.deliver(ctx, sess, batch) || closed {
			return nil
		}
	}
}

// deliver hands batch to the Receiver until every message is accepted or
// dropped, marking offsets in order. It returns false if the session ended
// first; the unmarked messages are then redelivered to the partition's next owner.
func (c *Consumer) deliver(ctx context.Context, sess sarama.ConsumerGroupSession, batch []*sarama.ConsumerMessage) bool {
	attempt := 0
	for len(batch) > 0 {
		msgs := make([]xinbox.Message, len(batch))
		for i, km := range batch {
			msgs[i] = c.message(km)
		}
		errs := consume.DeliverOrdered(ctx, c.r, msgs, consume.InOrder)
		done := 0
	mark:
		for ; done < len(batch); done++ {
			switch consume.Classify(errs[done]) {
			case consume.Ack:
			case consume.Drop:
				consume.LogDrop(c.cfg.Logger, "kafka", msgs[done], errs[done])
			case consume.Retry:
				break mark
			}
			sess.MarkMessage(batch[done], "")
		}
		if done == len(batch) {
			return true
		}
		attempt++
		delay := c.cfg.Backoff(attempt)
		c.cfg.Logger.Warn("xinbox/kafka: receive failed; retrying in place", "topic", batch[done].Topic,
			"partition", batch[done].Partition, "offset", batch[done].Offset, "message_id", msgs[done].ID,
			"attempt", attempt, "retry_in", delay, "err", errs[done])
		batch = batch[done:]
		if !consume.Sleep(ctx, delay) {
			return false
		}
	}
	return true
}

// Message converts a Kafka record into an inbox message: Topic is the record's
// topic, Key its key, Payload its value, Headers its headers; ID, Type and Key
// come from xoutbox's outbox-* headers when present.
func Message(km *sarama.ConsumerMessage) xinbox.Message {
	m := xinbox.Message{Topic: km.Topic, Key: string(km.Key), Payload: km.Value}
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	var h map[string]string
	if len(km.Headers) > 0 {
		h = make(map[string]string, len(km.Headers))
		for _, rh := range km.Headers {
			if rh != nil {
				h[string(rh.Key)] = string(rh.Value)
			}
		}
	}
	consume.ApplyHeaders(&m, h)
	if m.ID == "" {
		m.ID = fmt.Sprintf("%s/%d/%d", km.Topic, km.Partition, km.Offset)
	}
	return m
}

func (c *Consumer) message(km *sarama.ConsumerMessage) xinbox.Message {
	m := Message(km)
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(km)
	}
	return m
}
