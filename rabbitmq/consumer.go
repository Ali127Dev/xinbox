// Package rabbitmq consumes a RabbitMQ queue into an xinbox Receiver, with
// manual acknowledgements, a prefetch window and automatic reconnection.
//
// Each delivery is acknowledged only after the Receiver accepted it. A
// delivery the Receiver refuses with a retryable error is requeued (Nack with
// requeue) after a backoff delay; one refused permanently is rejected without
// requeue, so it goes to the queue's dead-letter exchange if you configured
// one (x-dead-letter-exchange), and is logged. When the connection drops,
// RabbitMQ requeues every unacknowledged delivery, and the inbox recognizes the
// ones it already accepted.
//
// Pair the consumer with xinbox.Enqueuer to store messages in the durable
// inbox for a Worker (recommended), or xinbox.Processor to process them inline.
//
// The message ID is the AMQP message-id property (set by xoutbox and most
// publishers), else the outbox-id header. RabbitMQ assigns no ID of its own, so
// a message with neither is refused as permanently invalid (xinbox.ErrInvalidID)
// and rejected: producers must set message-id, or provide Config.ID. Topic is
// the routing key (the queue name if empty), Type the AMQP type property or
// outbox-type header.
//
// With Concurrency 1 (the default) deliveries are handled one at a time, in
// queue order, and a retrying delivery holds up the queue while it waits.
// Higher concurrency handles that many deliveries in parallel and gives up
// ordering.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
	amqp "github.com/rabbitmq/amqp091-go"
)

// maxRetryDelay caps how long a refused delivery is held before it is requeued.
const maxRetryDelay = 30 * time.Second

// Config configures a Consumer.
type Config struct {
	// URL of the broker, e.g. amqp://guest:guest@localhost:5672/. Required.
	URL string
	// Queue to consume. Required; it must exist.
	Queue string
	// Prefetch is the most unacknowledged deliveries in flight (default 50).
	Prefetch int
	// Concurrency is how many deliveries are handled in parallel (default 1,
	// which keeps queue order).
	Concurrency int
	// ConsumerTag identifies the consumer to the broker (default: generated).
	ConsumerTag string
	// AMQP optionally customises the connection (TLS, heartbeat, ...).
	AMQP *amqp.Config
	// Backoff is the delay before requeueing a refused delivery (capped at
	// 30s) and between reconnects (default xinbox.ExponentialBackoff(time.Second, time.Minute)).
	Backoff xinbox.Backoff
	// ID overrides how the message ID is derived.
	ID func(amqp.Delivery) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// ErrClosed is returned by Run after Close.
var ErrClosed = errors.New("rabbitmq: consumer closed")

// Consumer feeds a queue's deliveries to a Receiver.
type Consumer struct {
	cfg    Config
	r      xinbox.Receiver
	mu     sync.Mutex
	conn   *amqp.Connection
	closed atomic.Bool
}

// New creates a consumer. It connects when Run is called.
func New(cfg Config, r xinbox.Receiver) (*Consumer, error) {
	if cfg.URL == "" || cfg.Queue == "" {
		return nil, errors.New("rabbitmq: URL and Queue are required")
	}
	if r == nil {
		return nil, errors.New("rabbitmq: nil receiver")
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 50
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Consumer{cfg: cfg, r: r}, nil
}

// Run consumes until ctx is cancelled (returning nil) or Close is called
// (returning ErrClosed), reconnecting with backoff whenever the connection or
// channel is lost. In-flight deliveries are finished before Run returns;
// prefetched ones not yet handled are requeued by the broker.
func (c *Consumer) Run(ctx context.Context) error {
	attempt := 0
	for {
		err := c.consumeOnce(ctx, func() { attempt = 0 })
		switch {
		case ctx.Err() != nil:
			return nil //nolint:nilerr // cancellation is the normal way to stop
		case c.closed.Load():
			return ErrClosed
		}
		attempt++
		delay := c.cfg.Backoff(attempt)
		c.cfg.Logger.Warn("xinbox/rabbitmq: consumer disconnected", "queue", c.cfg.Queue, "err", err, "retry_in", delay)
		if !consume.Sleep(ctx, delay) {
			return nil
		}
	}
}

func (c *Consumer) dial() (*amqp.Connection, error) {
	if c.cfg.AMQP != nil {
		return amqp.DialConfig(c.cfg.URL, *c.cfg.AMQP)
	}
	return amqp.Dial(c.cfg.URL)
}

func (c *Consumer) consumeOnce(ctx context.Context, connected func()) error {
	if c.closed.Load() {
		return ErrClosed
	}
	conn, err := c.dial()
	if err != nil {
		return fmt.Errorf("rabbitmq: dial: %w", err)
	}
	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()
	if c.closed.Load() { // Close raced with the dial
		_ = conn.Close()
		return ErrClosed
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("rabbitmq: channel: %w", err)
	}
	if err := ch.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return fmt.Errorf("rabbitmq: qos: %w", err)
	}
	deliveries, err := ch.Consume(c.cfg.Queue, c.cfg.ConsumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("rabbitmq: consume %s: %w", c.cfg.Queue, err)
	}
	connected()
	closes := ch.NotifyClose(make(chan *amqp.Error, 1))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range c.cfg.Concurrency {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case d, ok := <-deliveries:
					if !ok {
						return
					}
					c.handle(ctx, d)
				}
			}
		})
	}
	workersDone := make(chan struct{})
	go func() { wg.Wait(); close(workersDone) }()

	select {
	case <-ctx.Done():
		err = nil
	case e := <-closes:
		err = fmt.Errorf("rabbitmq: channel closed: %v", e)
	case <-workersDone:
		err = errors.New("rabbitmq: delivery channel closed")
	}
	close(stop)
	<-workersDone // closing the connection requeues anything not yet acknowledged
	return err
}

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	m := c.message(d)
	rerr := consume.Deliver(context.WithoutCancel(ctx), c.r, []xinbox.Message{m})[0]
	var err error
	switch consume.Classify(rerr) {
	case consume.Ack:
		err = d.Ack(false)
	case consume.Drop:
		consume.LogDrop(c.cfg.Logger, "rabbitmq", m, rerr)
		err = d.Reject(false)
	case consume.Retry:
		n := deliveryCount(d)
		delay := min(c.cfg.Backoff(n), maxRetryDelay)
		c.cfg.Logger.Warn("xinbox/rabbitmq: receive failed; requeueing", "queue", c.cfg.Queue,
			"message_id", m.ID, "delivery", n, "retry_in", delay, "err", rerr)
		consume.Sleep(ctx, delay)
		err = d.Nack(false, true)
	}
	if err != nil {
		c.cfg.Logger.Warn("xinbox/rabbitmq: acknowledgement failed", "message_id", m.ID, "err", err)
	}
}

// deliveryCount estimates how many times d was delivered: quorum queues report
// x-delivery-count; classic queues only the redelivered flag.
func deliveryCount(d amqp.Delivery) int {
	switch v := d.Headers["x-delivery-count"].(type) {
	case int64:
		return int(v) + 1
	case int32:
		return int(v) + 1
	case int:
		return v + 1
	}
	if d.Redelivered {
		return 2
	}
	return 1
}

// Message converts a delivery into an inbox message: ID from the message-id
// property (else the outbox-id header), Topic from the routing key, Type from
// the type property (else outbox-type), Key from outbox-key, Payload the body,
// Headers the string form of every header.
func Message(d amqp.Delivery) xinbox.Message {
	m := xinbox.Message{Topic: d.RoutingKey, Type: d.Type, Payload: d.Body}
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	var h map[string]string
	if len(d.Headers) > 0 {
		h = make(map[string]string, len(d.Headers))
		for k, v := range d.Headers {
			h[k] = headerString(v)
		}
	}
	consume.ApplyHeaders(&m, h)
	if d.MessageId != "" {
		m.ID = d.MessageId
	}
	return m
}

func (c *Consumer) message(d amqp.Delivery) xinbox.Message {
	m := Message(d)
	if m.Topic == "" {
		m.Topic = c.cfg.Queue
	}
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(d)
	}
	return m
}

func headerString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case bool:
		return strconv.FormatBool(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}

// Close stops the consumer: the connection is closed (the broker requeues
// unacknowledged deliveries) and Run returns ErrClosed instead of
// reconnecting. Close is idempotent.
func (c *Consumer) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn != nil && !conn.IsClosed() {
		return conn.CloseDeadline(time.Now().Add(5 * time.Second))
	}
	return nil
}
