// Package redis consumes Redis Streams through a consumer group and hands each
// entry to an xinbox.Receiver. Works with standalone, Sentinel and Cluster
// (go-redis UniversalClient).
//
//	inbox := postgres.New(db)
//	worker := xinbox.NewWorker(inbox, handler)
//	recv := xinbox.NewEnqueuer(inbox, db, xinbox.WithNotify(worker.Notify))
//	c := xredis.New(rdb, recv, xredis.Config{Streams: []string{"orders"}, Group: "billing", CreateGroup: true})
//	go worker.Run(ctx)
//	go c.Run(ctx)
//
// Pair it with an xinbox.Enqueuer (store first, process later in a Worker —
// recommended) or an xinbox.Processor (process inline, then acknowledge).
//
// # Acknowledgement
//
// An entry is acknowledged (XACK) once the Receiver accepted it, and also when
// the Receiver reports a permanent error (such an entry can never be accepted;
// it is logged and dropped). After any other error the entry is left pending
// in the group: Redis keeps it in the consumer group's pending entries list,
// and the consumer reclaims it with XAUTOCLAIM once it has been idle for
// MinIdle — so MinIdle is the redelivery delay, and it also recovers entries
// from consumers that crashed. Redelivered entries are de-duplicated by the
// inbox on their ID.
//
// # Mapping
//
// Entries written by the xoutbox redis publisher carry the fields id, type,
// key, payload and headers (JSON); they map onto Message.ID, Type, Key,
// Payload and Headers, so the inbox de-duplicates on the producer's event ID.
// For other entries, the payload is the JSON object of all fields and the ID
// is "<stream>/<entry ID>", which is stable across redeliveries. Topic is the
// stream name.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
	goredis "github.com/redis/go-redis/v9"
)

// Config configures the consumer.
type Config struct {
	// Streams to consume. Required.
	Streams []string
	// Group is the consumer group name. Required.
	Group string
	// Consumer is this consumer's name within the group (default host-pid). It
	// must be unique per running consumer.
	Consumer string
	// Count is the maximum number of entries read per call (default 100).
	Count int64
	// Block is how long XREADGROUP waits for new entries (default 5s). It also
	// bounds how long Run takes to return after ctx is cancelled.
	Block time.Duration
	// MinIdle is how long an entry stays pending before it is reclaimed and
	// delivered again — after a failed delivery or a crashed consumer
	// (default 1m).
	MinIdle time.Duration
	// CreateGroup creates the group (and the stream) if it does not exist.
	CreateGroup bool
	// StartID is where a newly created group starts: "0" for the whole
	// stream (default) or "$" for new entries only.
	StartID string
	// ID overrides how the message ID is derived from an entry.
	ID func(stream string, x goredis.XMessage) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Backoff is the delay after Redis errors, by consecutive failure count
	// (default xinbox.ExponentialBackoff(time.Second, time.Minute)).
	Backoff xinbox.Backoff
}

// Consumer reads streams through a consumer group. Create it with New.
type Consumer struct {
	c   goredis.UniversalClient
	r   xinbox.Receiver
	cfg Config
}

// New creates a consumer. It panics if c or r is nil, or if Streams or Group
// is empty.
func New(c goredis.UniversalClient, r xinbox.Receiver, cfg Config) *Consumer {
	if c == nil || r == nil {
		panic("xinbox/redis: nil client or receiver")
	}
	if len(cfg.Streams) == 0 || cfg.Group == "" {
		panic("xinbox/redis: Streams and Group are required")
	}
	if cfg.Consumer == "" {
		host, _ := os.Hostname()
		cfg.Consumer = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if cfg.Count <= 0 {
		cfg.Count = 100
	}
	if cfg.Block <= 0 {
		cfg.Block = 5 * time.Second
	}
	if cfg.MinIdle <= 0 {
		cfg.MinIdle = time.Minute
	}
	if cfg.StartID == "" {
		cfg.StartID = "0"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	return &Consumer{c: c, r: r, cfg: cfg}
}

// Run consumes until ctx is cancelled and then returns nil. Redis errors are
// logged and retried with backoff.
func (c *Consumer) Run(ctx context.Context) error {
	failures := 0
	fail := func(op string, err error) bool {
		if ctx.Err() != nil {
			return false
		}
		failures++
		d := c.cfg.Backoff(failures)
		c.cfg.Logger.Error("xinbox/redis: "+op+" failed", "group", c.cfg.Group, "err", err, "retry_in", d)
		return consume.Sleep(ctx, d)
	}

	for c.cfg.CreateGroup {
		err := c.createGroups(ctx)
		if err == nil {
			break
		}
		if !fail("create group", err) {
			return nil
		}
	}

	var lastClaim time.Time
	streams := make([]string, 0, 2*len(c.cfg.Streams))
	streams = append(streams, c.cfg.Streams...)
	for range c.cfg.Streams {
		streams = append(streams, ">")
	}
	for ctx.Err() == nil {
		if time.Since(lastClaim) >= c.cfg.MinIdle/2 {
			if err := c.reclaim(ctx); err != nil {
				if !fail("reclaim", err) {
					return nil
				}
				continue
			}
			lastClaim = time.Now()
		}
		res, err := c.c.XReadGroup(ctx, &goredis.XReadGroupArgs{
			Group: c.cfg.Group, Consumer: c.cfg.Consumer, Streams: streams,
			Count: c.cfg.Count, Block: c.cfg.Block,
		}).Result()
		if errors.Is(err, goredis.Nil) {
			failures = 0
			continue
		}
		if err != nil {
			if !fail("read", err) {
				return nil
			}
			continue
		}
		failures = 0
		for _, s := range res {
			c.handle(ctx, s.Stream, s.Messages)
		}
	}
	return nil
}

func (c *Consumer) createGroups(ctx context.Context) error {
	for _, s := range c.cfg.Streams {
		err := c.c.XGroupCreateMkStream(ctx, s, c.cfg.Group, c.cfg.StartID).Err()
		if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
			return err
		}
	}
	return nil
}

// reclaim takes over entries pending for at least MinIdle — failed deliveries
// and entries of crashed consumers — and delivers them again.
func (c *Consumer) reclaim(ctx context.Context) error {
	for _, s := range c.cfg.Streams {
		start := "0-0"
		for range 100 { // bound one pass; the rest waits for the next one
			msgs, next, err := c.c.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
				Stream: s, Group: c.cfg.Group, Consumer: c.cfg.Consumer,
				MinIdle: c.cfg.MinIdle, Start: start, Count: c.cfg.Count,
			}).Result()
			if err != nil {
				return err
			}
			c.handle(ctx, s, msgs)
			if next == "0-0" || next == "" {
				break
			}
			start = next
		}
	}
	return nil
}

func (c *Consumer) handle(ctx context.Context, stream string, entries []goredis.XMessage) {
	if len(entries) == 0 {
		return
	}
	var ack []string
	msgs := make([]xinbox.Message, 0, len(entries))
	ids := make([]string, 0, len(entries))
	for _, x := range entries {
		if x.Values == nil { // trimmed from the stream while pending
			ack = append(ack, x.ID)
			continue
		}
		msgs = append(msgs, c.message(stream, x))
		ids = append(ids, x.ID)
	}
	for i, err := range consume.Deliver(ctx, c.r, msgs) {
		switch consume.Classify(err) {
		case consume.Ack:
			ack = append(ack, ids[i])
		case consume.Drop:
			consume.LogDrop(c.cfg.Logger, "redis", msgs[i], err)
			ack = append(ack, ids[i])
		case consume.Retry:
			c.cfg.Logger.Warn("xinbox/redis: delivery failed; the entry is redelivered after MinIdle",
				"stream", stream, "entry", ids[i], "message_id", msgs[i].ID, "retry_in", c.cfg.MinIdle, "err", err)
		}
	}
	if len(ack) > 0 {
		if err := c.c.XAck(context.WithoutCancel(ctx), stream, c.cfg.Group, ack...).Err(); err != nil {
			// Not fatal: the entries are redelivered and de-duplicated.
			c.cfg.Logger.Warn("xinbox/redis: XACK failed", "stream", stream, "err", err)
		}
	}
}

// Message converts a stream entry to an inbox message using cfg's ID function
// (or the default mapping, see the package documentation).
func (c *Consumer) message(stream string, x goredis.XMessage) xinbox.Message {
	m := Message(stream, x)
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(stream, x)
	}
	return m
}

// Message converts a stream entry to an inbox message with the default
// mapping described in the package documentation.
func Message(stream string, x goredis.XMessage) xinbox.Message {
	str := func(k string) string {
		switch v := x.Values[k].(type) {
		case string:
			return v
		case []byte:
			return string(v)
		case nil:
			return ""
		default:
			return fmt.Sprint(v)
		}
	}
	m := xinbox.Message{Topic: stream, Type: str("type"), Key: str("key")}
	if _, ok := x.Values["payload"]; ok {
		m.Payload = []byte(str("payload"))
	} else if b, err := json.Marshal(x.Values); err == nil {
		m.Payload = b
	}
	var headers map[string]string
	if h := str("headers"); h != "" {
		_ = json.Unmarshal([]byte(h), &headers) // malformed headers are ignored, not fatal
	}
	consume.ApplyHeaders(&m, headers)
	if id := str("id"); id != "" {
		m.ID = id
	}
	if m.ID == "" {
		m.ID = stream + "/" + x.ID
	}
	return m
}
