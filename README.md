# xinbox

[![Go Reference](https://pkg.go.dev/badge/github.com/Ali127Dev/xinbox.svg)](https://pkg.go.dev/github.com/Ali127Dev/xinbox)
[![CI](https://github.com/Ali127Dev/xinbox/actions/workflows/ci.yml/badge.svg)](https://github.com/Ali127Dev/xinbox/actions/workflows/ci.yml)

**A production-grade [Transactional Inbox](https://microservices.io/patterns/communication-style/idempotent-consumer.html) and idempotency toolkit for Go.**
Brokers deliver messages *at least once*. xinbox makes your service process each one **exactly once**: the
message is recorded in the same database transaction as the writes it causes, so a redelivery finds the record
and is skipped, and a failure rolls both back. It ships consumers for **Kafka, NATS JetStream, RabbitMQ, Redis
Streams, Amazon SQS (and SNS→SQS) and Google Cloud Pub/Sub**, stores for **PostgreSQL, MySQL and SQLite**, and
an `Idempotency-Key` HTTP middleware for your API.

```
                 ┌─────────────────────────── your service ────────────────────────────┐
Kafka · NATS    ►│ Consumer ─► Enqueuer ─► inbox table ─► Worker ─► Handler            │
RabbitMQ · Redis │             (ack once the message is stored)                        │
SQS · Pub/Sub    │                                         BEGIN                       │
                 │                                           UPDATE orders ...         │
                 │                                           mark message processed    │
                 │                                         COMMIT   ← one transaction  │
                 └─────────────────────────────────────────────────────────────────────┘
```

It is the companion of [xoutbox](https://github.com/Ali127Dev/xoutbox): xoutbox publishes events reliably,
xinbox consumes them reliably, and the two de-duplicate end to end on the producer's event ID.

- [Why](#why)
- [Features](#features)
- [Install and packages](#install-and-packages)
- [Quick start](#quick-start-kafka--postgres)
- [Two ways to process](#two-ways-to-process)
- [Writing handlers](#writing-handlers)
- [Consumers](#consumers)
- [Message identity](#message-identity)
- [Guarantees and ordering](#guarantees-and-ordering)
- [Idempotent APIs](#idempotent-apis-idempotency-key)
- [Worker configuration](#worker-configuration)
- [Observability](#observability)
- [Operations](#operations)
- [Schema](#schema)
- [Testing your code](#testing-your-code)
- [Custom stores](#custom-stores)
- [Production checklist](#production-checklist)

## Why

Every broker redelivers. A consumer crashes after charging a card but before acknowledging the message; a
rebalance replays the last second of a Kafka partition; an SQS visibility timeout runs out during a slow
handler; a client retries a `POST /payments` that timed out but actually succeeded. Without protection, each of
these runs your business logic twice: two charges, two shipments, two emails.

The usual fix — "check if we've seen this ID, then process" — is racy (two deliveries pass the check at once)
and not atomic (a crash between "process" and "remember" forgets it). xinbox does both steps **in one database
transaction**, with row locks that serialize concurrent duplicates, so there is no window left.

## Features

| | |
|---|---|
| **Exactly-once effects** | The handler gets a `Tx`. Its writes commit atomically with the inbox record, so they happen exactly once per message ID |
| **Two modes** | *Durable inbox*: store, ack, process asynchronously with a `Worker`. *Inline*: `Processor` handles the message inside the consumer callback |
| **De-duplication** | Unique message IDs; duplicates are dropped on insert (`ON CONFLICT DO NOTHING`), concurrent duplicates block on the row and then see "processed" |
| **Horizontal scaling** | Any number of workers on any number of pods; claims use `FOR UPDATE SKIP LOCKED` and **leases** |
| **Crash recovery** | A dead worker's lease expires and another worker takes the message. A running handler keeps its row locked, so a slow handler is never run twice |
| **Retries and dead-letter** | Exponential backoff with jitter, per-message `MaxAttempts`, `xinbox.Permanent(err)`, `xinbox.RetryAfter(err, d)`, `Requeue()` to replay |
| **Poison-message protection** | Attempts are counted on claim (worker) and on failure (inline), so a message that crashes the process can't loop forever |
| **Per-key ordering** | Messages sharing a `Key` are processed in order; `WithOrdering()` gives strict head-of-line ordering across retries and workers |
| **Handoff** | `WithHandoff()` lets an inline `Processor` park a failing message in the inbox for a `Worker`, so one bad message never blocks a Kafka partition |
| **Broker consumers** | Kafka (consumer groups), NATS JetStream, RabbitMQ (auto-reconnect, DLX), Redis Streams (XAUTOCLAIM recovery), SQS (+SNS envelopes), Pub/Sub |
| **Idempotent APIs** | `idempotency.Middleware`: the IETF `Idempotency-Key` header with replay, 409 on concurrent duplicates, 422 on key reuse, lock heartbeat |
| **Low latency** | `worker.Notify()` after insert, and cross-process wake-ups with PostgreSQL `LISTEN/NOTIFY` |
| **Bounded everything** | Every handler call and every store call has a timeout; graceful shutdown finishes the in-flight batch |
| **Observability** | `log/slog`, additive `Hooks`, Prometheus metrics, OpenTelemetry consumer spans that continue the producer's trace, `Health()`, `Stats()` |
| **Tested** | Public conformance suites run against real PostgreSQL, MySQL and SQLite; consumers are tested against real Kafka, NATS, RabbitMQ, Redis and ElasticMQ, plus the Pub/Sub emulator. 200+ tests, all under `-race` |

## Install and packages

```bash
go get github.com/Ali127Dev/xinbox
```

Requires Go 1.26+. Each adapter is its own package, so you only compile the clients you import.

| Package | What | Notes |
|---|---|---|
| `xinbox` | Core: `Message`, `Handler`, `Mux`, `Worker`, `Processor`, `Enqueuer` | Standard library only |
| `xinbox/postgres` | Inbox + idempotency store: PostgreSQL 12+ | `pgx/stdlib` or `lib/pq` |
| `xinbox/postgres/pgnotify` | Instant wake-up via `LISTEN/NOTIFY` | pgx |
| `xinbox/mysql` | Inbox + idempotency store: MySQL 8.0.13+, MariaDB 10.6+ | All times UTC; byte-exact IDs |
| `xinbox/sqlite` | Inbox + idempotency store: SQLite 3.35+ | Any driver. Single-node, edge and desktop apps |
| `xinbox/memstore` | Inbox + idempotency store in memory | Tests and local development |
| `xinbox/kafka` | Kafka consumer group | IBM/sarama |
| `xinbox/nats` | NATS JetStream pull consumer | Ack / delayed Nak / Term |
| `xinbox/rabbitmq` | RabbitMQ consumer | Auto-reconnect; permanent failures go to your dead-letter exchange |
| `xinbox/redis` | Redis Streams consumer group | Recovers stuck entries with `XAUTOCLAIM` |
| `xinbox/sqs` | Amazon SQS consumer (standard + FIFO) | Unwraps SNS envelopes; visibility-timeout backoff |
| `xinbox/gcppubsub` | Google Cloud Pub/Sub subscriber | |
| `xinbox/idempotency` | `Keeper.Do` and HTTP `Idempotency-Key` middleware | Stores in `postgres`, `mysql`, `sqlite`, `memstore` |
| `xinbox/prometheus` | Prometheus metrics | Processing, backlog and idempotency series |
| `xinbox/otel` | OpenTelemetry tracing | Consumer spans continue the producer's trace |
| `xinbox/storetest` | Conformance suites | Verify your own store |

## Quick start (Kafka → Postgres)

```go
db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
if err != nil {
    log.Fatal(err)
}

store := postgres.New(db)                  // postgres.WithTable("payments_inbox"), postgres.WithOrdering(), ...
if err := store.Migrate(ctx); err != nil { // or put store.SchemaSQL() in your migrations
    log.Fatal(err)
}

// 1. Your business logic. Every write goes through tx.
mux := xinbox.NewMux()
mux.Register("order.paid", xinbox.JSON(func(ctx context.Context, tx xinbox.Tx, o OrderPaid, m xinbox.Message) error {
    _, err := tx.ExecContext(ctx, `UPDATE orders SET status = 'paid' WHERE id = $1`, o.OrderID)
    return err
}))

// 2. A worker processes stored messages: retries, backoff, dead-letter, ordering.
worker := xinbox.NewWorker(store, mux, xinbox.WithCleanup(time.Minute, 14*24*time.Hour))
go worker.Run(ctx)

// 3. The consumer stores messages (duplicates are dropped) and acks Kafka at once.
group, err := sarama.NewConsumerGroup(brokers, "billing", kafka.NewSaramaConfig())
if err != nil {
    log.Fatal(err)
}
enqueue := xinbox.NewEnqueuer(store, db, xinbox.WithNotify(worker.Notify))
consumer := kafka.New(group, []string{"orders"}, enqueue, kafka.Config{})
log.Fatal(consumer.Run(ctx)) // returns nil once ctx is cancelled
```

## Two ways to process

| | Durable inbox (`Enqueuer` + `Worker`) | Inline (`Processor`) |
|---|---|---|
| Flow | consume → store → **ack** → process later | consume → process → **ack** |
| Broker sees | A fast consumer that never blocks | Backpressure from your handler |
| A failing message | Retried from the inbox with backoff; the broker is not involved | Redelivered by the broker (or handed to a worker with `WithHandoff`) |
| Ordering | Per key, in the inbox; strict with `WithOrdering()` | Whatever the broker gives you |
| Latency | One poll (instant with `Notify` / `pgnotify`) | None |
| Use when | Default choice; Kafka partitions; slow or flaky handlers | Small, fast handlers; you want the broker to own retries |

**Inline:**

```go
p := xinbox.NewProcessor(store, mux)                 // store: postgres.New(db), ...
consumer := nats.New(jsConsumer, p, nats.Config{})    // a Processor is a Receiver too

out, err := p.Process(ctx, msg)                       // or call it yourself
// out: OutcomeProcessed, OutcomeDuplicate, OutcomeDead, OutcomeRetry
// err == nil → ack the broker; err != nil → let it redeliver
```

Inline failures are still counted in the inbox: after `MaxAttempts` the message is dead-lettered (kept in the
table for inspection and `Requeue`) and `Process` returns `OutcomeDead` with a nil error, so the broker stops
redelivering it. With `xinbox.WithHandoff()`, the first retryable failure parks the message in the inbox and
acks the broker; run a `Worker` on the same store to retry it.

## Writing handlers

```go
type Handler interface {
    Handle(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error
}
```

- **Write through `tx`.** It is a `*sql.Tx` (`xinbox.SQLTx(tx)` returns it typed), and it satisfies sqlc's
  `DBTX`, so generated queries work directly: `queries.New(tx).MarkPaid(ctx, id)`.
- **Return** `nil` to commit, an error to roll back and retry with backoff, `xinbox.Permanent(err)` to
  dead-letter at once (bad payload, impossible state), or `xinbox.RetryAfter(err, d)` to retry after a
  specific delay (a rate limit's `Retry-After`).
- **External side effects** (HTTP calls, emails, payments) can't join your transaction. They run at least
  once, so pass `m.ID` as their idempotency key — most payment and email APIs accept one.
- **Honor `ctx`.** It is cancelled at the handler timeout (default 30s); a timed-out attempt rolls back.
- **Panics** are recovered and count as a failed attempt.

**Dispatching by type:**

```go
mux := xinbox.NewMux()
mux.Register("order.created", createdHandler)
mux.RegisterFunc("order.cancelled", func(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error { ... })
mux.Register("order.paid", xinbox.JSON(func(ctx context.Context, tx xinbox.Tx, v OrderPaid, m xinbox.Message) error { ... }))
mux.Default(xinbox.Discard) // skip types this service doesn't care about (default: dead-letter them)

handler := xinbox.Chain(mux, xotel.Middleware(), myLoggingMiddleware)
```

## Consumers

```go
// Kafka consumer group
group, _ := sarama.NewConsumerGroup(brokers, "billing", kafka.NewSaramaConfig())
c := kafka.New(group, []string{"orders"}, receiver, kafka.Config{})

// NATS JetStream (durable pull consumer)
cons, _ := js.Consumer(ctx, "ORDERS", "billing")
c := nats.New(cons, receiver, nats.Config{})

// RabbitMQ
c, err := rabbitmq.New(rabbitmq.Config{URL: "amqp://guest:guest@localhost:5672/", Queue: "billing"}, receiver)

// Redis Streams
c := redis.New(rdb, receiver, redis.Config{Streams: []string{"orders"}, Group: "billing", CreateGroup: true})

// Amazon SQS (set SNSEnvelope for SNS → SQS without raw delivery)
c := sqs.New(sqsClient, receiver, sqs.Config{QueueURL: queueURL})

// Google Cloud Pub/Sub
c := gcppubsub.New(client.Subscriber("billing-sub"), receiver, gcppubsub.Config{})

go c.Run(ctx) // reconnects and retries with backoff; returns nil when ctx is cancelled
```

`receiver` is an `xinbox.Enqueuer` (durable inbox) or an `xinbox.Processor` (inline) — or any
`xinbox.Receiver`. What each consumer does with the result:

| Result of `Receive` | Kafka | NATS | RabbitMQ | Redis Streams | SQS | Pub/Sub |
|---|---|---|---|---|---|---|
| `nil` (accepted) | mark offset | `Ack` | `Ack` | `XACK` | delete | `Ack` |
| retryable error | retry in place with backoff (blocks the partition) | `NakWithDelay(backoff)` | wait backoff, `Nack(requeue)` | stays pending, reclaimed after `MinIdle` | visibility timeout = backoff (FIFO: the rest of its message group waits too) | `Nack` (subscription retry policy) |
| `Permanent` error | log, mark offset | `Term` | `Reject` → your dead-letter exchange | log, `XACK` | log, delete | log, `Ack` |

Kafka and SQS FIFO keep their order with an inline `Processor` too: after a retryable failure, later messages
of the same partition (Kafka) or message group (FIFO) are not handed to it until the failed one succeeds.
With an `Enqueuer`, "retryable" only happens when your database is unreachable; handler failures are retried
from the inbox and never reach the broker.

## Message identity

The message ID is the de-duplication key, so it must be **the same on every redelivery** of the same message.
Each consumer picks the best ID available:

| | ID (first found) | Key | Type | Topic |
|---|---|---|---|---|
| Kafka | `outbox-id` header → `topic/partition/offset` | record key | `outbox-type` | topic |
| NATS | `Nats-Msg-Id` → `outbox-id` → `stream/sequence` | `outbox-key` | `outbox-type` | subject |
| RabbitMQ | `message-id` → `outbox-id` (required) | `outbox-key` | AMQP type → `outbox-type` | routing key |
| Redis | `id` field → `outbox-id` → `stream/entry-id` | `key` field | `type` field | stream |
| SQS | `outbox-id` → SNS `MessageId` → FIFO dedup ID → `MessageId` | `outbox-key` → `MessageGroupId` | `outbox-type` | queue name |
| Pub/Sub | `outbox-id` → message ID | `outbox-key` → ordering key | `outbox-type` | subscription |

The `outbox-*` headers are what [xoutbox](https://github.com/Ali127Dev/xoutbox) publishers write, so a message
that xoutbox published twice (it is at-least-once too) is still processed once. Broker-native IDs only catch
broker redeliveries; if your producer may send the same logical message twice, give it a stable ID. Override
the choice with each consumer's `Config.ID`, and use `xinbox.HashID(parts...)` to build an ID from a natural key
(`xinbox.HashID("payment", paymentID)`).

## Guarantees and ordering

- **Exactly once:** database writes made through the handler's `tx`, per message ID, for as long as the
  message's de-duplication record is kept.
- **At least once:** everything else the handler does. Make it idempotent with `m.ID`.
- **No lost messages:** an `Enqueuer` returns only after the insert committed, and consumers ack only then.
- **Concurrent duplicates:** two deliveries of one message at the same moment serialize on the row lock; the
  second sees "processed" and is skipped.
- **Slow handlers:** a handler that outlives its lease keeps the row locked, so another worker can't claim and
  run it again; when it finally commits, its lease check still guards the result.
- **Ordering:** within a batch, messages with the same `Key` run one after another; after a failure the rest of
  the key waits for the next attempt. `WithOrdering()` on the store makes the order strict across retries and
  workers: a message is claimed only once every older message with its key is processed or dead-lettered.

## Idempotent APIs (Idempotency-Key)

The same problem exists on the request side: a client retries a `POST` that timed out. `idempotency`
implements the IETF *Idempotency-Key* header the way Stripe does:

```go
keeper := idempotency.New(postgres.NewIdempotencyStore(db),
    idempotency.WithTTL(24*time.Hour), // how long results are replayed
)
api := idempotency.Middleware(keeper,
    idempotency.WithScope(func(r *http.Request) string { return auth.UserID(r) }), // never share keys across users
    idempotency.WithRequired(),                                                   // 400 without a key
)
mux.Handle("POST /payments", api(paymentsHandler))
```

| Request | Response |
|---|---|
| First request with a key | Runs the handler, stores and returns its response |
| Same key, same request, after it finished | The stored response, with `Idempotent-Replayed: true`, without running the handler |
| Same key while the first is still running | `409 Conflict` + `Retry-After` |
| Same key, different method/path/body | `422 Unprocessable Content` |
| Handler answered `5xx` | Sent as is, not stored: the client may retry with the same key |
| Invalid key / missing key with `WithRequired` | `400 Bad Request` |
| Store unavailable | `503` (or serve unprotected with `WithFailOpen`) |

Errors are RFC 9457 `application/problem+json`. While a request runs, a heartbeat extends its lock, so long
requests stay protected; if the process dies, the lock expires (`WithLockTimeout`, default 1 minute) and a retry
may proceed. Outside HTTP — gRPC, jobs, CLIs — use the keeper directly:

```go
res, err := keeper.Do(ctx, key, idempotency.Fingerprint(reqBytes), func(ctx context.Context) ([]byte, error) {
    return chargeCard(ctx, req)
})
receipt, replayed, err := idempotency.DoJSON(ctx, keeper, key, fp, func(ctx context.Context) (Receipt, error) { ... })
```

Run `store.Cleanup(ctx)` periodically (e.g. hourly) to delete expired keys from the SQL stores.

## Worker configuration

| Option | Default | Description |
|---|---|---|
| `WithBatchSize(n)` | 100 | Messages claimed per poll |
| `WithConcurrency(n)` | 8 | Key groups processed in parallel; each in-flight message holds one DB connection |
| `WithPollInterval(d)` | 1s | Idle poll interval; while work flows the worker polls immediately |
| `WithHandlerTimeout(d)` | 30s | Timeout per handler call |
| `WithLease(d)` | max(30s, 3×handler timeout) | How long claimed messages stay leased; never below 2× handler timeout |
| `WithStoreTimeout(d)` | 30s | Timeout per store call |
| `WithBackoff(b)` | exp 1s→5m + jitter | `ExponentialBackoff(base, max)`, `ConstantBackoff(d)` or your own func |
| `WithCleanup(every, retention)` | 1m, keep forever | Housekeeping interval and how long processed messages are kept for de-duplication |
| `WithWorkerID(id)` | host-pid-rand | Lease owner name; unique per worker |
| `WithLogger(l)` | `slog.Default()` | Structured logger |
| `WithHooks(h)` | none | `OnProcessed`, `OnFailed`, `OnDuplicate`, `OnReceived`, `OnStoreError`, `OnBatch`. Additive |
| `WithNotify(fn)` | none | Enqueuer: call `fn` (e.g. `worker.Notify`) after storing new messages |
| `WithHandoff()` | off | Processor: park retryable failures in the inbox for a worker |

Store options: `WithTable(name)`, `WithOrdering()`, `WithMaxAttempts(n)` (default 10), `WithDiscardPayload()`
(empty the payload once processed, to keep de-duplication records small) and, on PostgreSQL, `WithNotify(channel)`.

`worker.RunOnce(ctx)` processes one batch — for cron jobs, Lambdas and tests. `worker.Health().Healthy(maxAge)`
backs liveness and readiness probes.

**Instant wake-up across processes (PostgreSQL):**

```go
store := postgres.New(db, postgres.WithNotify("inbox"))          // Insert also runs pg_notify on commit
worker := xinbox.NewWorker(store, mux, xinbox.WithPollInterval(30*time.Second))
go pgnotify.Listen(ctx, dsn, "inbox", worker.Notify)            // reconnects automatically
```

## Observability

**Prometheus:**

```go
m, err := xprom.NewMetrics(prometheus.DefaultRegisterer)
worker := xinbox.NewWorker(store, mux, xinbox.WithHooks(m.Hooks()))
enqueue := xinbox.NewEnqueuer(store, db, xinbox.WithHooks(m.Hooks()))
keeper := idempotency.New(keys, idempotency.WithHooks(m.IdempotencyHooks()))
prometheus.MustRegister(xprom.NewStatsCollector(store)) // once per inbox table
```

Series: `xinbox_messages_processed_total{topic}`, `xinbox_messages_failed_total{topic,dead}`,
`xinbox_messages_duplicate_total{topic}`, `xinbox_messages_received_total{result}`,
`xinbox_processing_duration_seconds{topic}`, `xinbox_processing_lag_seconds{topic}`,
`xinbox_batch_duration_seconds`, `xinbox_batch_messages{result}`, `xinbox_store_errors_total{op}`,
`xinbox_idempotency_requests_total{result}`, `xinbox_backlog_messages{status}`,
`xinbox_backlog_oldest_due_seconds`.

Suggested alerts: `xinbox_backlog_oldest_due_seconds > 300` (processing is stuck) and
`increase(xinbox_backlog_messages{status="dead"}[1h]) > 0` (messages were dead-lettered).

**OpenTelemetry:**

```go
handler := xinbox.Chain(mux, xotel.Middleware(xotel.WithMessagingSystem("kafka")))
```

Each handler call is a CONSUMER span, child of the producer's span found in the message headers (`traceparent`,
as written by xoutbox's `otel` package or any instrumented producer). `xotel.WithLinks()` starts a new trace
linked to the producer instead.

**Logging:** every failure is logged with `message_id`, `topic`, `type`, `attempt`, `dead` and `retry_in`.

## Operations

```go
n, err := store.Requeue(ctx)                     // replay every dead message
n, err := store.Requeue(ctx, id1, id2)           // replay specific messages
st, err := store.Stats(ctx)                      // Pending, Processing, Dead, OldestPending
status, found, err := store.Lookup(ctx, id)      // was this message received / processed?
deleted, err := store.Cleanup(ctx, 14*24*time.Hour)
fmt.Println(store.SchemaSQL())                   // DDL for your migration tool
```

```sql
-- inspect the dead-letter queue
SELECT id, topic, message_type, attempts, last_error, received_at FROM inbox WHERE status = 'dead';
```

## Schema

`store.Migrate(ctx)` creates the tables and indexes idempotently. To manage them yourself, use
`store.SchemaSQL()` or copy [`postgres/schema.sql`](postgres/schema.sql), [`mysql/schema.sql`](mysql/schema.sql)
or [`sqlite/schema.sql`](sqlite/schema.sql) (and the `idempotency.sql` next to each) into your migrations,
replacing `{t}` / `{n}` with the table name.

All timestamps come from the **database clock**, so app-server clock skew doesn't matter. Table names are
validated as SQL identifiers. On MySQL, IDs and keys compare byte for byte (`utf8mb4_bin`).

**SQLite.** A handler's transaction holds SQLite's single write lock while it runs. Open the database with
WAL and a busy timeout above your handler timeout, e.g.
`file:app.db?_pragma=busy_timeout(60000)&_pragma=journal_mode(WAL)`, and prefer `WithConcurrency(1)`.

## Testing your code

`memstore` implements every contract in memory (handlers get a nil `Tx`):

```go
store := memstore.New()
_, _ = store.Insert(ctx, nil, xinbox.NewMessage("1", "orders", "order.paid", payload))
_, _ = xinbox.NewWorker(store, mux).RunOnce(ctx)
dead := store.Records(xinbox.StatusDead) // assert on outcomes
```

For the HTTP middleware, use `memstore.NewIdempotencyStore()`.

## Custom stores

Implement `xinbox.Store` (worker), `xinbox.DirectStore` (inline) and `xinbox.Writer` (enqueuer) for another
database — or `idempotency.Store` for another key store — and prove it with the conformance suites the built-in
stores pass:

```go
func TestConformance(t *testing.T) {
    storetest.Run(t, storetest.Harness[*mystore.Store]{
        New:    func(t *testing.T, cfg storetest.Config) *mystore.Store { return mystore.New(...) },
        Insert: func(ctx context.Context, s *mystore.Store, msgs ...xinbox.Message) (int64, error) { return s.Insert(ctx, db, msgs...) },
        // Effect / Effects prove that handler writes are transactional.
    })
    storetest.RunIdempotency(t, func(t *testing.T) idempotency.Store { return mystore.NewKeys(...) })
}
```

## Production checklist

- **Write through `tx`** in handlers, and give external calls `m.ID` as their idempotency key.
- **Pick stable message IDs.** Publish with xoutbox or set a deterministic ID; random IDs defeat de-duplication.
- **Set a retention longer than any replay window**, e.g. `WithCleanup(time.Minute, 14*24*time.Hour)`. A
  redelivery that arrives after its record was deleted is processed again. Consider `WithDiscardPayload()` to
  keep old records small.
- **Keep cleanup enabled** on at least one worker: it also dead-letters messages whose last lease expired.
- **Size the connection pool** for `WithConcurrency` (one connection per in-flight message) plus consumers.
- **Alert** on dead-lettered messages and on `xinbox_backlog_oldest_due_seconds`.
- **Kafka:** with the inline `Processor`, a retryable failure blocks its partition; prefer the `Enqueuer`, or
  `WithHandoff()`.
- **RabbitMQ:** configure a dead-letter exchange; producers must set `message-id` (xoutbox does).
- **SQS:** set the queue's visibility timeout above your handler timeout when processing inline, and a redrive
  policy as a last resort.
- **Pub/Sub:** configure a retry policy (and a dead-letter topic) on the subscription.
- **HTTP:** always use `WithScope` in multi-user APIs, and run the idempotency store's `Cleanup` periodically.

## Development

```bash
make test               # unit tests (integration tests skip without services)
make test-integration   # starts PostgreSQL, MySQL, Kafka, NATS, RabbitMQ, Redis and ElasticMQ via docker compose
make lint               # gofmt, go vet, golangci-lint
```

## License

MIT
