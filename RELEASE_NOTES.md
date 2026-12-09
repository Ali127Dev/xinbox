# xinbox v1.0.0

The first release of xinbox: a transactional inbox and idempotency toolkit for Go. Brokers deliver messages at least once — xinbox makes your service process each one **exactly once**.

```sh
go get github.com/Ali127Dev/xinbox@v1.0.0
```

## Highlights

### 🎯 Exactly-once processing

Each message is recorded in the **same database transaction** as the writes your handler makes. A redelivery finds the record and is skipped; a failure rolls both back. Concurrent duplicates serialize on the row lock, and a slow handler keeps its row locked so no other worker can run it twice.

### 🔀 Two ways to process

| | |
|---|---|
| **Durable inbox** | `Enqueuer` stores the message and the broker is acked at once; `Worker`s process it with leases, backoff, dead-lettering and per-key ordering |
| **Inline** | `Processor` handles the message in the consumer callback; poison messages are dead-lettered after their attempt limit; `WithHandoff` parks failures for a worker |

### 🔌 Adapters

| | |
|---|---|
| **Stores** | PostgreSQL · MySQL/MariaDB · SQLite · memstore |
| **Consumers** | Kafka · NATS JetStream · RabbitMQ · Redis Streams · Amazon SQS (+SNS) · Google Cloud Pub/Sub |
| **APIs** | `Idempotency-Key` HTTP middleware and `Keeper.Do` for any operation |
| **Observability** | Prometheus metrics · OpenTelemetry consumer spans · `Health()` · `Stats()` |
| **Latency** | `worker.Notify()` and PostgreSQL `LISTEN/NOTIFY` wake-ups |

Pairs with [xoutbox](https://github.com/Ali127Dev/xoutbox): consumers read its `outbox-id` header, so events are de-duplicated end to end.

### ✅ Verified behaviour

- Public conformance suites (`storetest`) run against real PostgreSQL, MySQL and SQLite, and memstore. They cover de-duplication, leases, lock-holding slow handlers, transactional rollback of handler writes, inline and worker modes together, ordering, dead-letter/requeue, stats, reaping, 2,500-message batches and concurrent duplicates.
- Consumers are tested against real Kafka, NATS, RabbitMQ, Redis and ElasticMQ (SQS), and the Pub/Sub emulator.
- 200+ tests, all under `-race`. golangci-lint reports zero issues, and CI runs `govulncheck`.

See [README.md](README.md) for the full guide, including a production checklist.
