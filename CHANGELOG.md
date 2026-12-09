# Changelog

All notable changes to this module are documented here. Format loosely
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the module
follows [Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-09

The first release: a transactional inbox and idempotency toolkit for Go,
built to the same standard as [xoutbox](https://github.com/Ali127Dev/xoutbox).

### Added

- **Core (`xinbox`)**: `Message` (ID = de-duplication key), `Handler` with a
  transaction (`Tx`, sqlc-compatible), `Mux` dispatch by type, `JSON[T]`
  handlers, `Middleware`/`Chain`, `Permanent`, `RetryAfter`, `HashID`.
- **Durable inbox**: `Enqueuer` stores received messages with
  de-duplication and wakes workers; `Worker` claims with leases and processes
  each message in its own transaction, with exponential backoff, per-message
  attempt limits, dead-lettering, per-key ordering, lease-budget protection,
  handler and store timeouts, panic containment, `Health`, `Notify`,
  `RunOnce` and graceful shutdown.
- **Inline processing**: `Processor` handles a message inside the consumer
  callback in one transaction, recognizes redeliveries, counts failures in the
  inbox and dead-letters poison messages; `WithHandoff` parks retryable
  failures for a worker.
- **Stores**: PostgreSQL (`FOR UPDATE SKIP LOCKED`, single-round-trip claims,
  `LISTEN/NOTIFY` wake-ups via `postgres/pgnotify`), MySQL/MariaDB (UTC,
  byte-exact IDs), SQLite (any driver) and `memstore`. Strict ordering
  (`WithOrdering`), `WithMaxAttempts`, `WithDiscardPayload`, `Requeue`,
  `Stats`, `Lookup`, `Cleanup` with retention, `Migrate`, `SchemaSQL`.
- **Consumers**: `kafka` (sarama consumer groups), `nats` (JetStream pull),
  `rabbitmq` (auto-reconnect, dead-letter exchange), `redis` (Streams consumer
  groups with `XAUTOCLAIM` recovery), `sqs` (standard + FIFO, SNS envelopes,
  visibility-timeout backoff) and `gcppubsub`. All read xoutbox's
  `outbox-id`/`outbox-type`/`outbox-key` headers for end-to-end
  de-duplication.
- **Idempotency (`idempotency`)**: `Keeper.Do` / `DoJSON` with lock heartbeat,
  fingerprint checks and replay; HTTP `Idempotency-Key` middleware (409, 422,
  replay header, scopes, size limits, RFC 9457 errors, fail-open option);
  stores for PostgreSQL, MySQL, SQLite and memory.
- **Observability**: `prometheus` (processing, backlog and idempotency
  metrics) and `otel` (consumer spans that continue the producer's trace, or
  link to it).
- **Conformance suites** (`storetest.Run`, `storetest.RunIdempotency`), run
  against real PostgreSQL, MySQL and SQLite, including proofs that handler
  writes commit exactly once and roll back with failed attempts.
