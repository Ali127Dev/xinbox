# xinbox

Transactional inbox and idempotency for Go: exactly-once processing on top of
at-least-once delivery.

> 🚧 Work in progress — the first release is under development.

Planned:

- Message de-duplication inside your business transaction
- Per-key ordering, retries with backoff, dead-letter queue, horizontal scaling
- HTTP `Idempotency-Key` middleware
- Consumers: Kafka, NATS, RabbitMQ, Redis, SQS, Google Cloud Pub/Sub
- Stores: PostgreSQL, MySQL, SQLite

Companion to [xoutbox](https://github.com/Ali127Dev/xoutbox).

## License

MIT
