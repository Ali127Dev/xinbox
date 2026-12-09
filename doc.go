// Package xinbox implements the transactional inbox pattern and idempotent
// processing: messages that brokers deliver at least once are processed
// exactly once, because each message is recorded in the same database
// transaction as the business writes it causes.
//
// # Pieces
//
//   - Message: what you receive (ID, topic, key, type, payload, headers). The
//     ID is the de-duplication key.
//   - Handler: your code. It gets a Tx; every write made through it commits
//     atomically with "this message is processed". Mux dispatches by type.
//   - Store: the inbox table. Built-in: postgres, mysql, sqlite, memstore.
//     Every store passes the storetest conformance suite.
//   - Receiver: what broker consumers deliver into. Built-in consumers:
//     kafka, nats, rabbitmq, redis, sqs, gcppubsub.
//   - Enqueuer + Worker (durable inbox): the Enqueuer stores messages and the
//     broker is acknowledged at once; Workers claim them with leases and
//     process them with retries, backoff, dead-lettering and per-key ordering.
//   - Processor (inline): processes a message in the consumer callback, in
//     one transaction, and recognizes redeliveries.
//   - Package idempotency: the same guarantee for requests — Idempotency-Key
//     HTTP middleware and Keeper.Do for any operation.
//
// # Guarantees
//
// Database writes made through the handler's Tx happen exactly once per
// message ID: the inbox row and the writes commit together, a duplicate finds
// the row and is skipped, and a failure rolls both back. Side effects outside
// the database (HTTP calls, emails) happen at least once — make them
// idempotent with the message ID as their idempotency key.
//
// Messages sharing a Key are processed in receive order within a batch; a
// failure holds back the rest of its key. For order across retries and
// workers, enable strict ordering on the store (postgres.WithOrdering and
// friends).
//
// Processed messages stay in the table as de-duplication records until the
// retention given to WithCleanup deletes them. Keep it longer than any
// redelivery or replay window of your brokers.
//
// # Operations
//
// Workers report Health for probes, accept Hooks for metrics (package
// prometheus) and tracing (package otel), and every store exposes Stats for
// backlog alerts. Dead-lettered messages are requeued with the store's Requeue.
package xinbox
