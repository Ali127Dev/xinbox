package xinbox

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"time"
)

// Backoff returns the delay before the next attempt, given the attempts made so far.
type Backoff func(attempt int) time.Duration

// ExponentialBackoff doubles the delay per attempt, starting at base and capped
// at maxDelay, with equal jitter (the result is uniformly distributed in
// [d/2, d]). It never overflows, and non-positive arguments are treated as 0.
func ExponentialBackoff(base, maxDelay time.Duration) Backoff {
	base, maxDelay = max(base, 0), max(maxDelay, 0)
	return func(attempt int) time.Duration {
		d := base
		for i := 1; i < attempt && d < maxDelay; i++ {
			d *= 2
		}
		d = min(d, maxDelay)
		half := d / 2
		return half + time.Duration(rand.Int64N(int64(d-half)+1)) //nolint:gosec // jitter, not security
	}
}

// ConstantBackoff always waits d.
func ConstantBackoff(d time.Duration) Backoff {
	return func(int) time.Duration { return d }
}

// BatchResult summarizes one claim/process cycle of a Worker, for metrics.
type BatchResult struct {
	Claimed   int           // messages claimed from the store
	Processed int           // handler succeeded and its transaction committed
	Failed    int           // handler (or its commit) failed: retried later or dead-lettered
	Dead      int           // subset of Failed moved to the dead-letter state
	Released  int           // handed back unattempted (blocked by an earlier failure or out of lease budget)
	LeaseLost int           // lease expired before the commit; another worker owns the message
	Duration  time.Duration // wall time of the whole cycle
}

// Hooks are optional callbacks for metrics and tracing. They run synchronously
// on the processing goroutine, so they must be fast and must not block. A
// panicking hook is recovered and logged. WithHooks may be given several
// times — every set of hooks is called.
type Hooks struct {
	// OnProcessed is called after a message's transaction committed. d is the
	// time spent in the handler and commit.
	OnProcessed func(m Message, d time.Duration)
	// OnFailed is called for each failed attempt. dead reports whether the
	// message was moved to the dead-letter state.
	OnFailed func(m Message, err error, dead bool)
	// OnDuplicate is called by Processor when a message was already processed
	// (or dead-lettered) and the handler was skipped.
	OnDuplicate func(m Message)
	// OnReceived is called by Enqueuer after each insert: stored messages were
	// new, duplicates were already in the inbox.
	OnReceived func(stored, duplicates int)
	// OnStoreError is called when a store operation fails. op is one of
	// "claim", "complete", "mark_failed", "cleanup", "insert", "process",
	// "record_failure".
	OnStoreError func(op string, err error)
	// OnBatch is called by Worker after each non-empty batch.
	OnBatch func(r BatchResult)
}

type options struct {
	batchSize       int
	concurrency     int
	pollInterval    time.Duration
	lease           time.Duration
	handlerTimeout  time.Duration
	storeTimeout    time.Duration
	backoff         Backoff
	cleanupInterval time.Duration
	retention       time.Duration
	owner           string
	logger          *slog.Logger
	hooks           []Hooks
	notify          []func()
	handoff         bool
}

// Option configures a Worker, Processor or Enqueuer. Each ignores the options
// that do not apply to it.
type Option func(*options)

// WithBatchSize sets how many messages a Worker claims per poll (default 100).
func WithBatchSize(n int) Option { return func(o *options) { o.batchSize = n } }

// WithConcurrency sets how many key groups a Worker processes in parallel
// (default 8). Messages sharing a key are always processed one at a time, in
// order. Each in-flight message holds one database connection.
func WithConcurrency(n int) Option { return func(o *options) { o.concurrency = n } }

// WithPollInterval sets the Worker's idle polling interval (default 1s). While
// work is flowing the worker polls again immediately.
func WithPollInterval(d time.Duration) Option { return func(o *options) { o.pollInterval = d } }

// WithLease sets how long claimed messages stay leased to a Worker (default
// max(30s, 3x handler timeout); never less than 2x handler timeout). The
// worker does not start a message it could not finish well inside the lease.
func WithLease(d time.Duration) Option { return func(o *options) { o.lease = d } }

// WithHandlerTimeout bounds each handler call (default 30s). The handler's
// context is cancelled when it elapses and the attempt counts as failed.
func WithHandlerTimeout(d time.Duration) Option { return func(o *options) { o.handlerTimeout = d } }

// WithStoreTimeout bounds each store call that does not run a handler —
// Claim, MarkFailed, Insert, Cleanup (default 30s) — and the commit overhead
// around a handler. Without a bound, a hung database connection would hang
// the worker, and graceful shutdown with it.
func WithStoreTimeout(d time.Duration) Option { return func(o *options) { o.storeTimeout = d } }

// WithBackoff sets the retry delay policy (default ExponentialBackoff(1s, 5m)).
func WithBackoff(b Backoff) Option { return func(o *options) { o.backoff = b } }

// WithCleanup sets how often a Worker runs housekeeping (default 1m; 0
// disables it) and how long processed messages are kept as de-duplication
// records (default 0 = forever). Keep retention longer than the longest time
// a broker may redeliver or replay a message. Housekeeping also dead-letters
// messages whose lease expired after their last attempt, so keep it enabled on
// at least one worker.
func WithCleanup(interval, retention time.Duration) Option {
	return func(o *options) { o.cleanupInterval, o.retention = interval, retention }
}

// WithWorkerID sets the lease owner name (default host-pid-random). It must be
// unique per running worker.
func WithWorkerID(id string) Option { return func(o *options) { o.owner = id } }

// WithLogger sets the structured logger (default slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithHooks installs metrics/tracing callbacks. It is additive: every Hooks
// value passed via any number of WithHooks options is called.
func WithHooks(h Hooks) Option { return func(o *options) { o.hooks = append(o.hooks, h) } }

// WithNotify makes an Enqueuer call fn after every insert that stored new
// messages — typically worker.Notify, so processing starts at once. Additive.
func WithNotify(fn func()) Option {
	return func(o *options) {
		if fn != nil {
			o.notify = append(o.notify, fn)
		}
	}
}

// WithHandoff makes a Processor hand retryable failures over to the inbox: the
// message is stored as pending with backoff and Process returns OutcomeRetry
// with a nil error, so the broker acknowledges it and a Worker retries it from
// the inbox table. A failing message then never blocks a Kafka partition or a
// FIFO queue. Without it (the default) Process returns the handler's error and
// the broker redelivers. Run a Worker on the same store when you enable it.
func WithHandoff() Option { return func(o *options) { o.handoff = true } }

func newOptions(opts []Option) options {
	o := options{cleanupInterval: time.Minute}
	for _, opt := range opts {
		opt(&o)
	}
	if o.batchSize <= 0 {
		o.batchSize = 100
	}
	if o.concurrency <= 0 {
		o.concurrency = 8
	}
	if o.pollInterval <= 0 {
		o.pollInterval = time.Second
	}
	if o.handlerTimeout <= 0 {
		o.handlerTimeout = 30 * time.Second
	}
	if o.storeTimeout <= 0 {
		o.storeTimeout = 30 * time.Second
	}
	if o.lease <= 0 {
		o.lease = max(30*time.Second, 3*o.handlerTimeout)
	}
	// A lease shorter than two handler runs could never finish a group safely.
	o.lease = max(o.lease, 2*o.handlerTimeout)
	if o.backoff == nil {
		o.backoff = ExponentialBackoff(time.Second, 5*time.Minute)
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	if o.owner == "" {
		host, _ := os.Hostname()
		o.owner = fmt.Sprintf("%s-%d-%s", host, os.Getpid(), NewID()[24:])
	}
	return o
}

// failure turns a failed attempt of m into the Failure to persist.
func (o *options) failure(m Message, err error) Failure {
	dead := IsPermanent(err) || (m.MaxAttempts > 0 && m.Attempts >= m.MaxAttempts)
	delay, ok := RetryDelay(err)
	if !ok {
		delay = o.backoff(m.Attempts)
	}
	return Failure{ID: m.ID, Attempts: m.Attempts, Delay: delay, Error: err.Error(), Dead: dead}
}

// eachHook calls fn for every installed Hooks value, containing panics so a
// faulty metrics callback can never crash processing or skip a commit.
func (o *options) eachHook(fn func(Hooks)) {
	for _, h := range o.hooks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					o.logger.Error("xinbox: hook panic", "worker", o.owner, "panic", r)
				}
			}()
			fn(h)
		}()
	}
}

func (o *options) storeError(op string, err error) {
	o.eachHook(func(h Hooks) {
		if h.OnStoreError != nil {
			h.OnStoreError(op, err)
		}
	})
}

func (o *options) failed(m Message, err error, dead bool) {
	o.eachHook(func(h Hooks) {
		if h.OnFailed != nil {
			h.OnFailed(m, err, dead)
		}
	})
}

func (o *options) processed(m Message, d time.Duration) {
	o.eachHook(func(h Hooks) {
		if h.OnProcessed != nil {
			h.OnProcessed(m, d)
		}
	})
}
