package xinbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Worker processes messages from a durable inbox Store. Each message runs in
// its own transaction, which also marks it processed, so its database effects
// happen exactly once. Run any number of workers across any number of
// processes: leases spread the work and recover messages from crashed workers.
type Worker struct {
	store Store
	h     Handler
	o     options
	wake  chan struct{}

	mu     sync.Mutex
	health Health
}

// Health is a point-in-time view of a worker's health, for readiness/liveness
// probes and dashboards.
type Health struct {
	Running             bool      // Run is executing
	LastPoll            time.Time // last time a poll finished, successfully or not
	LastSuccess         time.Time // last time a poll finished without error
	ConsecutiveFailures int       // polls in a row that returned an error
	LastError           string    // error of the last failed poll, if any
}

// Healthy reports whether the worker is running and has completed a successful
// poll within maxAge. Use a maxAge comfortably above the poll interval plus the
// store timeout.
func (h Health) Healthy(maxAge time.Duration) bool {
	return h.Running && !h.LastSuccess.IsZero() && time.Since(h.LastSuccess) <= maxAge
}

// NewWorker creates a worker. It panics if store or h is nil.
func NewWorker(store Store, h Handler, opts ...Option) *Worker {
	if store == nil || h == nil {
		panic("xinbox: NewWorker: store and handler must not be nil")
	}
	return &Worker{store: store, h: h, o: newOptions(opts), wake: make(chan struct{}, 1)}
}

// ID returns the lease owner name of this worker.
func (w *Worker) ID() string { return w.o.owner }

// Health returns the worker's current health snapshot.
func (w *Worker) Health() Health {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.health
}

// Notify wakes the worker immediately, e.g. right after messages were stored.
// It never blocks and is safe to call from any goroutine.
func (w *Worker) Notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run polls until ctx is cancelled. The in-flight batch is always finished
// before Run returns, so shutdown never loses state. Returns nil on graceful
// shutdown.
func (w *Worker) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	if c, ok := w.store.(Cleaner); ok && w.o.cleanupInterval > 0 {
		wg.Go(func() { w.cleanupLoop(ctx, c) })
	}

	w.setRunning(true)
	defer w.setRunning(false)

	// The batch in flight when ctx is cancelled must still be finished, so
	// polls run on a context that ignores cancellation; every store and
	// handler call inside is bounded by its own timeout instead.
	work := context.WithoutCancel(ctx)
	timer := time.NewTimer(0)
	defer timer.Stop()
	streak := 0
	w.o.logger.Info("xinbox: worker started", "worker", w.o.owner)

	for {
		select {
		case <-ctx.Done():
			w.o.logger.Info("xinbox: worker stopped", "worker", w.o.owner)
			return nil
		case <-timer.C:
		case <-w.wake:
		}
		if ctx.Err() != nil {
			continue
		}

		res, err := w.runOnce(work)
		next := w.o.pollInterval
		switch {
		case err != nil:
			streak++
			next = min(max(w.o.pollInterval, time.Second)<<min(streak, 5), 30*time.Second)
			w.o.logger.Error("xinbox: batch failed", "worker", w.o.owner, "err", err, "retry_in", next)
		case res.Claimed >= w.o.batchSize || res.Processed > 0:
			// More work is likely: a full batch, or (with strict ordering,
			// where a claim returns one message per key) the next message of
			// a key that just made progress. Poll again right away.
			streak, next = 0, 0
		default:
			streak = 0
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(next)
	}
}

// RunOnce claims and processes a single batch and returns the number of
// messages claimed. Useful for tests, cron jobs and serverless environments.
// Once messages are claimed they are processed and their outcome recorded even
// if ctx is cancelled meanwhile (every call stays bounded by its timeout).
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	res, err := w.runOnce(ctx)
	return res.Claimed, err
}

func (w *Worker) runOnce(ctx context.Context) (res BatchResult, err error) {
	defer func() { w.recordPoll(err) }()

	start := time.Now()
	// Taken before Claim, so it is a conservative bound on when the lease ends.
	leaseEnd := start.Add(w.o.lease)

	claimCtx, cancel := context.WithTimeout(ctx, w.o.storeTimeout)
	msgs, err := w.store.Claim(claimCtx, w.o.owner, w.o.batchSize, w.o.lease)
	cancel()
	if err != nil {
		w.o.storeError("claim", err)
		return res, fmt.Errorf("xinbox: claim: %w", err)
	}
	if len(msgs) == 0 {
		return res, nil
	}

	work := context.WithoutCancel(ctx)
	var (
		mu   sync.Mutex
		wg   sync.WaitGroup
		errs []error
		sem  = make(chan struct{}, w.o.concurrency)
	)
	for _, g := range groupByKey(msgs) {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			r, err := w.processGroup(work, g, leaseEnd)
			mu.Lock()
			defer mu.Unlock()
			res.Processed += r.Processed
			res.Failed += r.Failed
			res.Dead += r.Dead
			res.Released += r.Released
			res.LeaseLost += r.LeaseLost
			if err != nil {
				errs = append(errs, err)
			}
		})
	}
	wg.Wait()
	res.Claimed, res.Duration = len(msgs), time.Since(start)
	w.o.eachHook(func(h Hooks) {
		if h.OnBatch != nil {
			h.OnBatch(res)
		}
	})
	return res, errors.Join(errs...)
}

// processGroup processes messages sharing a key one after another, in order.
// When one fails, the rest of the group is released without consuming an
// attempt, so a later message never overtakes an earlier one. Messages that
// could not be processed well inside the lease are released the same way.
func (w *Worker) processGroup(ctx context.Context, g []Message, leaseEnd time.Time) (BatchResult, error) {
	var (
		res  BatchResult
		errs []error
		// Room needed to run one more handler and commit inside the lease.
		budget = w.o.handlerTimeout + w.o.lease/10
	)
	release := func(rest []Message, delay time.Duration, reason string) {
		for _, m := range rest {
			f := Failure{ID: m.ID, Attempts: m.Attempts - 1, Delay: delay, Error: reason}
			if err := w.markFailed(ctx, f); err != nil {
				errs = append(errs, err)
				continue
			}
			res.Released++
		}
	}
	for i, m := range g {
		if time.Until(leaseEnd) < budget {
			release(g[i:], 0, "lease budget exhausted")
			break
		}
		start := time.Now()
		herr, err := w.process(ctx, m)
		switch {
		case err == nil:
			res.Processed++
			w.o.processed(m, time.Since(start))
			continue
		case herr == nil && errors.Is(err, ErrLeaseLost):
			res.LeaseLost++
			w.o.logger.Warn("xinbox: lease lost", "worker", w.o.owner, "message_id", m.ID, "topic", m.Topic, "type", m.Type)
			release(g[i+1:], 0, "blocked by message "+m.ID+" (lease lost)")
			return res, errors.Join(errs...)
		case herr == nil:
			// The handler succeeded (or never ran) but the transaction did
			// not commit: a store problem. Retry like a handler failure.
			w.o.storeError("complete", err)
			herr = err
		}
		f := w.o.failure(m, herr)
		if err := w.markFailed(ctx, f); err != nil {
			errs = append(errs, err)
		} else {
			res.Failed++
			if f.Dead {
				res.Dead++
			}
			w.logFailure(ctx, m, f, herr)
			w.o.failed(m, herr, f.Dead)
		}
		delay := f.Delay
		if f.Dead {
			delay = 0
		}
		release(g[i+1:], delay, "blocked by failed message "+m.ID)
		break
	}
	return res, errors.Join(errs...)
}

// process runs the handler for m inside the store's transaction. herr is the
// handler's own error (nil if it succeeded or never ran); err is what
// Complete returned.
func (w *Worker) process(ctx context.Context, m Message) (herr, err error) {
	ctx, cancel := context.WithTimeout(ctx, w.o.handlerTimeout+w.o.storeTimeout)
	defer cancel()
	err = w.store.Complete(ctx, w.o.owner, m.ID, func(ctx context.Context, tx Tx) error {
		herr = callHandler(ctx, w.h, tx, m, w.o.handlerTimeout)
		return herr
	})
	if err == nil {
		herr = nil
	}
	return herr, err
}

// callHandler runs h with the handler timeout and turns a panic into an error,
// so the transaction rolls back and the attempt counts as failed.
func callHandler(ctx context.Context, h Handler, tx Tx, m Message, timeout time.Duration) (err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("xinbox: handler panic: %v", r)
		}
	}()
	err = h.Handle(ctx, tx, m)
	if err == nil && ctx.Err() != nil {
		// The handler ignored its deadline; its work may be incomplete.
		err = fmt.Errorf("xinbox: handler timed out: %w", ctx.Err())
	}
	return err
}

func (w *Worker) markFailed(ctx context.Context, f Failure) error {
	if err := storeCall(ctx, w.o.storeTimeout, func(ctx context.Context) error {
		return w.store.MarkFailed(ctx, w.o.owner, f)
	}); err != nil {
		w.o.storeError("mark_failed", err)
		return fmt.Errorf("xinbox: mark failed %s: %w", f.ID, err)
	}
	return nil
}

func (w *Worker) logFailure(ctx context.Context, m Message, f Failure, err error) {
	lvl := slog.LevelWarn
	if f.Dead {
		lvl = slog.LevelError
	}
	w.o.logger.Log(ctx, lvl, "xinbox: processing failed", "worker", w.o.owner, "message_id", m.ID,
		"topic", m.Topic, "type", m.Type, "attempt", m.Attempts, "dead", f.Dead, "retry_in", f.Delay, "err", err)
}

// storeCall runs fn with timeout and a few quick retries.
func storeCall(ctx context.Context, timeout time.Duration, fn func(ctx context.Context) error) error {
	var err error
	for i := range 3 {
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		err = fn(callCtx)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(i+1) * 100 * time.Millisecond):
		}
	}
	return err
}

func (w *Worker) cleanupLoop(ctx context.Context, c Cleaner) {
	t := time.NewTicker(w.o.cleanupInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cctx, cancel := context.WithTimeout(ctx, w.o.storeTimeout)
			n, err := c.Cleanup(cctx, w.o.retention)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					w.o.storeError("cleanup", err)
					w.o.logger.Error("xinbox: cleanup failed", "worker", w.o.owner, "err", err)
				}
			} else if n > 0 {
				w.o.logger.Info("xinbox: cleanup", "worker", w.o.owner, "deleted", n)
			}
		}
	}
}

func (w *Worker) setRunning(running bool) {
	w.mu.Lock()
	w.health.Running = running
	w.mu.Unlock()
}

func (w *Worker) recordPoll(err error) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.health.LastPoll = now
	if err != nil {
		w.health.ConsecutiveFailures++
		w.health.LastError = err.Error()
		return
	}
	w.health.LastSuccess = now
	w.health.ConsecutiveFailures = 0
	w.health.LastError = ""
}

func groupByKey(msgs []Message) [][]Message {
	groups := make([][]Message, 0, len(msgs))
	idx := make(map[string]int)
	for _, m := range msgs {
		if m.Key != "" {
			if i, ok := idx[m.Key]; ok {
				groups[i] = append(groups[i], m)
				continue
			}
			idx[m.Key] = len(groups)
		}
		groups = append(groups, []Message{m})
	}
	return groups
}
