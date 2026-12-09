package xinbox_test

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func msg(id string) xinbox.Message {
	return xinbox.NewMessage(id, "orders", "order.created", []byte(id))
}

func insert(t *testing.T, s *memstore.Store, msgs ...xinbox.Message) {
	t.Helper()
	if _, err := s.Insert(context.Background(), nil, msgs...); err != nil {
		t.Fatal(err)
	}
}

func statusOf(t *testing.T, s *memstore.Store, id string) memstore.Record {
	t.Helper()
	for _, r := range s.Records() {
		if r.Message.ID == id {
			return r
		}
	}
	t.Fatalf("no record %s", id)
	return memstore.Record{}
}

// recorder is a handler that records calls and fails per a plan.
type recorder struct {
	mu    sync.Mutex
	calls []string
	fail  map[string]error
}

func (r *recorder) Handle(_ context.Context, _ xinbox.Tx, m xinbox.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, m.ID)
	return r.fail[m.ID]
}

func (r *recorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func TestWorkerProcessesAndReportsHooks(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("a"), msg("b"))
	var (
		processed atomic.Int32
		batch     xinbox.BatchResult
	)
	h := &recorder{}
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithHooks(xinbox.Hooks{
		OnProcessed: func(xinbox.Message, time.Duration) { processed.Add(1) },
		OnBatch:     func(r xinbox.BatchResult) { batch = r },
	}), xinbox.WithHooks(xinbox.Hooks{
		OnProcessed: func(xinbox.Message, time.Duration) { panic("faulty hook") },
	}))
	n, err := w.RunOnce(ctx)
	if err != nil || n != 2 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	if processed.Load() != 2 || batch.Claimed != 2 || batch.Processed != 2 || batch.Duration <= 0 {
		t.Fatalf("hooks: processed=%d batch=%+v", processed.Load(), batch)
	}
	if got := s.Records(xinbox.StatusProcessed); len(got) != 2 {
		t.Fatalf("processed records %+v", got)
	}
	if n, _ := w.RunOnce(ctx); n != 0 {
		t.Fatal("processed messages claimed again")
	}
	if hl := w.Health(); hl.Running || hl.LastSuccess.IsZero() || hl.ConsecutiveFailures != 0 {
		t.Fatalf("health %+v", hl)
	}
}

func TestWorkerRetriesThenDeadLetters(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("a").WithMaxAttempts(3))
	h := &recorder{fail: map[string]error{"a": errors.New("downstream unavailable")}}
	var deadHook atomic.Bool
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithBackoff(xinbox.ConstantBackoff(0)),
		xinbox.WithHooks(xinbox.Hooks{OnFailed: func(_ xinbox.Message, _ error, dead bool) {
			if dead {
				deadHook.Store(true)
			}
		}}))
	for range 3 {
		if _, err := w.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r := statusOf(t, s, "a")
	if r.Status != xinbox.StatusDead || r.Message.Attempts != 3 || !strings.Contains(r.LastError, "downstream") || !deadHook.Load() {
		t.Fatalf("record %+v dead hook %v", r, deadHook.Load())
	}
	if len(h.seen()) != 3 {
		t.Fatalf("handler ran %d times", len(h.seen()))
	}
}

func TestWorkerPermanentAndRetryAfter(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("perm"), msg("later"))
	h := &recorder{fail: map[string]error{
		"perm":  xinbox.Permanent(errors.New("invalid payload")),
		"later": xinbox.RetryAfter(errors.New("rate limited"), time.Hour),
	}}
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithBackoff(xinbox.ConstantBackoff(0)))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if r := statusOf(t, s, "perm"); r.Status != xinbox.StatusDead || r.Message.Attempts != 1 {
		t.Fatalf("permanent error not dead-lettered at once: %+v", r)
	}
	if n, _ := w.RunOnce(ctx); n != 0 {
		t.Fatal("RetryAfter delay ignored")
	}
	if r := statusOf(t, s, "later"); r.Status != xinbox.StatusPending {
		t.Fatalf("later: %+v", r)
	}
}

func TestWorkerKeepsKeyOrder(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("k1").WithKey("k"), msg("k2").WithKey("k"), msg("free"))
	h := &recorder{fail: map[string]error{"k1": errors.New("boom")}}
	var res xinbox.BatchResult
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithBackoff(xinbox.ConstantBackoff(0)),
		xinbox.WithHooks(xinbox.Hooks{OnBatch: func(r xinbox.BatchResult) { res = r }}))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range h.seen() {
		if id == "k2" {
			t.Fatal("k2 processed although k1 before it failed")
		}
	}
	if res.Processed != 1 || res.Failed != 1 || res.Released != 1 {
		t.Fatalf("batch %+v", res)
	}
	if r := statusOf(t, s, "k2"); r.Status != xinbox.StatusPending || r.Message.Attempts != 0 {
		t.Fatalf("released message lost an attempt: %+v", r)
	}
	h.mu.Lock()
	delete(h.fail, "k1")
	h.mu.Unlock()
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	calls := h.seen()
	if got := strings.Join(calls[len(calls)-2:], ","); got != "k1,k2" {
		t.Fatalf("retry order %s", got)
	}
}

func TestWorkerContainsPanicsAndTimeouts(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("panic"), msg("slow"))
	h := xinbox.HandlerFunc(func(ctx context.Context, _ xinbox.Tx, m xinbox.Message) error {
		if m.ID == "panic" {
			panic("handler bug")
		}
		time.Sleep(80 * time.Millisecond) // ignores ctx on purpose
		return nil
	})
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithHandlerTimeout(20*time.Millisecond))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if r := statusOf(t, s, "panic"); r.Status != xinbox.StatusPending || !strings.Contains(r.LastError, "handler bug") {
		t.Fatalf("panic: %+v", r)
	}
	if r := statusOf(t, s, "slow"); r.Status != xinbox.StatusPending || !strings.Contains(r.LastError, "timed out") {
		t.Fatalf("timeout: %+v", r)
	}
}

func TestWorkerReleasesWhatTheLeaseCannotCover(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("1").WithKey("k"), msg("2").WithKey("k"), msg("3").WithKey("k"), msg("4").WithKey("k"))
	h := xinbox.HandlerFunc(func(context.Context, xinbox.Tx, xinbox.Message) error {
		time.Sleep(30 * time.Millisecond)
		return nil
	})
	var res xinbox.BatchResult
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithHandlerTimeout(50*time.Millisecond),
		xinbox.WithLease(100*time.Millisecond), xinbox.WithHooks(xinbox.Hooks{OnBatch: func(r xinbox.BatchResult) { res = r }}))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if res.Released == 0 || res.Processed+res.Released != 4 {
		t.Fatalf("batch %+v", res)
	}
	for _, r := range s.Records(xinbox.StatusPending) {
		if r.Message.Attempts != 0 {
			t.Fatalf("released message lost an attempt: %+v", r)
		}
	}
}

func TestWorkerRunNotifyAndShutdown(t *testing.T) {
	s := memstore.New()
	done := make(chan string, 1)
	h := xinbox.HandlerFunc(func(_ context.Context, _ xinbox.Tx, m xinbox.Message) error {
		done <- m.ID
		return nil
	})
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet), xinbox.WithPollInterval(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- w.Run(ctx) }()

	q := xinbox.NewEnqueuer(s, nopExecer{}, xinbox.WithNotify(w.Notify), xinbox.WithLogger(quiet))
	time.Sleep(20 * time.Millisecond)
	if err := q.Receive(context.Background(), msg("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-done:
		if id != "x" {
			t.Fatal(id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Notify did not wake the worker")
	}
	if !w.Health().Running {
		t.Fatal("not running")
	}
	cancel()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func TestNewWorkerPanicsOnNil(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	xinbox.NewWorker(nil, xinbox.Discard)
}

func TestExponentialBackoff(t *testing.T) {
	b := xinbox.ExponentialBackoff(time.Second, time.Minute)
	for attempt, want := range map[int]time.Duration{1: time.Second, 3: 4 * time.Second, 100: time.Minute, 1 << 30: time.Minute} {
		if d := b(attempt); d < want/2 || d > want {
			t.Fatalf("attempt %d: %v not in [%v, %v]", attempt, d, want/2, want)
		}
	}
	if d := xinbox.ExponentialBackoff(-1, -1)(5); d != 0 {
		t.Fatal(d)
	}
}

type nopExecer struct{}

func (nopExecer) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }
