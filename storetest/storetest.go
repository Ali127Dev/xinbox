// Package storetest is the conformance suite every xinbox store must pass.
// The built-in postgres, mysql, sqlite and memstore stores run it in their own
// tests; run it against your own store the same way:
//
//	func TestConformance(t *testing.T) {
//	    storetest.Run(t, storetest.Harness[*mystore.Store]{
//	        New: func(t *testing.T, cfg storetest.Config) *mystore.Store { ... },
//	        Insert: func(ctx context.Context, s *mystore.Store, msgs ...xinbox.Message) (int64, error) {
//	            return s.Insert(ctx, db, msgs...)
//	        },
//	    })
//	}
//
// RunIdempotency does the same for idempotency.Store implementations.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
)

// Store is what the suite exercises: the worker-facing and inline contracts
// plus the operational methods every built-in store provides.
type Store interface {
	xinbox.Store
	xinbox.DirectStore
	xinbox.Cleaner
	Requeue(ctx context.Context, ids ...string) (int64, error)
	Stats(ctx context.Context) (xinbox.Stats, error)
	Lookup(ctx context.Context, id string) (xinbox.Status, bool, error)
}

// Config describes the store a subtest needs.
type Config struct {
	Ordered bool // strict per-key ordering (WithOrdering)
}

// Harness adapts a store implementation to the suite.
type Harness[S Store] struct {
	// New returns a fresh, empty store configured per cfg. It is called once per
	// subtest; register any teardown with t.Cleanup.
	New func(t *testing.T, cfg Config) S
	// Insert stores messages, committed immediately, returning how many were new.
	Insert func(ctx context.Context, s S, msgs ...xinbox.Message) (int64, error)
	// InsertRolledBack, if set, inserts messages inside a transaction and rolls
	// it back. Stores that join the caller's transaction must provide it.
	InsertRolledBack func(ctx context.Context, s S, msgs ...xinbox.Message) error
	// Effect and Effects, if set, prove that handler writes are transactional:
	// Effect writes one side-effect row for id through tx, Effects counts the
	// committed rows for id. Stores whose Tx is a real transaction must set
	// both; the suite then checks that handler writes commit exactly once and
	// roll back with a failed attempt.
	Effect  func(ctx context.Context, s S, tx xinbox.Tx, id string) error
	Effects func(ctx context.Context, s S, id string) (int, error)
}

// Run executes the conformance suite. It takes a few seconds: lease expiry is
// exercised with real (short) timeouts.
func Run[S Store](t *testing.T, h Harness[S]) {
	t.Helper()
	ctx := context.Background()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	insert := func(t *testing.T, s S, msgs ...xinbox.Message) int64 {
		t.Helper()
		n, err := h.Insert(ctx, s, msgs...)
		must(t, err)
		return n
	}
	claim := func(t *testing.T, s S, owner string, limit int, lease time.Duration) []xinbox.Message {
		t.Helper()
		got, err := s.Claim(ctx, owner, limit, lease)
		must(t, err)
		return got
	}
	status := func(t *testing.T, s S, id string) xinbox.Status {
		t.Helper()
		st, ok, err := s.Lookup(ctx, id)
		must(t, err)
		if !ok {
			return ""
		}
		return st
	}
	transactional := h.Effect != nil && h.Effects != nil
	effect := func(s S) xinbox.TxFunc {
		return func(ctx context.Context, tx xinbox.Tx) error {
			if transactional {
				return h.Effect(ctx, s, tx, "e")
			}
			return nil
		}
	}
	effects := func(t *testing.T, s S, want int) {
		t.Helper()
		if !transactional {
			return
		}
		n, err := h.Effects(ctx, s, "e")
		must(t, err)
		if n != want {
			t.Fatalf("committed side effects = %d, want %d", n, want)
		}
	}
	msg := func(id string) xinbox.Message { return xinbox.NewMessage(id, "orders", "order.created", []byte(id)) }
	n := 0
	uid := func() string { n++; return fmt.Sprintf("msg-%d-%s", n, xinbox.NewID()) }

	t.Run("insert deduplicates and claim round trips", func(t *testing.T) {
		s := h.New(t, Config{})
		a := msg(uid()).WithKey("k").WithHeader("h", "v")
		b := xinbox.Message{ID: uid()}
		if got := insert(t, s, a, b); got != 2 {
			t.Fatalf("inserted %d, want 2", got)
		}
		c := msg(uid())
		if got := insert(t, s, a, c, c); got != 1 {
			t.Fatalf("re-insert inserted %d, want 1 (duplicates must be skipped, also within a batch)", got)
		}
		got := claim(t, s, "w1", 10, time.Minute)
		if len(got) != 3 || got[0].ID != a.ID || got[0].Topic != "orders" || got[0].Type != "order.created" ||
			got[0].Headers["h"] != "v" || got[0].Key != "k" || string(got[0].Payload) != a.ID ||
			got[0].Attempts != 1 || got[0].MaxAttempts != 10 || time.Since(got[0].ReceivedAt) > time.Minute ||
			got[1].ID != b.ID || got[2].ID != c.ID {
			t.Fatalf("unexpected claim %+v", got)
		}
		if got[1].Payload == nil {
			t.Fatal("nil payload must come back as an empty slice")
		}
		if again := claim(t, s, "w2", 10, time.Minute); len(again) != 0 {
			t.Fatal("leased messages claimed twice")
		}
	})

	t.Run("invalid id is rejected", func(t *testing.T) {
		s := h.New(t, Config{})
		for _, id := range []string{"", strings.Repeat("x", xinbox.MaxIDLength+1)} {
			if _, err := h.Insert(ctx, s, xinbox.Message{ID: id}); err == nil {
				t.Fatalf("id of %d bytes accepted", len(id))
			}
		}
		if _, err := h.Insert(ctx, s, xinbox.Message{ID: strings.Repeat("é", xinbox.MaxIDLength/2)}); err != nil {
			t.Fatalf("max-length multibyte id rejected: %v", err)
		}
	})

	t.Run("ids are case sensitive", func(t *testing.T) {
		s := h.New(t, Config{})
		if got := insert(t, s, msg("Order-A"), msg("order-a")); got != 2 {
			t.Fatalf("inserted %d, want 2", got)
		}
	})

	if h.InsertRolledBack != nil {
		t.Run("rolled back insert is invisible", func(t *testing.T) {
			s := h.New(t, Config{})
			must(t, h.InsertRolledBack(ctx, s, msg(uid())))
			if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
				t.Fatalf("rolled back message claimed: %+v", got)
			}
		})
	}

	t.Run("complete processes exactly once", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 1, time.Minute)
		ran := 0
		must(t, s.Complete(ctx, "w", m.ID, func(ctx context.Context, tx xinbox.Tx) error {
			ran++
			return effect(s)(ctx, tx)
		}))
		if ran != 1 || status(t, s, m.ID) != xinbox.StatusProcessed {
			t.Fatalf("ran=%d status=%s", ran, status(t, s, m.ID))
		}
		effects(t, s, 1)
		if err := s.Complete(ctx, "w", m.ID, effect(s)); !errors.Is(err, xinbox.ErrLeaseLost) {
			t.Fatalf("second complete = %v, want ErrLeaseLost", err)
		}
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("processed message claimed again")
		}
		if got := insert(t, s, m); got != 0 {
			t.Fatal("processed message re-inserted: de-duplication record missing")
		}
		effects(t, s, 1)
	})

	t.Run("complete requires the lease", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		ran := false
		fn := func(context.Context, xinbox.Tx) error { ran = true; return nil }
		if err := s.Complete(ctx, "w", m.ID, fn); !errors.Is(err, xinbox.ErrLeaseLost) || ran {
			t.Fatalf("complete of unclaimed message = %v (ran=%v)", err, ran)
		}
		claim(t, s, "w", 1, time.Minute)
		if err := s.Complete(ctx, "intruder", m.ID, fn); !errors.Is(err, xinbox.ErrLeaseLost) || ran {
			t.Fatalf("complete by non-owner = %v (ran=%v)", err, ran)
		}
		if err := s.Complete(ctx, "w", "unknown-"+uid(), fn); !errors.Is(err, xinbox.ErrLeaseLost) || ran {
			t.Fatalf("complete of unknown id = %v (ran=%v)", err, ran)
		}
	})

	t.Run("failed handler rolls back", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 1, time.Minute)
		boom := errors.New("boom")
		err := s.Complete(ctx, "w", m.ID, func(ctx context.Context, tx xinbox.Tx) error {
			if err := effect(s)(ctx, tx); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("complete = %v, want the handler's error", err)
		}
		effects(t, s, 0)
		if st := status(t, s, m.ID); st != xinbox.StatusProcessing {
			t.Fatalf("status after failed handler = %s, want processing (until MarkFailed)", st)
		}
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: m.ID, Attempts: 1, Error: "boom"}))
		got := claim(t, s, "w", 1, time.Minute)
		if len(got) != 1 || got[0].Attempts != 2 {
			t.Fatalf("retry claim %+v", got)
		}
	})

	t.Run("running handler keeps the message locked past its lease", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w1", 1, 50*time.Millisecond)
		stolen := make(chan int, 1)
		must(t, s.Complete(ctx, "w1", m.ID, func(ctx context.Context, tx xinbox.Tx) error {
			time.Sleep(150 * time.Millisecond) // the lease has expired by now
			go func() {
				got, err := s.Claim(ctx, "w2", 10, time.Minute)
				if err != nil {
					t.Error(err)
				}
				stolen <- len(got)
			}()
			time.Sleep(100 * time.Millisecond)
			return effect(s)(ctx, tx)
		}))
		if n := <-stolen; n != 0 {
			t.Fatal("another worker claimed a message whose handler was still running")
		}
		effects(t, s, 1)
	})

	t.Run("expired lease is lost to another worker", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w1", 1, 30*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
		if got := claim(t, s, "w2", 1, time.Minute); len(got) != 1 || got[0].Attempts != 2 {
			t.Fatalf("expired lease not reclaimed: %+v", got)
		}
		if err := s.Complete(ctx, "w1", m.ID, effect(s)); !errors.Is(err, xinbox.ErrLeaseLost) {
			t.Fatalf("complete by former owner = %v, want ErrLeaseLost", err)
		}
		must(t, s.Complete(ctx, "w2", m.ID, effect(s)))
		effects(t, s, 1)
	})

	t.Run("mark failed respects lease owner", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w1", 10, time.Minute)
		must(t, s.MarkFailed(ctx, "intruder", xinbox.Failure{ID: m.ID, Attempts: 1}))
		if got := claim(t, s, "w2", 10, time.Minute); len(got) != 0 {
			t.Fatal("MarkFailed by a non-owner released the lease")
		}
		must(t, s.MarkFailed(ctx, "w1", xinbox.Failure{ID: m.ID, Attempts: 1, Error: "x"}))
		if got := claim(t, s, "w2", 10, time.Minute); len(got) != 1 || got[0].Attempts != 2 {
			t.Fatalf("retry claim %+v", got)
		}
	})

	t.Run("mark failed accepts any error text", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 1, time.Minute)
		nasty := "bad \xff\xfe utf8, nul \x00 byte, " + strings.Repeat("é", 3000)
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: m.ID, Attempts: 1, Error: nasty}))
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 1 {
			t.Fatal("message not retryable after MarkFailed with unusual error text")
		}
	})

	t.Run("released messages keep their attempt budget", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 1, time.Minute)
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: m.ID, Attempts: 0, Error: "released"}))
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 1 || got[0].Attempts != 1 {
			t.Fatalf("released message attempts: %+v", got)
		}
	})

	t.Run("delay and backoff", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, msg(uid()).WithDelay(time.Hour))
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("delayed message claimed early")
		}
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 10, time.Minute)
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: m.ID, Attempts: 1, Delay: time.Hour, Error: "x"}))
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("backing-off message claimed early")
		}
	})

	t.Run("ordering", func(t *testing.T) {
		s := h.New(t, Config{Ordered: true})
		a, b := msg(uid()).WithKey("k"), msg(uid()).WithKey("k")
		insert(t, s, a, b, msg(uid()))
		got := claim(t, s, "w", 10, time.Minute)
		if len(got) != 2 || got[0].ID != a.ID {
			t.Fatalf("ordered claim %+v", got)
		}
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: a.ID, Attempts: 1, Error: "x"}))
		got = claim(t, s, "w", 10, time.Minute)
		if len(got) != 1 || got[0].ID != a.ID {
			t.Fatalf("head must be retried before its successor: %+v", got)
		}
		must(t, s.Complete(ctx, "w", a.ID, func(context.Context, xinbox.Tx) error { return nil }))
		got = claim(t, s, "w", 10, time.Minute)
		if len(got) != 1 || got[0].ID != b.ID {
			t.Fatalf("second ordered claim %+v", got)
		}
	})

	t.Run("dead requeue stats cleanup", func(t *testing.T) {
		s := h.New(t, Config{})
		dead, done := msg(uid()), msg(uid())
		insert(t, s, dead, done, msg(uid()).WithDelay(time.Hour))
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 2 {
			t.Fatalf("claim %+v", got)
		}
		must(t, s.MarkFailed(ctx, "w", xinbox.Failure{ID: dead.ID, Attempts: 1, Dead: true, Error: "bad"}))
		must(t, s.Complete(ctx, "w", done.ID, func(context.Context, xinbox.Tx) error { return nil }))
		st, err := s.Stats(ctx)
		must(t, err)
		if st.Dead != 1 || st.Pending != 1 || st.Processing != 0 || st.OldestPending != 0 {
			t.Fatalf("stats %+v (a future-scheduled message must not count as lag)", st)
		}
		if n, err := s.Requeue(ctx, "unknown-id"); err != nil || n != 0 {
			t.Fatalf("requeue of unknown id = %d, %v", n, err)
		}
		if n, err := s.Requeue(ctx, dead.ID); err != nil || n != 1 {
			t.Fatalf("requeue by id = %d, %v", n, err)
		}
		time.Sleep(20 * time.Millisecond)
		deleted, err := s.Cleanup(ctx, time.Millisecond)
		must(t, err)
		st, err = s.Stats(ctx)
		must(t, err)
		if deleted != 1 || st.Pending != 2 || st.OldestPending <= 0 {
			t.Fatalf("deleted=%d stats=%+v", deleted, st)
		}
		if got := insert(t, s, done); got != 1 {
			t.Fatal("a message whose de-duplication record expired must be accepted again")
		}
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 2 || got[0].ID != dead.ID || got[0].Attempts != 1 {
			t.Fatalf("requeued message must restart its attempt budget: %+v", got)
		}
	})

	t.Run("reaper", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, msg(uid()).WithMaxAttempts(1))
		claim(t, s, "w", 1, 20*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 0 {
			t.Fatal("exhausted message re-claimed after lease expiry")
		}
		_, err := s.Cleanup(ctx, 0)
		must(t, err)
		if st, _ := s.Stats(ctx); st.Dead != 1 {
			t.Fatalf("poison message not reaped: %+v", st)
		}
	})

	t.Run("large batches", func(t *testing.T) {
		s := h.New(t, Config{})
		msgs := make([]xinbox.Message, 2500)
		for i := range msgs {
			msgs[i] = msg(uid())
		}
		if got := insert(t, s, msgs...); got != int64(len(msgs)) {
			t.Fatalf("inserted %d/%d", got, len(msgs))
		}
		if got := insert(t, s, msgs...); got != 0 {
			t.Fatalf("re-inserted %d duplicates", got)
		}
		if got := claim(t, s, "w", 3000, time.Minute); len(got) != len(msgs) {
			t.Fatalf("claimed %d/%d", len(got), len(msgs))
		}
	})

	t.Run("inline process is exactly once", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		out, attempt, maxAttempts, err := s.Process(ctx, m, effect(s))
		must(t, err)
		if out != xinbox.OutcomeProcessed || attempt != 1 || maxAttempts != 10 {
			t.Fatalf("first process = %v attempt %d/%d", out, attempt, maxAttempts)
		}
		ran := false
		out, _, _, err = s.Process(ctx, m, func(context.Context, xinbox.Tx) error { ran = true; return nil })
		must(t, err)
		if out != xinbox.OutcomeDuplicate || ran {
			t.Fatalf("redelivery = %v (ran=%v), want duplicate", out, ran)
		}
		effects(t, s, 1)
		if got := insert(t, s, m); got != 0 {
			t.Fatal("inline-processed message accepted again by Insert")
		}
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("inline-processed message claimable by a worker")
		}
	})

	t.Run("inline failures are counted and dead-lettered", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid()).WithMaxAttempts(2)
		boom := errors.New("boom")
		fail := func(ctx context.Context, tx xinbox.Tx) error {
			if err := effect(s)(ctx, tx); err != nil {
				return err
			}
			return boom
		}
		out, attempt, _, err := s.Process(ctx, m, fail)
		if !errors.Is(err, boom) || out != xinbox.OutcomeRetry || attempt != 1 {
			t.Fatalf("failing process = %v attempt %d, %v", out, attempt, err)
		}
		effects(t, s, 0)
		if st := status(t, s, m.ID); st != "" {
			t.Fatalf("failed attempt left status %q before RecordFailure (the insert must roll back)", st)
		}
		must(t, s.RecordFailure(ctx, m, xinbox.Failure{ID: m.ID, Attempts: 1, Error: "boom"}))
		if st := status(t, s, m.ID); st != xinbox.StatusPending {
			t.Fatalf("status after RecordFailure = %q", st)
		}
		if _, attempt, _, err = s.Process(ctx, m, fail); attempt != 2 || !errors.Is(err, boom) {
			t.Fatalf("second attempt = %d, %v", attempt, err)
		}
		must(t, s.RecordFailure(ctx, m, xinbox.Failure{ID: m.ID, Attempts: 2, Dead: true, Error: "boom"}))
		ran := false
		out, _, _, err = s.Process(ctx, m, func(context.Context, xinbox.Tx) error { ran = true; return nil })
		must(t, err)
		if out != xinbox.OutcomeDead || ran {
			t.Fatalf("process of dead message = %v (ran=%v)", out, ran)
		}
		if n, err := s.Requeue(ctx, m.ID); err != nil || n != 1 {
			t.Fatalf("requeue = %d, %v", n, err)
		}
		if out, attempt, _, err = s.Process(ctx, m, effect(s)); err != nil || out != xinbox.OutcomeProcessed || attempt != 1 {
			t.Fatalf("process after requeue = %v attempt %d, %v", out, attempt, err)
		}
		effects(t, s, 1)
	})

	t.Run("inline process respects a worker's lease", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		claim(t, s, "w", 1, time.Minute)
		if _, _, _, err := s.Process(ctx, m, effect(s)); !errors.Is(err, xinbox.ErrBusy) {
			t.Fatalf("process of leased message = %v, want ErrBusy", err)
		}
		must(t, s.Complete(ctx, "w", m.ID, effect(s)))
		if out, _, _, err := s.Process(ctx, m, effect(s)); err != nil || out != xinbox.OutcomeDuplicate {
			t.Fatalf("process after worker finished = %v, %v", out, err)
		}
		effects(t, s, 1)
	})

	t.Run("inline process picks up a stored message", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		insert(t, s, m)
		if out, _, _, err := s.Process(ctx, m, effect(s)); err != nil || out != xinbox.OutcomeProcessed {
			t.Fatalf("process of stored message = %v, %v", out, err)
		}
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("message processed inline was claimed by a worker")
		}
	})

	t.Run("concurrent inline deliveries run once", func(t *testing.T) {
		s := h.New(t, Config{})
		m := msg(uid())
		var (
			wg        sync.WaitGroup
			processed atomic.Int32
		)
		for range 8 {
			wg.Go(func() {
				// Busy is retryable: a redelivery comes back later.
				for range 50 {
					out, _, _, err := s.Process(ctx, m, func(ctx context.Context, tx xinbox.Tx) error {
						time.Sleep(10 * time.Millisecond)
						return effect(s)(ctx, tx)
					})
					if errors.Is(err, xinbox.ErrBusy) {
						time.Sleep(5 * time.Millisecond)
						continue
					}
					if err != nil {
						t.Error(err)
					}
					if out == xinbox.OutcomeProcessed {
						processed.Add(1)
					}
					return
				}
				t.Error("message stayed busy")
			})
		}
		wg.Wait()
		if processed.Load() != 1 {
			t.Fatalf("processed %d times", processed.Load())
		}
		effects(t, s, 1)
	})

	t.Run("concurrent workers process each message once", func(t *testing.T) {
		s := h.New(t, Config{})
		const total = 200
		msgs := make([]xinbox.Message, total)
		for i := range msgs {
			msgs[i] = msg(uid())
		}
		insert(t, s, msgs...)
		var (
			mu   sync.Mutex
			seen = map[string]int{}
		)
		handler := xinbox.HandlerFunc(func(_ context.Context, _ xinbox.Tx, m xinbox.Message) error {
			mu.Lock()
			seen[m.ID]++
			mu.Unlock()
			return nil
		})
		var (
			wg     sync.WaitGroup
			failed atomic.Bool
		)
		for i := range 4 {
			w := xinbox.NewWorker(s, handler, xinbox.WithBatchSize(25), xinbox.WithConcurrency(2),
				xinbox.WithWorkerID(fmt.Sprint("w", i)))
			wg.Go(func() {
				for {
					n, err := w.RunOnce(ctx)
					if err != nil {
						failed.Store(true)
						t.Error(err)
						return
					}
					if n == 0 {
						return
					}
				}
			})
		}
		wg.Wait()
		if failed.Load() {
			return
		}
		if len(seen) != total {
			t.Fatalf("processed %d/%d", len(seen), total)
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("%s processed %d times", id, n)
			}
		}
	})
}
