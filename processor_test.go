package xinbox_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
)

func TestProcessorExactlyOnce(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	h := &recorder{}
	var dups int
	p := xinbox.NewProcessor(s, h, xinbox.WithLogger(quiet), xinbox.WithHooks(xinbox.Hooks{
		OnDuplicate: func(xinbox.Message) { dups++ },
	}))
	for i, want := range []xinbox.Outcome{xinbox.OutcomeProcessed, xinbox.OutcomeDuplicate, xinbox.OutcomeDuplicate} {
		out, err := p.Process(ctx, msg("a"))
		if err != nil || out != want {
			t.Fatalf("delivery %d = %v, %v; want %v", i, out, err, want)
		}
	}
	if len(h.seen()) != 1 || dups != 2 {
		t.Fatalf("handler ran %d times, %d duplicates", len(h.seen()), dups)
	}
	if _, err := p.Process(ctx, xinbox.Message{}); !errors.Is(err, xinbox.ErrInvalidID) || !xinbox.IsPermanent(err) {
		t.Fatalf("empty id = %v", err)
	}
}

func TestProcessorFailuresAndDeadLetter(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	boom := errors.New("boom")
	h := &recorder{fail: map[string]error{"a": boom}}
	p := xinbox.NewProcessor(s, h, xinbox.WithLogger(quiet))
	m := msg("a").WithMaxAttempts(2)
	if out, err := p.Process(ctx, m); !errors.Is(err, boom) || out != xinbox.OutcomeRetry {
		t.Fatalf("first failure = %v, %v (the broker must redeliver)", out, err)
	}
	if out, err := p.Process(ctx, m); err != nil || out != xinbox.OutcomeDead {
		t.Fatalf("exhausted = %v, %v (the broker must ack)", out, err)
	}
	if out, err := p.Process(ctx, m); err != nil || out != xinbox.OutcomeDead || len(h.seen()) != 2 {
		t.Fatalf("redelivery of dead message = %v, %v, calls %d", out, err, len(h.seen()))
	}
	if r := statusOf(t, s, "a"); r.Status != xinbox.StatusDead || r.Message.Attempts != 2 {
		t.Fatalf("record %+v", r)
	}
	if out, err := xinbox.NewProcessor(s, xinbox.HandlerFunc(func(context.Context, xinbox.Tx, xinbox.Message) error {
		return xinbox.Permanent(boom)
	}), xinbox.WithLogger(quiet)).Process(ctx, msg("p")); err != nil || out != xinbox.OutcomeDead {
		t.Fatalf("permanent = %v, %v", out, err)
	}
}

func TestProcessorHandoffToWorker(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	h := &recorder{fail: map[string]error{"a": errors.New("boom")}}
	p := xinbox.NewProcessor(s, h, xinbox.WithLogger(quiet), xinbox.WithHandoff(), xinbox.WithBackoff(xinbox.ConstantBackoff(0)))
	if out, err := p.Process(ctx, msg("a")); err != nil || out != xinbox.OutcomeRetry {
		t.Fatalf("handoff = %v, %v (the broker must ack)", out, err)
	}
	h.mu.Lock()
	h.fail = nil
	h.mu.Unlock()
	w := xinbox.NewWorker(s, h, xinbox.WithLogger(quiet))
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("worker = %d, %v", n, err)
	}
	if r := statusOf(t, s, "a"); r.Status != xinbox.StatusProcessed || r.Message.Attempts != 2 {
		t.Fatalf("record %+v", r)
	}
	if out, _ := p.Process(ctx, msg("a")); out != xinbox.OutcomeDuplicate {
		t.Fatalf("late redelivery = %v", out)
	}
}

func TestProcessorBusyWhileWorkerHoldsLease(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	insert(t, s, msg("a"))
	if _, err := s.Claim(ctx, "w", 1, 1e12); err != nil {
		t.Fatal(err)
	}
	p := xinbox.NewProcessor(s, xinbox.Discard, xinbox.WithLogger(quiet))
	if err := p.Receive(ctx, msg("a")); !errors.Is(err, xinbox.ErrBusy) {
		t.Fatalf("receive = %v, want ErrBusy", err)
	}
}

func TestEnqueuer(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	var (
		woke              int
		stored, duplicate int
	)
	q := xinbox.NewEnqueuer(s, nopExecer{}, xinbox.WithLogger(quiet), xinbox.WithNotify(func() { woke++ }),
		xinbox.WithHooks(xinbox.Hooks{OnReceived: func(s, d int) { stored += s; duplicate += d }}))
	errs := q.ReceiveBatch(ctx, []xinbox.Message{msg("a"), {}, msg("b"), msg("a")})
	if errs[0] != nil || !xinbox.IsPermanent(errs[1]) || errs[2] != nil || errs[3] != nil {
		t.Fatalf("errs %v", errs)
	}
	if err := q.Receive(ctx, msg("b")); err != nil {
		t.Fatal(err)
	}
	if stored != 2 || duplicate != 2 || woke != 1 || len(s.Records()) != 2 {
		t.Fatalf("stored=%d duplicates=%d woke=%d records=%d", stored, duplicate, woke, len(s.Records()))
	}
}

type failingWriter struct{}

func (failingWriter) Insert(context.Context, xinbox.Execer, ...xinbox.Message) (int64, error) {
	return 0, errors.New("db down")
}

func TestEnqueuerStoreFailureIsRetryable(t *testing.T) {
	q := xinbox.NewEnqueuer(failingWriter{}, nopExecer{}, xinbox.WithLogger(quiet))
	err := q.Receive(context.Background(), msg("a"))
	if err == nil || xinbox.IsPermanent(err) {
		t.Fatalf("err = %v, want a retryable error", err)
	}
}
