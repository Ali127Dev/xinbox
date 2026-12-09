package idempotency_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/memstore"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestDoRunsOnceAndReplays(t *testing.T) {
	ctx := context.Background()
	var replays int
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet),
		idempotency.WithHooks(idempotency.Hooks{OnReplayed: func(string) { replays++ }}))
	runs := 0
	op := func(context.Context) ([]byte, error) { runs++; return []byte("receipt-1"), nil }
	for i := range 3 {
		res, err := k.Do(ctx, "pay-1", "fp", op)
		if err != nil || string(res.Response) != "receipt-1" || res.Replayed != (i > 0) {
			t.Fatalf("call %d = %+v, %v", i, res, err)
		}
	}
	if runs != 1 || replays != 2 {
		t.Fatalf("runs=%d replays=%d", runs, replays)
	}
	if _, err := k.Do(ctx, "pay-1", "other", op); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("mismatch = %v", err)
	}
	for _, bad := range []string{"", "bad\nkey", string(make([]byte, 256))} {
		if _, err := k.Do(ctx, bad, "fp", op); !errors.Is(err, idempotency.ErrInvalidKey) {
			t.Fatalf("key %q = %v", bad, err)
		}
	}
}

func TestDoRefusesConcurrentDuplicates(t *testing.T) {
	ctx := context.Background()
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	started, release := make(chan struct{}), make(chan struct{})
	go func() {
		_, _ = k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) {
			close(started)
			<-release
			return []byte("ok"), nil
		})
	}()
	<-started
	if _, err := k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { return nil, nil }); !errors.Is(err, idempotency.ErrInProgress) {
		t.Fatalf("concurrent duplicate = %v", err)
	}
	close(release)
}

func TestDoReleasesOnErrorAndPanic(t *testing.T) {
	ctx := context.Background()
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	boom := errors.New("boom")
	if _, err := k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic swallowed")
			}
		}()
		_, _ = k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { panic("bug") })
	}()
	res, err := k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { return []byte("ok"), nil })
	if err != nil || res.Replayed || string(res.Response) != "ok" {
		t.Fatalf("retry after failures = %+v, %v", res, err)
	}
}

func TestHeartbeatKeepsLongOperationsLocked(t *testing.T) {
	ctx := context.Background()
	s := memstore.NewIdempotencyStore()
	k := idempotency.New(s, idempotency.WithLogger(quiet), idempotency.WithLockTimeout(300*time.Millisecond))
	var dup atomic.Value
	_, err := k.Do(ctx, "k", "fp", func(ctx context.Context) ([]byte, error) {
		time.Sleep(700 * time.Millisecond) // > 2 lock timeouts
		_, err := k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { return nil, nil })
		dup.Store(err)
		return []byte("ok"), ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	if err, _ := dup.Load().(error); !errors.Is(err, idempotency.ErrInProgress) {
		t.Fatalf("duplicate during a long operation = %v (lock not extended)", err)
	}
}

type brokenStore struct{ idempotency.Store }

func (brokenStore) Acquire(context.Context, string, string, time.Duration, time.Duration) (idempotency.Record, bool, error) {
	return idempotency.Record{}, false, errors.New("db down")
}

func TestDoStoreUnavailable(t *testing.T) {
	var ops []string
	var mu sync.Mutex
	k := idempotency.New(brokenStore{}, idempotency.WithLogger(quiet), idempotency.WithHooks(idempotency.Hooks{
		OnStoreError: func(op string, _ error) { mu.Lock(); ops = append(ops, op); mu.Unlock() },
	}))
	ran := false
	_, err := k.Do(context.Background(), "k", "fp", func(context.Context) ([]byte, error) { ran = true; return nil, nil })
	if !errors.Is(err, idempotency.ErrUnavailable) || ran || len(ops) != 1 || ops[0] != "acquire" {
		t.Fatalf("err=%v ran=%v ops=%v", err, ran, ops)
	}
}

func TestDoJSON(t *testing.T) {
	ctx := context.Background()
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	type receipt struct{ ID int }
	for i := range 2 {
		v, replayed, err := idempotency.DoJSON(ctx, k, "k", "fp", func(context.Context) (receipt, error) {
			return receipt{ID: 7}, nil
		})
		if err != nil || v.ID != 7 || replayed != (i == 1) {
			t.Fatalf("call %d = %+v %v %v", i, v, replayed, err)
		}
	}
}

func TestFingerprint(t *testing.T) {
	if idempotency.Fingerprint([]byte("ab"), []byte("c")) == idempotency.Fingerprint([]byte("a"), []byte("bc")) {
		t.Fatal("parts must be length-prefixed")
	}
}
