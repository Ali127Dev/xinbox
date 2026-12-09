package storetest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
)

// RunIdempotency executes the conformance suite for idempotency stores.
// newStore returns a fresh, empty store; register teardown with t.Cleanup.
func RunIdempotency(t *testing.T, newStore func(t *testing.T) idempotency.Store) {
	t.Helper()
	ctx := context.Background()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	key := func() string { return "key-" + xinbox.NewID() }
	acquire := func(t *testing.T, s idempotency.Store, k, fp string, lock, ttl time.Duration) (idempotency.Record, bool) {
		t.Helper()
		rec, ok, err := s.Acquire(ctx, k, fp, lock, ttl)
		must(t, err)
		return rec, ok
	}

	t.Run("acquire complete replay", func(t *testing.T) {
		s := newStore(t)
		k := key()
		rec, ok := acquire(t, s, k, "fp", time.Minute, time.Hour)
		if !ok || rec.Token == "" || rec.Status != idempotency.StatusInProgress {
			t.Fatalf("first acquire = %+v, %v", rec, ok)
		}
		if again, ok := acquire(t, s, k, "fp", time.Minute, time.Hour); ok || again.Status != idempotency.StatusInProgress ||
			again.Fingerprint != "fp" || again.Token != "" {
			t.Fatalf("acquire while in progress = %+v, %v", again, ok)
		}
		must(t, s.Extend(ctx, k, rec.Token, time.Minute))
		must(t, s.Complete(ctx, k, rec.Token, []byte("response"), time.Hour))
		done, ok := acquire(t, s, k, "fp", time.Minute, time.Hour)
		if ok || done.Status != idempotency.StatusCompleted || string(done.Response) != "response" ||
			time.Until(done.ExpiresAt) < 50*time.Minute {
			t.Fatalf("acquire after complete = %+v, %v", done, ok)
		}
		if other, ok := acquire(t, s, k, "other", time.Minute, time.Hour); ok || other.Fingerprint != "fp" {
			t.Fatalf("acquire with another fingerprint = %+v, %v", other, ok)
		}
	})

	t.Run("binary and empty responses", func(t *testing.T) {
		s := newStore(t)
		for _, resp := range [][]byte{{0, 1, 2, 0xff}, {}} {
			k := key()
			rec, _ := acquire(t, s, k, "fp", time.Minute, time.Hour)
			must(t, s.Complete(ctx, k, rec.Token, resp, time.Hour))
			got, _ := acquire(t, s, k, "fp", time.Minute, time.Hour)
			if string(got.Response) != string(resp) {
				t.Fatalf("response %q, want %q", got.Response, resp)
			}
		}
	})

	t.Run("token is required", func(t *testing.T) {
		s := newStore(t)
		k := key()
		rec, _ := acquire(t, s, k, "fp", time.Minute, time.Hour)
		if err := s.Extend(ctx, k, "wrong", time.Minute); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("extend with wrong token = %v", err)
		}
		if err := s.Complete(ctx, k, "wrong", nil, time.Hour); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("complete with wrong token = %v", err)
		}
		must(t, s.Release(ctx, k, "wrong"))
		if _, ok := acquire(t, s, k, "fp", time.Minute, time.Hour); ok {
			t.Fatal("release with a wrong token freed the key")
		}
		must(t, s.Complete(ctx, k, rec.Token, []byte("x"), time.Hour))
		if err := s.Complete(ctx, k, rec.Token, []byte("y"), time.Hour); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("second complete = %v", err)
		}
		if err := s.Extend(ctx, "missing-"+k, rec.Token, time.Minute); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("extend of a missing key = %v", err)
		}
	})

	t.Run("release frees the key", func(t *testing.T) {
		s := newStore(t)
		k := key()
		rec, _ := acquire(t, s, k, "fp", time.Minute, time.Hour)
		must(t, s.Release(ctx, k, rec.Token))
		if _, ok := acquire(t, s, k, "other", time.Minute, time.Hour); !ok {
			t.Fatal("released key not acquirable")
		}
	})

	t.Run("expired lock is taken over by the same request only", func(t *testing.T) {
		s := newStore(t)
		k := key()
		old, _ := acquire(t, s, k, "fp", 50*time.Millisecond, time.Hour)
		time.Sleep(150 * time.Millisecond)
		if rec, ok := acquire(t, s, k, "other", time.Minute, time.Hour); ok || rec.Fingerprint != "fp" {
			t.Fatalf("a different request took over the key: %+v", rec)
		}
		rec, ok := acquire(t, s, k, "fp", time.Minute, time.Hour)
		if !ok || rec.Token == old.Token {
			t.Fatalf("takeover = %+v, %v", rec, ok)
		}
		if err := s.Extend(ctx, k, old.Token, time.Minute); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("former holder extended: %v", err)
		}
		if err := s.Complete(ctx, k, old.Token, nil, time.Hour); !errors.Is(err, idempotency.ErrLockLost) {
			t.Fatalf("former holder completed: %v", err)
		}
		must(t, s.Complete(ctx, k, rec.Token, []byte("new"), time.Hour))
	})

	t.Run("expired record is replaced and cleaned up", func(t *testing.T) {
		s := newStore(t)
		k, gone := key(), key()
		for _, kk := range []string{k, gone} {
			rec, _ := acquire(t, s, kk, "fp", time.Minute, time.Hour)
			must(t, s.Complete(ctx, kk, rec.Token, []byte("old"), 50*time.Millisecond))
		}
		time.Sleep(150 * time.Millisecond)
		if rec, ok := acquire(t, s, k, "other", time.Minute, time.Hour); !ok || rec.Fingerprint != "other" {
			t.Fatalf("expired record not replaced: %+v, %v", rec, ok)
		}
		if c, ok := s.(idempotency.Cleaner); ok {
			n, err := c.Cleanup(ctx)
			must(t, err)
			if n < 1 {
				t.Fatalf("cleanup deleted %d expired records", n)
			}
			if _, ok := acquire(t, s, k, "x", time.Minute, time.Hour); ok {
				t.Fatal("cleanup deleted a live record")
			}
		}
	})

	t.Run("concurrent acquires have one winner", func(t *testing.T) {
		s := newStore(t)
		k := key()
		var (
			wg   sync.WaitGroup
			wins atomic.Int32
		)
		for range 10 {
			wg.Go(func() {
				_, ok, err := s.Acquire(ctx, k, "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
				}
				if ok {
					wins.Add(1)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d concurrent winners", wins.Load())
		}
	})
}
