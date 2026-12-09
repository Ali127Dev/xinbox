package redis_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
	xredis "github.com/Ali127Dev/xinbox/redis"
	goredis "github.com/redis/go-redis/v9"
)

type nopExec struct{}

func (nopExec) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }

func TestMessageMapping(t *testing.T) {
	// The fields the xoutbox redis publisher writes.
	m := xredis.Message("orders", goredis.XMessage{ID: "1-0", Values: map[string]any{
		"id": "evt-1", "type": "order.created", "key": "cust-7", "payload": `{"a":1}`, "headers": `{"trace":"abc"}`,
	}})
	if m.ID != "evt-1" || m.Type != "order.created" || m.Key != "cust-7" || string(m.Payload) != `{"a":1}` ||
		m.Headers["trace"] != "abc" || m.Topic != "orders" {
		t.Fatalf("xoutbox entry mapped to %+v", m)
	}
	plain := xredis.Message("events", goredis.XMessage{ID: "5-1", Values: map[string]any{"name": "x"}})
	if plain.ID != "events/5-1" || string(plain.Payload) != `{"name":"x"}` {
		t.Fatalf("plain entry mapped to %+v", plain)
	}
	bad := xredis.Message("s", goredis.XMessage{ID: "1-1", Values: map[string]any{"payload": "p", "headers": "{not json"}})
	if bad.ID != "s/1-1" || string(bad.Payload) != "p" || bad.Headers != nil {
		t.Fatalf("malformed headers mapped to %+v", bad)
	}
}

func TestNewValidates(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic without Group")
		}
	}()
	xredis.New(goredis.NewClient(&goredis.Options{}), xinbox.ReceiverFunc(nil), xredis.Config{Streams: []string{"s"}})
}

// XINBOX_REDIS_ADDR=localhost:56379
func client(t *testing.T) *goredis.Client {
	t.Helper()
	addr := os.Getenv("XINBOX_REDIS_ADDR")
	if addr == "" {
		t.Skip("XINBOX_REDIS_ADDR not set")
	}
	c := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestConsumeIntegration(t *testing.T) {
	rdb := client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream := "xinbox-it-" + xinbox.NewID()
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	add := func(values ...any) {
		t.Helper()
		if err := rdb.XAdd(ctx, &goredis.XAddArgs{Stream: stream, Values: values}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	// Written before the group exists: StartID "0" must still deliver them.
	add("id", "evt-1", "type", "order.created", "key", "k", "payload", "one", "headers", `{"h":"v"}`)
	add("id", "evt-1", "type", "order.created", "key", "k", "payload", "one") // producer retry: duplicate
	add("id", "flaky", "payload", "two")
	add("id", "poison", "payload", "three")

	store := memstore.New()
	enq := xinbox.NewEnqueuer(store, nopExec{})
	var (
		flakyCalls atomic.Int32
		mu         sync.Mutex
		seen       []string
	)
	recv := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		mu.Lock()
		seen = append(seen, m.ID)
		mu.Unlock()
		switch m.ID {
		case "poison":
			return xinbox.Permanent(errors.New("never"))
		case "flaky":
			if flakyCalls.Add(1) == 1 {
				return errors.New("transient")
			}
		}
		return enq.Receive(ctx, m)
	})
	c := xredis.New(rdb, recv, xredis.Config{
		Streams: []string{stream}, Group: "g", Consumer: "c1", CreateGroup: true,
		Block: 100 * time.Millisecond, MinIdle: 300 * time.Millisecond,
	})
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	deadline := time.Now().Add(15 * time.Second)
	for {
		recs := store.Records()
		pending, err := rdb.XPending(ctx, stream, "g").Result()
		if err != nil { // NOGROUP until the consumer created the group
			pending = &goredis.XPending{Count: -1}
		}
		if len(recs) == 2 && pending.Count == 0 && flakyCalls.Load() >= 2 {
			if recs[0].Message.ID != "evt-1" || recs[0].Message.Headers["h"] != "v" || recs[0].Message.Key != "k" {
				t.Fatalf("stored %+v", recs[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: records=%d pending=%d flaky=%d", len(recs), pending.Count, flakyCalls.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if n := count(seen, "poison"); n != 1 {
		t.Fatalf("poison delivered %d times; a permanent error must ack it", n)
	}
}

func count(s []string, v string) int {
	n := 0
	for _, x := range s {
		if x == v {
			n++
		}
	}
	return n
}
