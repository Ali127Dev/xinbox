package rabbitmq_test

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
	"github.com/Ali127Dev/xinbox/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

type nopExec struct{}

func (nopExec) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }

// XINBOX_RABBITMQ_URL=amqp://guest:guest@localhost:55672/
func TestIntegration(t *testing.T) {
	url := os.Getenv("XINBOX_RABBITMQ_URL")
	if url == "" {
		t.Skip("XINBOX_RABBITMQ_URL not set")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q := "xinbox-it-" + xinbox.NewID()[24:]
	dlq := q + "-dead"
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(q, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq,
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = ch.QueueDelete(q, false, false, false)
		_, _ = ch.QueueDelete(dlq, false, false, false)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	publish := func(id, typ string) {
		t.Helper()
		// The same properties xoutbox's rabbitmq publisher sets.
		if err := ch.PublishWithContext(ctx, "", q, false, false, amqp.Publishing{
			MessageId: id, Type: typ, Body: []byte("payload-" + id),
			Headers: amqp.Table{xinbox.HeaderID: id, xinbox.HeaderType: typ, xinbox.HeaderKey: "k"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	publish("evt-1", "ok")
	publish("evt-1", "ok")
	publish("evt-2", "flaky")
	publish("evt-3", "poison")
	if err := ch.PublishWithContext(ctx, "", q, false, false, amqp.Publishing{Body: []byte("no id")}); err != nil {
		t.Fatal(err)
	}

	store := memstore.New()
	enq := xinbox.NewEnqueuer(store, nopExec{})
	var (
		flaky atomic.Int32
		mu    sync.Mutex
		seen  = map[string]int{}
	)
	r := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		mu.Lock()
		seen[m.ID]++
		mu.Unlock()
		switch m.Type {
		case "flaky":
			if flaky.Add(1) == 1 {
				return errors.New("temporarily down")
			}
		case "poison":
			return xinbox.Permanent(errors.New("malformed"))
		}
		return enq.Receive(ctx, m)
	})
	c, err := rabbitmq.New(rabbitmq.Config{URL: url, Queue: q, Backoff: xinbox.ConstantBackoff(50 * time.Millisecond)}, r)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	deadline := time.Now().Add(20 * time.Second)
	for {
		dq, err := ch.QueueDeclarePassive(dlq, true, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		mq, err := ch.QueueDeclarePassive(q, true, false, false, false, amqp.Table{
			"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq,
		})
		if err != nil {
			t.Fatal(err)
		}
		if dq.Messages == 2 && mq.Messages == 0 && len(store.Records()) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead=%d ready=%d inbox=%d seen=%v", dq.Messages, mq.Messages, len(store.Records()), seen)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal("second Close:", err)
	}
	if err := <-done; !errors.Is(err, rabbitmq.ErrClosed) {
		t.Fatalf("Run after Close = %v", err)
	}
	recs := store.Records()
	if recs[0].Message.ID != "evt-1" || recs[0].Message.Topic != q || recs[0].Message.Key != "k" ||
		recs[1].Message.ID != "evt-2" || seen["evt-2"] != 2 {
		t.Fatalf("inbox %+v seen %v", recs, seen)
	}
}

func TestRunStopsOnCancel(t *testing.T) {
	url := os.Getenv("XINBOX_RABBITMQ_URL")
	if url == "" {
		t.Skip("XINBOX_RABBITMQ_URL not set")
	}
	c, err := rabbitmq.New(rabbitmq.Config{URL: url, Queue: "missing-" + xinbox.NewID(),
		Backoff: xinbox.ConstantBackoff(20 * time.Millisecond)},
		xinbox.ReceiverFunc(func(context.Context, xinbox.Message) error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.Run(ctx); err != nil { // keeps retrying the missing queue until ctx ends
		t.Fatal(err)
	}
}
