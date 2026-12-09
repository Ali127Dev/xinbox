package gcppubsub_test

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/gcppubsub"
	"github.com/Ali127Dev/xinbox/memstore"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type nopExec struct{}

func (nopExec) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }

func setup(t *testing.T) *pubsub.Client {
	t.Helper()
	srv := pstest.NewServer()
	t.Cleanup(func() { _ = srv.Close() })
	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := pubsub.NewClient(context.Background(), "proj", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	if _, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: "projects/proj/topics/orders"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: "projects/proj/subscriptions/billing", Topic: "projects/proj/topics/orders", AckDeadlineSeconds: 10,
	}); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestMessageMapping(t *testing.T) {
	m := gcppubsub.Message(&pubsub.Message{ID: "ps-1", Data: []byte("d"), OrderingKey: "ok",
		Attributes: map[string]string{"outbox-id": "evt-1", "outbox-type": "t", "h": "v"}}, "orders")
	if m.ID != "evt-1" || m.Type != "t" || m.Key != "ok" || m.Headers["h"] != "v" || m.Topic != "orders" {
		t.Fatalf("mapped %+v", m)
	}
	m = gcppubsub.Message(&pubsub.Message{ID: "ps-2", Attributes: map[string]string{"outbox-key": "k"}}, "orders")
	if m.ID != "ps-2" || m.Key != "k" || m.Payload == nil {
		t.Fatalf("mapped %+v", m)
	}
}

func TestConsume(t *testing.T) {
	client := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pub := client.Publisher("orders")
	defer pub.Stop()
	publish := func(data string, attrs map[string]string) {
		t.Helper()
		if _, err := pub.Publish(ctx, &pubsub.Message{Data: []byte(data), Attributes: attrs}).Get(ctx); err != nil {
			t.Fatal(err)
		}
	}
	publish("one", map[string]string{"outbox-id": "evt-1", "outbox-type": "order.created", "trace": "abc"})
	publish("one", map[string]string{"outbox-id": "evt-1", "outbox-type": "order.created", "trace": "abc"}) // producer retry
	publish("flaky", map[string]string{"outbox-id": "flaky"})
	publish("poison", map[string]string{"outbox-id": "poison"})
	publish("plain", nil)

	store := memstore.New()
	enq := xinbox.NewEnqueuer(store, nopExec{})
	var flaky, poison atomic.Int32
	recv := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		switch m.ID {
		case "poison":
			poison.Add(1)
			return xinbox.Permanent(errors.New("never"))
		case "flaky":
			if flaky.Add(1) == 1 {
				return errors.New("transient")
			}
		}
		return enq.Receive(ctx, m)
	})
	c := gcppubsub.New(client.Subscriber("billing"), recv, gcppubsub.Config{})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(runCtx) }()

	deadline := time.Now().Add(20 * time.Second)
	for len(store.Records()) < 3 || flaky.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: records=%d flaky=%d", len(store.Records()), flaky.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // a poison redelivery would show up now
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recs := store.Records() // Pub/Sub without ordering keys may deliver in any order
	var evt *memstore.Record
	for i := range recs {
		if recs[i].Message.ID == "evt-1" {
			evt = &recs[i]
		}
	}
	if len(recs) != 3 || evt == nil || evt.Message.Topic != "billing" || evt.Message.Headers["trace"] != "abc" {
		t.Fatalf("records %+v", recs)
	}
	if poison.Load() != 1 {
		t.Fatalf("poison delivered %d times; a permanent error must ack it", poison.Load())
	}
}

func TestRunRestartsAfterReceiveError(t *testing.T) {
	client := setup(t)
	var calls atomic.Int32
	c := gcppubsub.New(client.Subscriber("missing"), xinbox.ReceiverFunc(func(context.Context, xinbox.Message) error { return nil }),
		gcppubsub.Config{Backoff: func(int) time.Duration { calls.Add(1); return 10 * time.Millisecond }})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() < 2 {
		t.Fatalf("Receive restarted %d times", calls.Load())
	}
}
