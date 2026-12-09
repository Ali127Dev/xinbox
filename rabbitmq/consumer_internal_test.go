package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	amqp "github.com/rabbitmq/amqp091-go"
)

type ack struct{ acks, nacks, rejects, requeues int }

func (a *ack) Ack(uint64, bool) error { a.acks++; return nil }
func (a *ack) Nack(_ uint64, _ bool, requeue bool) error {
	a.nacks++
	if requeue {
		a.requeues++
	}
	return nil
}
func (a *ack) Reject(_ uint64, requeue bool) error {
	a.rejects++
	if requeue {
		a.requeues++
	}
	return nil
}

func TestHandle(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want ack
	}{
		{"accepted", nil, ack{acks: 1}},
		{"retryable", errors.New("down"), ack{nacks: 1, requeues: 1}},
		{"permanent", xinbox.Permanent(errors.New("bad")), ack{rejects: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(Config{URL: "amqp://x", Queue: "q", Backoff: xinbox.ConstantBackoff(time.Millisecond)},
				xinbox.ReceiverFunc(func(context.Context, xinbox.Message) error { return tc.err }))
			if err != nil {
				t.Fatal(err)
			}
			a := &ack{}
			c.handle(context.Background(), amqp.Delivery{Acknowledger: a, MessageId: "1"})
			if *a != tc.want {
				t.Fatalf("got %+v, want %+v", *a, tc.want)
			}
		})
	}
}

func TestMessage(t *testing.T) {
	d := amqp.Delivery{RoutingKey: "orders", Type: "order.created", Body: []byte("p"),
		Headers: amqp.Table{xinbox.HeaderID: "evt-1", xinbox.HeaderKey: "cust-1", "n": int64(5), "b": []byte("x")}}
	m := Message(d)
	if m.ID != "evt-1" || m.Topic != "orders" || m.Type != "order.created" || m.Key != "cust-1" ||
		m.Headers["n"] != "5" || m.Headers["b"] != "x" {
		t.Fatalf("message = %+v", m)
	}
	d.MessageId = "mid"
	if Message(d).ID != "mid" {
		t.Fatal("message-id must win")
	}
	c, _ := New(Config{URL: "amqp://x", Queue: "q"}, xinbox.ReceiverFunc(func(context.Context, xinbox.Message) error { return nil }))
	if got := c.message(amqp.Delivery{}); got.Topic != "q" || got.ID != "" {
		t.Fatalf("empty delivery = %+v", got)
	}
	if deliveryCount(amqp.Delivery{Headers: amqp.Table{"x-delivery-count": int64(2)}}) != 3 ||
		deliveryCount(amqp.Delivery{Redelivered: true}) != 2 || deliveryCount(amqp.Delivery{}) != 1 {
		t.Fatal("delivery count")
	}
}

func TestNewValidates(t *testing.T) {
	r := xinbox.ReceiverFunc(func(context.Context, xinbox.Message) error { return nil })
	if _, err := New(Config{Queue: "q"}, r); err == nil {
		t.Fatal("missing URL accepted")
	}
	if _, err := New(Config{URL: "amqp://x", Queue: "q"}, nil); err == nil {
		t.Fatal("nil receiver accepted")
	}
}
