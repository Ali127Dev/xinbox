package nats_test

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
	xnats "github.com/Ali127Dev/xinbox/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// fakeMsg implements the parts of jetstream.Msg the consumer uses.
type fakeMsg struct {
	jetstream.Msg
	subject string
	data    []byte
	hdr     natsgo.Header
	seq     uint64
}

func (m *fakeMsg) Subject() string        { return m.subject }
func (m *fakeMsg) Data() []byte           { return m.data }
func (m *fakeMsg) Headers() natsgo.Header { return m.hdr }
func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Stream: "ORDERS", Sequence: jetstream.SequencePair{Stream: m.seq}, NumDelivered: 1}, nil
}

func TestMessage(t *testing.T) {
	m := xnats.Message(&fakeMsg{subject: "orders.created", data: []byte("p"), seq: 7})
	if m.ID != "ORDERS/7" || m.Topic != "orders.created" || string(m.Payload) != "p" {
		t.Fatalf("plain message = %+v", m)
	}
	hdr := natsgo.Header{}
	hdr.Set(xinbox.HeaderID, "evt-1")
	hdr.Set(xinbox.HeaderType, "order.created")
	hdr.Set(xinbox.HeaderKey, "cust-1")
	m = xnats.Message(&fakeMsg{subject: "s", hdr: hdr, seq: 1})
	if m.ID != "evt-1" || m.Type != "order.created" || m.Key != "cust-1" || m.Payload == nil {
		t.Fatalf("xoutbox message = %+v", m)
	}
	hdr.Set(natsgo.MsgIdHdr, "msg-id")
	if m = xnats.Message(&fakeMsg{subject: "s", hdr: hdr}); m.ID != "msg-id" {
		t.Fatalf("Nats-Msg-Id must win: %+v", m)
	}
}

type nopExec struct{}

func (nopExec) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }

// XINBOX_NATS_URL=nats://localhost:54222
func TestIntegration(t *testing.T) {
	url := os.Getenv("XINBOX_NATS_URL")
	if url == "" {
		t.Skip("XINBOX_NATS_URL not set")
	}
	nc, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := "XINBOX_IT_" + xinbox.NewID()[24:]
	subject := "xinbox.it." + name
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = js.DeleteStream(context.Background(), name) }()
	cons, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "inbox", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}

	publish := func(id, typ string) {
		t.Helper()
		m := natsgo.NewMsg(subject)
		m.Data = []byte("payload-" + id)
		m.Header.Set(xinbox.HeaderID, id)
		m.Header.Set(xinbox.HeaderType, typ)
		// No WithMsgID: the stream must not de-duplicate, so the inbox has to.
		if _, err := js.PublishMsg(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	publish("evt-1", "ok")
	publish("evt-1", "ok")    // duplicate
	publish("evt-2", "flaky") // refused once, then accepted
	publish("evt-3", "poison")

	store := memstore.New()
	enq := xinbox.NewEnqueuer(store, nopExec{})
	var (
		flaky   atomic.Int32
		mu      sync.Mutex
		seen    = map[string]int{}
		settled = make(chan struct{})
		once    sync.Once
	)
	r := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		mu.Lock()
		seen[m.ID]++
		if seen["evt-1"] == 2 && seen["evt-3"] == 1 && flaky.Load() >= 1 && seen["evt-2"] >= 2 {
			once.Do(func() { close(settled) })
		}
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
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- xnats.New(cons, r, xnats.Config{MaxWait: 500 * time.Millisecond,
			Backoff: xinbox.ConstantBackoff(100 * time.Millisecond)}).Run(runCtx)
	}()
	select {
	case <-settled:
	case <-ctx.Done():
		t.Fatalf("not settled: %v", seen)
	}
	time.Sleep(300 * time.Millisecond) // let the last acks go out
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recs := store.Records()
	if len(recs) != 2 || recs[0].Message.ID != "evt-1" || recs[1].Message.ID != "evt-2" || recs[0].Message.Topic != subject {
		t.Fatalf("inbox %+v", recs)
	}
	info, err := cons.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.NumPending != 0 || info.NumAckPending != 0 {
		t.Fatalf("consumer still has pending=%d ack_pending=%d (poison must be terminated, rest acked)",
			info.NumPending, info.NumAckPending)
	}
}
