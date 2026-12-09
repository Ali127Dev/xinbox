package kafka_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/kafka"
	"github.com/Ali127Dev/xinbox/memstore"
	"github.com/IBM/sarama"
)

func TestMessage(t *testing.T) {
	km := &sarama.ConsumerMessage{Topic: "orders", Partition: 3, Offset: 42, Key: []byte("cust-1"), Value: []byte("p")}
	m := kafka.Message(km)
	if m.ID != "orders/3/42" || m.Topic != "orders" || m.Key != "cust-1" || string(m.Payload) != "p" || m.Headers != nil {
		t.Fatalf("plain record = %+v", m)
	}
	km.Headers = []*sarama.RecordHeader{
		{Key: []byte(xinbox.HeaderID), Value: []byte("evt-1")},
		{Key: []byte(xinbox.HeaderType), Value: []byte("order.created")},
		{Key: []byte("trace"), Value: []byte("abc")},
	}
	km.Value = nil
	m = kafka.Message(km)
	if m.ID != "evt-1" || m.Type != "order.created" || m.Headers["trace"] != "abc" || m.Payload == nil {
		t.Fatalf("xoutbox record = %+v", m)
	}
}

type session struct {
	ctx    context.Context
	mu     sync.Mutex
	marked []int64
}

func (s *session) Claims() map[string][]int32               { return nil }
func (s *session) MemberID() string                         { return "m" }
func (s *session) GenerationID() int32                      { return 1 }
func (s *session) MarkOffset(string, int32, int64, string)  {}
func (s *session) Commit()                                  {}
func (s *session) ResetOffset(string, int32, int64, string) {}
func (s *session) Context() context.Context                 { return s.ctx }
func (s *session) MarkMessage(m *sarama.ConsumerMessage, _ string) {
	s.mu.Lock()
	s.marked = append(s.marked, m.Offset)
	s.mu.Unlock()
}

type claim struct{ ch chan *sarama.ConsumerMessage }

func (c claim) Topic() string                            { return "t" }
func (c claim) Partition() int32                         { return 0 }
func (c claim) InitialOffset() int64                     { return 0 }
func (c claim) HighWaterMarkOffset() int64               { return 0 }
func (c claim) Messages() <-chan *sarama.ConsumerMessage { return c.ch }

type nopGroup struct{ sarama.ConsumerGroup }

func newClaim(n int) claim {
	ch := make(chan *sarama.ConsumerMessage, n)
	for i := range n {
		ch <- &sarama.ConsumerMessage{Topic: "t", Offset: int64(i), Value: []byte{byte(i)}}
	}
	close(ch)
	return claim{ch}
}

func TestConsumeClaimRetriesInPlaceAndDrops(t *testing.T) {
	var (
		mu    sync.Mutex
		calls = map[int64]int{}
	)
	r := xinbox.ReceiverFunc(func(_ context.Context, m xinbox.Message) error {
		off := int64(m.Payload[0])
		mu.Lock()
		defer mu.Unlock()
		calls[off]++
		switch {
		case off == 1 && calls[off] < 3:
			return errors.New("db down")
		case off == 3:
			return xinbox.Permanent(errors.New("bad"))
		}
		return nil
	})
	c := kafka.New(nopGroup{}, []string{"t"}, r, kafka.Config{Backoff: xinbox.ConstantBackoff(time.Millisecond)})
	sess := &session{ctx: context.Background()}
	if err := c.ConsumeClaim(sess, newClaim(5)); err != nil {
		t.Fatal(err)
	}
	if got := sess.marked; len(got) != 5 || got[0] != 0 || got[4] != 4 {
		t.Fatalf("marked %v, want 0..4 in order", got)
	}
	if calls[1] != 3 || calls[0] != 1 {
		t.Fatalf("calls %v: the failing message must be retried in place, earlier ones not again", calls)
	}
}

func TestConsumeClaimStopsWithSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := xinbox.ReceiverFunc(func(_ context.Context, m xinbox.Message) error {
		if m.Payload[0] == 2 {
			cancel()
			return errors.New("down")
		}
		return nil
	})
	c := kafka.New(nopGroup{}, []string{"t"}, r, kafka.Config{Backoff: xinbox.ConstantBackoff(time.Hour)})
	sess := &session{ctx: ctx}
	if err := c.ConsumeClaim(sess, newClaim(4)); err != nil {
		t.Fatal(err)
	}
	if got := sess.marked; len(got) != 2 {
		t.Fatalf("marked %v; offsets from the failed one on must stay unmarked", got)
	}
}

// XINBOX_KAFKA_BROKERS=localhost:59092
func TestIntegration(t *testing.T) {
	brokers := os.Getenv("XINBOX_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("XINBOX_KAFKA_BROKERS not set")
	}
	addrs := strings.Split(brokers, ",")
	topic := "xinbox-it-" + xinbox.NewID()[24:]

	admin, err := sarama.NewClusterAdmin(addrs, sarama.NewConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
		t.Fatal(err)
	}

	pc := sarama.NewConfig()
	pc.Producer.Return.Successes = true
	prod, err := sarama.NewSyncProducer(addrs, pc)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	send := func(id, typ string) {
		t.Helper()
		_, _, err := prod.SendMessage(&sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder("k"),
			Value: sarama.StringEncoder("payload-" + id), Headers: []sarama.RecordHeader{
				{Key: []byte(xinbox.HeaderID), Value: []byte(id)},
				{Key: []byte(xinbox.HeaderType), Value: []byte(typ)},
			}})
		if err != nil {
			t.Fatal(err)
		}
	}
	send("evt-1", "order.created")
	send("evt-1", "order.created") // producer retry: same event ID
	send("evt-2", "order.paid")

	group, err := sarama.NewConsumerGroup(addrs, "xinbox-it-"+topic, kafka.NewSaramaConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()

	store := memstore.New()
	var received sync.WaitGroup
	received.Add(3)
	r := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		defer received.Done()
		_, err := store.Insert(ctx, nil, m)
		return err
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- kafka.New(group, []string{topic}, r, kafka.Config{}).Run(ctx) }()

	waited := make(chan struct{})
	go func() { received.Wait(); close(waited) }()
	select {
	case <-waited:
	case <-ctx.Done():
		t.Fatal("messages not consumed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recs := store.Records()
	if len(recs) != 2 || recs[0].Message.ID != "evt-1" || recs[0].Message.Type != "order.created" ||
		recs[0].Message.Key != "k" || recs[0].Message.Topic != topic || recs[1].Message.ID != "evt-2" {
		t.Fatalf("inbox %+v", recs)
	}
}
