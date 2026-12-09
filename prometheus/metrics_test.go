package prometheus_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/memstore"
	xprom "github.com/Ali127Dev/xinbox/prometheus"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type nopExecer struct{ xinbox.Execer }

func TestMetricsFromWorkerProcessorEnqueuerAndKeeper(t *testing.T) {
	ctx := context.Background()
	reg := prom.NewPedanticRegistry()
	m, err := xprom.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	store := memstore.New()
	q := xinbox.NewEnqueuer(store, nopExecer{}, xinbox.WithHooks(m.Hooks()))
	_ = q.ReceiveBatch(ctx, []xinbox.Message{
		xinbox.NewMessage("a", "orders", "x", nil), xinbox.NewMessage("a", "orders", "x", nil),
		xinbox.NewMessage("b", "orders", "x", nil),
	})
	h := xinbox.HandlerFunc(func(_ context.Context, _ xinbox.Tx, msg xinbox.Message) error {
		if msg.ID == "b" {
			return xinbox.Permanent(errors.New("bad"))
		}
		return nil
	})
	if _, err := xinbox.NewWorker(store, h, xinbox.WithHooks(m.Hooks())).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	p := xinbox.NewProcessor(store, h, xinbox.WithHooks(m.Hooks()))
	_, _ = p.Process(ctx, xinbox.NewMessage("a", "orders", "x", nil))

	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithHooks(m.IdempotencyHooks()))
	for range 2 {
		_, _ = k.Do(ctx, "k", "fp", func(context.Context) ([]byte, error) { return nil, nil })
	}
	_, _ = k.Do(ctx, "k", "other", func(context.Context) ([]byte, error) { return nil, nil })

	if err := reg.Register(xprom.NewStatsCollector(store)); err != nil {
		t.Fatal(err)
	}
	want := `
# HELP xinbox_backlog_messages Messages in the inbox by status (processed messages are not counted).
# TYPE xinbox_backlog_messages gauge
xinbox_backlog_messages{status="dead"} 1
xinbox_backlog_messages{status="pending"} 0
xinbox_backlog_messages{status="processing"} 0
# HELP xinbox_idempotency_requests_total Idempotency-key requests by result.
# TYPE xinbox_idempotency_requests_total counter
xinbox_idempotency_requests_total{result="executed"} 1
xinbox_idempotency_requests_total{result="mismatch"} 1
xinbox_idempotency_requests_total{result="replayed"} 1
# HELP xinbox_messages_duplicate_total Redelivered messages skipped because they were already processed.
# TYPE xinbox_messages_duplicate_total counter
xinbox_messages_duplicate_total{topic="orders"} 1
# HELP xinbox_messages_failed_total Failed processing attempts; dead=true when the message was dead-lettered.
# TYPE xinbox_messages_failed_total counter
xinbox_messages_failed_total{dead="true",topic="orders"} 1
# HELP xinbox_messages_processed_total Messages whose handler succeeded and whose transaction committed.
# TYPE xinbox_messages_processed_total counter
xinbox_messages_processed_total{topic="orders"} 1
# HELP xinbox_messages_received_total Messages stored by an Enqueuer, by result (stored or duplicate).
# TYPE xinbox_messages_received_total counter
xinbox_messages_received_total{result="duplicate"} 1
xinbox_messages_received_total{result="stored"} 2
`
	names := []string{"xinbox_backlog_messages", "xinbox_idempotency_requests_total", "xinbox_messages_duplicate_total",
		"xinbox_messages_failed_total", "xinbox_messages_processed_total", "xinbox_messages_received_total"}
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), names...); err != nil {
		t.Fatal(err)
	}
	if n := testutil.CollectAndCount(reg, "xinbox_processing_lag_seconds"); n != 1 {
		t.Fatalf("lag series %d", n)
	}
}

func TestWithoutTopicLabel(t *testing.T) {
	reg := prom.NewPedanticRegistry()
	m, err := xprom.NewMetrics(reg, xprom.WithoutTopicLabel(), xprom.WithNamespace("app"))
	if err != nil {
		t.Fatal(err)
	}
	m.Hooks().OnProcessed(xinbox.NewMessage("a", "orders", "x", nil), 0)
	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP app_messages_processed_total Messages whose handler succeeded and whose transaction committed.
# TYPE app_messages_processed_total counter
app_messages_processed_total 1
`), "app_messages_processed_total"); err != nil {
		t.Fatal(err)
	}
}
