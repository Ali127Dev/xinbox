package otel_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Ali127Dev/xinbox"
	xotel "github.com/Ali127Dev/xinbox/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func setup() (*tracetest.SpanRecorder, *sdktrace.TracerProvider, propagation.TraceContext) {
	rec := tracetest.NewSpanRecorder()
	return rec, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)), propagation.TraceContext{}
}

// producerMessage returns a message carrying the context of a producer span.
func producerMessage(tp trace.TracerProvider, prop propagation.TraceContext) (xinbox.Message, trace.SpanContext) {
	ctx, span := tp.Tracer("producer").Start(context.Background(), "send orders")
	span.End()
	h := map[string]string{}
	prop.Inject(ctx, propagation.MapCarrier(h))
	m := xinbox.NewMessage("1", "orders", "order.created", nil)
	m.Headers, m.Attempts = h, 2
	return m, span.SpanContext()
}

func TestMiddlewareContinuesProducerTrace(t *testing.T) {
	rec, tp, prop := setup()
	m, producer := producerMessage(tp, prop)
	var inner trace.SpanContext
	h := xinbox.Chain(xinbox.HandlerFunc(func(ctx context.Context, _ xinbox.Tx, _ xinbox.Message) error {
		inner = trace.SpanContextFromContext(ctx)
		return xinbox.Permanent(errors.New("bad"))
	}), xotel.Middleware(xotel.WithTracerProvider(tp), xotel.WithPropagator(prop), xotel.WithMessagingSystem("kafka")))
	if err := h.Handle(context.Background(), nil, m); err == nil {
		t.Fatal("error swallowed")
	}
	spans := rec.Ended()
	s := spans[len(spans)-1]
	if s.Name() != "process orders" || s.SpanKind() != trace.SpanKindConsumer || s.Parent().SpanID() != producer.SpanID() ||
		s.SpanContext().TraceID() != producer.TraceID() || inner.SpanID() != s.SpanContext().SpanID() ||
		s.Status().Code != codes.Error {
		t.Fatalf("span %s kind %v parent %v status %v", s.Name(), s.SpanKind(), s.Parent(), s.Status())
	}
	attrs := map[string]any{}
	for _, a := range s.Attributes() {
		attrs[string(a.Key)] = a.Value.AsInterface()
	}
	if attrs["messaging.system"] != "kafka" || attrs["messaging.message.id"] != "1" || attrs["xinbox.attempt"] != int64(2) ||
		attrs["xinbox.permanent"] != true {
		t.Fatalf("attributes %v", attrs)
	}
}

func TestMiddlewareWithLinks(t *testing.T) {
	rec, tp, prop := setup()
	m, producer := producerMessage(tp, prop)
	h := xotel.Middleware(xotel.WithTracerProvider(tp), xotel.WithPropagator(prop), xotel.WithLinks())(xinbox.Discard)
	if err := h.Handle(context.Background(), nil, m); err != nil {
		t.Fatal(err)
	}
	s := rec.Ended()[len(rec.Ended())-1]
	if s.SpanContext().TraceID() == producer.TraceID() || len(s.Links()) != 1 || s.Links()[0].SpanContext.SpanID() != producer.SpanID() {
		t.Fatalf("links %v", s.Links())
	}
	if got := trace.SpanContextFromContext(xotel.Extract(context.Background(), m, xotel.WithPropagator(prop))); got.SpanID() != producer.SpanID() {
		t.Fatal("Extract")
	}
}
