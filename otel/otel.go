// Package otel traces message processing with OpenTelemetry, continuing the
// trace of the request that produced the message — even though the message
// crossed a broker and sat in the inbox table in between.
//
//	handler = xinbox.Chain(handler, xotel.Middleware(xotel.WithMessagingSystem("kafka")))
//
// Each handler call runs in a CONSUMER span named "process <topic>". Its parent
// is the trace context found in the message headers (W3C traceparent /
// tracestate, as written by xoutbox's otel package or any instrumented
// producer); with WithLinks the span starts a new trace and links to the
// producer instead, which keeps very long-lived traces from growing unbounded.
// Database calls the handler makes with the span's context become its children.
package otel

import (
	"context"

	"github.com/Ali127Dev/xinbox"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "github.com/Ali127Dev/xinbox/otel"

// Option configures Middleware and Extract.
type Option func(*config)

type config struct {
	tp     trace.TracerProvider
	prop   propagation.TextMapPropagator
	system string
	links  bool
}

func newConfig(opts []Option) config {
	c := config{}
	for _, o := range opts {
		o(&c)
	}
	if c.tp == nil {
		c.tp = otel.GetTracerProvider()
	}
	if c.prop == nil {
		c.prop = otel.GetTextMapPropagator()
	}
	return c
}

// WithTracerProvider sets the tracer provider (default: the global one).
func WithTracerProvider(tp trace.TracerProvider) Option { return func(c *config) { c.tp = tp } }

// WithPropagator sets the propagator (default: the global one). Configure the
// global one with otel.SetTextMapPropagator(propagation.TraceContext{}) or a
// composite including it — the default global propagator propagates nothing.
func WithPropagator(p propagation.TextMapPropagator) Option { return func(c *config) { c.prop = p } }

// WithMessagingSystem sets the messaging.system span attribute
// ("kafka", "rabbitmq", "nats", "aws_sqs", "gcp_pubsub", "redis", ...).
func WithMessagingSystem(system string) Option { return func(c *config) { c.system = system } }

// WithLinks starts each processing span as a new trace linked to the
// producer's span, instead of as its child.
func WithLinks() Option { return func(c *config) { c.links = true } }

// Extract returns ctx extended with the trace context stored in m's headers.
func Extract(ctx context.Context, m xinbox.Message, opts ...Option) context.Context {
	return newConfig(opts).prop.Extract(ctx, propagation.MapCarrier(m.Headers))
}

// Middleware returns an xinbox middleware that runs each handler call in a
// CONSUMER span.
func Middleware(opts ...Option) xinbox.Middleware {
	c := newConfig(opts)
	tracer := c.tp.Tracer(instrumentation)
	return func(next xinbox.Handler) xinbox.Handler {
		return xinbox.HandlerFunc(func(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error {
			attrs := []attribute.KeyValue{
				attribute.String("messaging.operation.type", "process"),
				attribute.String("messaging.operation.name", "process"),
				attribute.String("messaging.destination.name", m.Topic),
				attribute.String("messaging.message.id", m.ID),
				attribute.Int("xinbox.attempt", m.Attempts),
			}
			if c.system != "" {
				attrs = append(attrs, attribute.String("messaging.system", c.system))
			}
			if m.Key != "" {
				attrs = append(attrs, attribute.String("xinbox.key", m.Key))
			}
			if m.Type != "" {
				attrs = append(attrs, attribute.String("xinbox.type", m.Type))
			}
			name := "process"
			if m.Topic != "" {
				name = "process " + m.Topic
			}
			producer := c.prop.Extract(ctx, propagation.MapCarrier(m.Headers))
			spanOpts := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...)}
			parent := producer
			if c.links {
				parent = ctx
				if sc := trace.SpanContextFromContext(producer); sc.IsValid() {
					spanOpts = append(spanOpts, trace.WithLinks(trace.Link{SpanContext: sc}), trace.WithNewRoot())
				}
			}
			// Keep ctx's deadline and values; only the span comes from parent.
			spanCtx, span := tracer.Start(trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(parent)), name, spanOpts...)
			defer span.End()
			err := next.Handle(spanCtx, tx, m)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
				span.SetAttributes(attribute.Bool("xinbox.permanent", xinbox.IsPermanent(err)))
			}
			return err
		})
	}
}
