package xinbox

import (
	"context"
	"fmt"
	"sync"
)

// Handler processes one message. Make every database write through tx: those
// writes commit atomically with the inbox record, so they happen exactly once.
// Side effects outside the database (HTTP calls, emails) happen at least once;
// make them idempotent too, for example by passing m.ID as an idempotency key.
//
// Return nil to mark the message processed, an error to retry it with backoff,
// Permanent(err) to dead-letter it at once, or RetryAfter(err, d) to retry
// after a specific delay. ctx is cancelled when the handler timeout elapses.
type Handler interface {
	Handle(ctx context.Context, tx Tx, m Message) error
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(ctx context.Context, tx Tx, m Message) error

// Handle calls f(ctx, tx, m).
func (f HandlerFunc) Handle(ctx context.Context, tx Tx, m Message) error { return f(ctx, tx, m) }

// Middleware wraps a Handler, e.g. for tracing or logging.
type Middleware func(Handler) Handler

// Chain wraps h with mw; the first middleware is the outermost.
func Chain(h Handler, mw ...Middleware) Handler {
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return h
}

// Discard is a handler that does nothing and succeeds — e.g. as a Mux default
// to skip message types this service does not care about.
var Discard Handler = HandlerFunc(func(context.Context, Tx, Message) error { return nil })

// JSON returns a handler that unmarshals the payload into a T and calls fn. A
// payload that does not decode is dead-lettered (Permanent).
func JSON[T any](fn func(ctx context.Context, tx Tx, v T, m Message) error) Handler {
	return HandlerFunc(func(ctx context.Context, tx Tx, m Message) error {
		var v T
		if err := m.DecodeJSON(&v); err != nil {
			return err
		}
		return fn(ctx, tx, v, m)
	})
}

// Mux dispatches messages to handlers by Message.Type. It is safe for
// concurrent use; register handlers before starting workers.
type Mux struct {
	mu       sync.RWMutex
	handlers map[string]Handler
	fallback Handler
}

// NewMux returns an empty Mux.
func NewMux() *Mux { return &Mux{handlers: map[string]Handler{}} }

// Register registers h for msgType. It panics if h is nil or msgType
// already has a handler.
func (m *Mux) Register(msgType string, h Handler) {
	if h == nil {
		panic("xinbox: Mux.Register: nil handler for " + msgType)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.handlers[msgType]; dup {
		panic("xinbox: Mux.Register: duplicate handler for " + msgType)
	}
	m.handlers[msgType] = h
}

// RegisterFunc registers fn for msgType.
func (m *Mux) RegisterFunc(msgType string, fn func(ctx context.Context, tx Tx, m Message) error) {
	m.Register(msgType, HandlerFunc(fn))
}

// Default sets the handler for types without one (default: fail with
// ErrNoHandler, which dead-letters the message). Use Discard to skip them.
func (m *Mux) Default(h Handler) {
	m.mu.Lock()
	m.fallback = h
	m.mu.Unlock()
}

// Types returns the registered message types.
func (m *Mux) Types() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.handlers))
	for t := range m.handlers {
		out = append(out, t)
	}
	return out
}

// Handle dispatches msg to the handler registered for its type.
func (m *Mux) Handle(ctx context.Context, tx Tx, msg Message) error {
	m.mu.RLock()
	h, ok := m.handlers[msg.Type]
	if !ok {
		h = m.fallback
	}
	m.mu.RUnlock()
	if h == nil {
		return fmt.Errorf("%w %q", ErrNoHandler, msg.Type)
	}
	return h.Handle(ctx, tx, msg)
}
