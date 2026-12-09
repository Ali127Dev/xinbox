package xinbox_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
)

func TestMux(t *testing.T) {
	ctx := context.Background()
	mux := xinbox.NewMux()
	var got string
	mux.RegisterFunc("order.created", func(_ context.Context, _ xinbox.Tx, m xinbox.Message) error {
		got = "created:" + m.ID
		return nil
	})
	type paid struct {
		Amount int `json:"amount"`
	}
	mux.Register("order.paid", xinbox.JSON(func(_ context.Context, _ xinbox.Tx, v paid, _ xinbox.Message) error {
		got = "paid:" + strconv.Itoa(v.Amount)
		return nil
	}))
	if err := mux.Handle(ctx, nil, xinbox.NewMessage("1", "t", "order.created", nil)); err != nil || got != "created:1" {
		t.Fatal(got, err)
	}
	if err := mux.Handle(ctx, nil, xinbox.NewMessage("2", "t", "order.paid", []byte(`{"amount":7}`))); err != nil || got != "paid:7" {
		t.Fatal(got, err)
	}
	if err := mux.Handle(ctx, nil, xinbox.NewMessage("3", "t", "order.paid", []byte(`{`))); !xinbox.IsPermanent(err) {
		t.Fatalf("malformed JSON = %v, want permanent", err)
	}
	err := mux.Handle(ctx, nil, xinbox.NewMessage("4", "t", "unknown", nil))
	if !errors.Is(err, xinbox.ErrNoHandler) || !xinbox.IsPermanent(err) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("unknown type = %v", err)
	}
	mux.Default(xinbox.Discard)
	if err := mux.Handle(ctx, nil, xinbox.NewMessage("4", "t", "unknown", nil)); err != nil {
		t.Fatal(err)
	}
	if len(mux.Types()) != 2 {
		t.Fatal(mux.Types())
	}
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate registration must panic")
		}
	}()
	mux.Register("order.created", xinbox.Discard)
}

func TestChainOrder(t *testing.T) {
	var trace []string
	mw := func(name string) xinbox.Middleware {
		return func(next xinbox.Handler) xinbox.Handler {
			return xinbox.HandlerFunc(func(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error {
				trace = append(trace, name)
				return next.Handle(ctx, tx, m)
			})
		}
	}
	h := xinbox.Chain(xinbox.HandlerFunc(func(context.Context, xinbox.Tx, xinbox.Message) error {
		trace = append(trace, "handler")
		return nil
	}), mw("outer"), mw("inner"))
	_ = h.Handle(context.Background(), nil, xinbox.Message{})
	if strings.Join(trace, ",") != "outer,inner,handler" {
		t.Fatal(trace)
	}
}

func TestErrorsHelpers(t *testing.T) {
	base := errors.New("x")
	if xinbox.Permanent(nil) != nil || xinbox.RetryAfter(nil, time.Second) != nil {
		t.Fatal("nil must stay nil")
	}
	wrapped := xinbox.Permanent(base)
	if !errors.Is(wrapped, base) || !xinbox.IsPermanent(wrapped) || xinbox.IsPermanent(base) {
		t.Fatal("Permanent")
	}
	ra := xinbox.RetryAfter(base, time.Minute)
	if d, ok := xinbox.RetryDelay(ra); !ok || d != time.Minute || !errors.Is(ra, base) {
		t.Fatal("RetryAfter")
	}
}

func TestMessageHelpers(t *testing.T) {
	m := xinbox.NewMessage("id", "t", "x", nil).WithHeader("a", "1")
	m2 := m.WithHeader("b", "2").WithKey("k").WithMaxAttempts(3)
	if _, ok := m.Headers["b"]; ok {
		t.Fatal("WithHeader mutated the original")
	}
	if m2.Header("a") != "1" || m2.Key != "k" || m2.MaxAttempts != 3 {
		t.Fatalf("%+v", m2)
	}
	if !m.WithDelay(time.Hour).AvailableAt.After(time.Now()) {
		t.Fatal("WithDelay")
	}
	first, second := xinbox.HashID("a", "b"), xinbox.HashID("a", "b")
	if xinbox.HashID("ab", "c") == xinbox.HashID("a", "bc") || len(first) != 64 || first != second {
		t.Fatal("HashID")
	}
	if id := xinbox.NewID(); len(id) != 36 || id[14] != '7' {
		t.Fatal(id)
	}
	var v struct{ A int }
	if err := xinbox.NewMessage("1", "", "", []byte(`{"A":2}`)).DecodeJSON(&v); err != nil || v.A != 2 {
		t.Fatal(err)
	}
	if xinbox.OutcomeDuplicate.String() != "duplicate" || xinbox.Outcome(0).String() != "unknown" {
		t.Fatal("Outcome.String")
	}
}
