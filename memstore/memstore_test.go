package memstore_test

import (
	"context"
	"testing"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/memstore"
	"github.com/Ali127Dev/xinbox/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, storetest.Harness[*memstore.Store]{
		New: func(_ *testing.T, cfg storetest.Config) *memstore.Store {
			if cfg.Ordered {
				return memstore.New(memstore.WithOrdering())
			}
			return memstore.New()
		},
		Insert: func(ctx context.Context, s *memstore.Store, msgs ...xinbox.Message) (int64, error) {
			return s.Insert(ctx, nil, msgs...)
		},
	})
}

func TestIdempotencyConformance(t *testing.T) {
	storetest.RunIdempotency(t, func(*testing.T) idempotency.Store { return memstore.NewIdempotencyStore() })
}

func TestRecordsAndDiscard(t *testing.T) {
	ctx := context.Background()
	s := memstore.New(memstore.WithDiscardPayload())
	m := xinbox.NewMessage("1", "t", "x", []byte("secret")).WithHeader("h", "v")
	if _, err := s.Insert(ctx, nil, m); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.Process(ctx, m, func(context.Context, xinbox.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	recs := s.Records(xinbox.StatusProcessed)
	if len(recs) != 1 || len(recs[0].Message.Payload) != 0 || recs[0].Message.Headers != nil {
		t.Fatalf("records %+v", recs)
	}
}
