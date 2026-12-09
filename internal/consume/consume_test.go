package consume_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
)

func TestDeliverOrdered(t *testing.T) {
	boom := errors.New("boom")
	msgs := []xinbox.Message{
		{ID: "1", Key: "a"}, {ID: "2", Key: "b"}, {ID: "3", Key: "a"}, {ID: "4", Key: "b"}, {ID: "5"},
	}
	for _, tc := range []struct {
		name  string
		order consume.Order
		fail  map[string]error
		want  []string // delivered IDs
		held  []int    // indexes given ErrNotAttempted
	}{
		{"unordered", consume.Unordered, map[string]error{"1": boom}, []string{"1", "2", "3", "4", "5"}, nil},
		{"in order", consume.InOrder, map[string]error{"2": boom}, []string{"1", "2"}, []int{2, 3, 4}},
		{"per key", consume.PerKey, map[string]error{"1": boom}, []string{"1", "2", "4", "5"}, []int{2}},
		{"permanent does not block", consume.InOrder, map[string]error{"1": xinbox.Permanent(boom)},
			[]string{"1", "2", "3", "4", "5"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			r := xinbox.ReceiverFunc(func(_ context.Context, m xinbox.Message) error {
				got = append(got, m.ID)
				return tc.fail[m.ID]
			})
			errs := consume.DeliverOrdered(context.Background(), r, msgs, tc.order)
			if len(got) != len(tc.want) {
				t.Fatalf("delivered %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("delivered %v, want %v", got, tc.want)
				}
			}
			for _, i := range tc.held {
				if !errors.Is(errs[i], consume.ErrNotAttempted) || consume.Classify(errs[i]) != consume.Retry {
					t.Fatalf("message %d = %v, want held back", i, errs[i])
				}
			}
		})
	}
}
