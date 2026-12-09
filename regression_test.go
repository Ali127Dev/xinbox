package xinbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
)

type unrecordable struct{ *memstore.Store }

func (unrecordable) RecordFailure(context.Context, xinbox.Message, xinbox.Failure) error {
	return errors.New("db down")
}

// If a permanent failure can't be recorded, the message was not
// dead-lettered, so the consumer must not drop it.
func TestProcessorUnrecordedPermanentFailureStaysRetryable(t *testing.T) {
	p := xinbox.NewProcessor(unrecordable{memstore.New()}, xinbox.HandlerFunc(
		func(context.Context, xinbox.Tx, xinbox.Message) error {
			return xinbox.Permanent(errors.New("bad payload"))
		},
	), xinbox.WithLogger(quiet))
	out, err := p.Process(context.Background(), msg("a"))
	if err == nil || out != xinbox.OutcomeRetry || xinbox.IsPermanent(err) {
		t.Fatalf("= %v, %v (permanent=%v); want a retryable error", out, err, xinbox.IsPermanent(err))
	}
}

// Concurrent deliveries of one message wait for each other, like on an SQL
// row lock, and the second sees a duplicate.
func TestMemstoreConcurrentDuplicatesWait(t *testing.T) {
	s := memstore.New()
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	p := xinbox.NewProcessor(s, xinbox.HandlerFunc(func(context.Context, xinbox.Tx, xinbox.Message) error {
		once.Do(func() { close(started); <-release })
		return nil
	}), xinbox.WithLogger(quiet))
	first := make(chan xinbox.Outcome)
	go func() { out, _ := p.Process(context.Background(), msg("a")); first <- out }()
	<-started
	second := make(chan xinbox.Outcome)
	go func() { out, _ := p.Process(context.Background(), msg("a")); second <- out }()
	select {
	case out := <-second:
		t.Fatalf("second delivery did not wait: %v", out)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if a, b := <-first, <-second; a != xinbox.OutcomeProcessed || b != xinbox.OutcomeDuplicate {
		t.Fatalf("outcomes %v, %v", a, b)
	}
}

// An enqueue that races an inline attempt which then fails must not be lost.
func TestMemstoreEnqueueDuringFailedInlineAttempt(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	started := make(chan struct{})
	release := make(chan struct{})
	p := xinbox.NewProcessor(s, xinbox.HandlerFunc(func(context.Context, xinbox.Tx, xinbox.Message) error {
		close(started)
		<-release
		return errors.New("boom")
	}), xinbox.WithLogger(quiet), xinbox.WithHandoff())
	done := make(chan struct{})
	go func() { _, _ = p.Process(ctx, msg("a")); close(done) }()
	<-started
	inserted := make(chan int64)
	go func() { n, _ := s.Insert(ctx, nil, msg("a")); inserted <- n }()
	time.Sleep(20 * time.Millisecond)
	close(release)
	<-done
	<-inserted
	if r, ok, err := s.Lookup(ctx, "a"); err != nil || !ok || r != xinbox.StatusPending {
		t.Fatalf("message after race: %v, %v; want pending", r, ok)
	}
}
