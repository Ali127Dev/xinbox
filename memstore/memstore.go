// Package memstore is an in-memory xinbox store and idempotency-key store for
// tests, examples and local development. It implements the full contracts —
// de-duplication, leases, attempts, ordering, dead-lettering, inline
// processing, cleanup, requeue and stats — and passes the same conformance
// suites (package storetest) as the SQL stores.
//
// It is not durable and has no transactions: handlers receive a nil Tx. Do
// not use it in production.
package memstore

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/Ali127Dev/xinbox"
)

type row struct {
	seq         int64
	m           xinbox.Message
	status      xinbox.Status
	owner       string
	lockedUntil time.Time
	availableAt time.Time
	processedAt time.Time
	lastError   string
	busy        bool // a handler is running for this row (the SQL row lock)
	provisional bool // inserted by an inline Process that has not committed yet
}

// Store is an in-memory inbox. The zero value is not usable; call New.
type Store struct {
	mu          sync.Mutex
	unlocked    *sync.Cond // broadcast when a row stops being busy
	rows        []*row     // receive order
	byID        map[string]*row
	seq         int64
	ordered     bool
	maxAttempts int
	discard     bool
}

var _ interface {
	xinbox.Store
	xinbox.DirectStore
	xinbox.Writer
	xinbox.Cleaner
} = (*Store)(nil)

// Option configures the store.
type Option func(*Store)

// WithOrdering enables strict per-key ordering (see postgres.WithOrdering).
func WithOrdering() Option { return func(s *Store) { s.ordered = true } }

// WithMaxAttempts sets the default attempt limit for new messages (default 10).
func WithMaxAttempts(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.maxAttempts = n
		}
	}
}

// WithDiscardPayload empties payload and headers once a message is processed.
func WithDiscardPayload() Option { return func(s *Store) { s.discard = true } }

// New creates an empty store.
func New(opts ...Option) *Store {
	s := &Store{byID: map[string]*row{}, maxAttempts: 10}
	s.unlocked = sync.NewCond(&s.mu)
	for _, o := range opts {
		o(s)
	}
	return s
}

// Insert stores msgs, skipping IDs already present, and returns how many were
// new. ex is ignored (pass nil); it exists to match xinbox.Writer.
func (s *Store) Insert(_ context.Context, _ xinbox.Execer, msgs ...xinbox.Message) (int64, error) {
	for _, m := range msgs {
		if err := m.Validate(); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, m := range msgs {
		r, ok := s.byID[m.ID]
		for ok && r.provisional {
			s.unlocked.Wait() // the inline insert commits or rolls back
			r, ok = s.byID[m.ID]
		}
		if ok {
			continue
		}
		s.add(m, time.Now())
		n++
	}
	return n, nil
}

func (s *Store) add(m xinbox.Message, now time.Time) *row {
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	if m.MaxAttempts <= 0 {
		m.MaxAttempts = s.maxAttempts
	}
	m.Headers = maps.Clone(m.Headers)
	m.Payload = slices.Clone(m.Payload)
	m.Attempts, m.ReceivedAt = 0, now
	avail := now
	if !m.AvailableAt.IsZero() && m.AvailableAt.After(now) {
		avail = m.AvailableAt
	}
	m.AvailableAt = time.Time{}
	s.seq++
	r := &row{seq: s.seq, m: m, status: xinbox.StatusPending, availableAt: avail}
	s.rows = append(s.rows, r)
	s.byID[m.ID] = r
	return r
}

// Claim leases up to limit due messages to owner.
func (s *Store) Claim(_ context.Context, owner string, limit int, lease time.Duration) ([]xinbox.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	var out []xinbox.Message
	blocked := map[string]bool{} // keys with an older pending/processing message (ordered mode)
	for _, r := range s.rows {
		if len(out) >= limit {
			break
		}
		active := r.status == xinbox.StatusPending || r.status == xinbox.StatusProcessing
		due := !r.busy && ((r.status == xinbox.StatusPending && !r.availableAt.After(now)) ||
			(r.status == xinbox.StatusProcessing && r.lockedUntil.Before(now) && r.m.Attempts < r.m.MaxAttempts))
		if s.ordered && r.m.Key != "" {
			if blocked[r.m.Key] {
				continue
			}
			if active {
				blocked[r.m.Key] = true
			}
		}
		if !due {
			continue
		}
		r.status, r.owner, r.lockedUntil = xinbox.StatusProcessing, owner, now.Add(lease)
		r.m.Attempts++
		out = append(out, copyMessage(r.m))
	}
	return out, nil
}

// Complete runs fn (with a nil Tx) and marks the message processed, if owner
// still holds its lease. While fn runs the message cannot be claimed.
func (s *Store) Complete(ctx context.Context, owner, id string, fn xinbox.TxFunc) error {
	s.mu.Lock()
	r, ok := s.byID[id]
	if !ok || r.busy || r.owner != owner || r.status != xinbox.StatusProcessing {
		s.mu.Unlock()
		return xinbox.ErrLeaseLost
	}
	r.busy = true
	s.mu.Unlock()

	err := fn(ctx, nil)

	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.unlocked.Broadcast()
	r.busy = false
	if err != nil {
		return err
	}
	if r.owner != owner || r.status != xinbox.StatusProcessing {
		return xinbox.ErrLeaseLost
	}
	s.markProcessed(r)
	return nil
}

func (s *Store) markProcessed(r *row) {
	r.status, r.processedAt, r.owner, r.lockedUntil, r.lastError = xinbox.StatusProcessed, time.Now(), "", time.Time{}, ""
	if s.discard {
		r.m.Payload, r.m.Headers = []byte{}, nil
	}
}

// MarkFailed records a failed attempt if owner still holds the lease.
func (s *Store) MarkFailed(_ context.Context, owner string, f xinbox.Failure) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.byID[f.ID]
	if !ok || r.owner != owner || r.status != xinbox.StatusProcessing {
		return nil
	}
	s.fail(r, f)
	return nil
}

func (s *Store) fail(r *row, f xinbox.Failure) {
	r.status = xinbox.StatusPending
	if f.Dead {
		r.status = xinbox.StatusDead
	}
	r.m.Attempts = max(f.Attempts, 0)
	r.lastError = f.Error
	r.availableAt = time.Now().Add(max(f.Delay, 0))
	r.owner, r.lockedUntil = "", time.Time{}
}

// Process implements xinbox.DirectStore. fn receives a nil Tx.
func (s *Store) Process(ctx context.Context, m xinbox.Message, fn xinbox.TxFunc) (xinbox.Outcome, int, int, error) {
	if err := m.Validate(); err != nil {
		return 0, 0, 0, err
	}
	s.mu.Lock()
	r, existed := s.byID[m.ID]
	for existed && r.busy {
		// Concurrent duplicates wait on the row, as on the SQL row lock.
		s.unlocked.Wait()
		r, existed = s.byID[m.ID]
	}
	now := time.Now()
	if !existed {
		r = s.add(m, now)
		r.provisional = true
	}
	attempts, maxAttempts := r.m.Attempts, r.m.MaxAttempts
	switch {
	case r.status == xinbox.StatusProcessed:
		s.mu.Unlock()
		return xinbox.OutcomeDuplicate, attempts, maxAttempts, nil
	case r.status == xinbox.StatusDead:
		s.mu.Unlock()
		return xinbox.OutcomeDead, attempts, maxAttempts, nil
	case r.status == xinbox.StatusProcessing && r.lockedUntil.After(now):
		if !existed {
			s.remove(r)
		}
		s.mu.Unlock()
		return 0, attempts, maxAttempts, xinbox.ErrBusy
	}
	r.busy = true
	s.mu.Unlock()

	attempt := attempts + 1
	err := fn(ctx, nil)

	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.unlocked.Broadcast()
	r.busy = false
	provisional := r.provisional
	r.provisional = false
	if err != nil {
		if provisional {
			s.remove(r) // the SQL stores roll the insert back
		}
		return xinbox.OutcomeRetry, attempt, maxAttempts, err
	}
	r.m.Attempts = attempt
	s.markProcessed(r)
	return xinbox.OutcomeProcessed, attempt, maxAttempts, nil
}

// RecordFailure implements xinbox.DirectStore.
func (s *Store) RecordFailure(_ context.Context, m xinbox.Message, f xinbox.Failure) error {
	if err := m.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	r, ok := s.byID[m.ID]
	if !ok {
		r = s.add(m, now)
	}
	if r.status == xinbox.StatusPending || (r.status == xinbox.StatusProcessing && r.lockedUntil.Before(now)) {
		s.fail(r, f)
	}
	return nil
}

func (s *Store) remove(r *row) {
	delete(s.byID, r.m.ID)
	if i := slices.Index(s.rows, r); i >= 0 {
		s.rows = slices.Delete(s.rows, i, i+1)
	}
}

// Cleanup dead-letters expired leases of exhausted messages and deletes
// processed messages older than retention (if > 0).
func (s *Store) Cleanup(_ context.Context, retention time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var deleted int64
	kept := s.rows[:0]
	for _, r := range s.rows {
		if r.status == xinbox.StatusProcessing && !r.busy && r.lockedUntil.Before(now) && r.m.Attempts >= r.m.MaxAttempts {
			r.status, r.owner, r.lockedUntil, r.lastError = xinbox.StatusDead, "", time.Time{}, "lease expired after max attempts"
		}
		if retention > 0 && r.status == xinbox.StatusProcessed && r.processedAt.Before(now.Add(-retention)) {
			delete(s.byID, r.m.ID)
			deleted++
			continue
		}
		kept = append(kept, r)
	}
	clear(s.rows[len(kept):])
	s.rows = kept
	return deleted, nil
}

// Requeue moves dead messages back to pending with a fresh attempt budget.
// With no ids, every dead message is requeued.
func (s *Store) Requeue(_ context.Context, ids ...string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var n int64
	requeue := func(r *row) {
		if r.status == xinbox.StatusDead {
			r.status, r.m.Attempts, r.lastError, r.availableAt = xinbox.StatusPending, 0, "", now
			n++
		}
	}
	if len(ids) == 0 {
		for _, r := range s.rows {
			requeue(r)
		}
		return n, nil
	}
	for _, id := range ids {
		if r, ok := s.byID[id]; ok {
			requeue(r)
		}
	}
	return n, nil
}

// Stats returns backlog counters.
func (s *Store) Stats(_ context.Context) (xinbox.Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var st xinbox.Stats
	for _, r := range s.rows {
		switch r.status {
		case xinbox.StatusPending:
			st.Pending++
			if !r.availableAt.After(now) {
				st.OldestPending = max(st.OldestPending, now.Sub(r.availableAt))
			}
		case xinbox.StatusProcessing:
			st.Processing++
		case xinbox.StatusDead:
			st.Dead++
		}
	}
	return st, nil
}

// Lookup returns the status of the message with id; false if it is unknown.
func (s *Store) Lookup(_ context.Context, id string) (xinbox.Status, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.byID[id]; ok {
		return r.status, true, nil
	}
	return "", false, nil
}

// Record is a snapshot of one stored message, for assertions in tests.
type Record struct {
	Message   xinbox.Message
	Status    xinbox.Status
	LastError string
}

// Records returns a snapshot of every stored message in receive order,
// optionally filtered to the given statuses.
func (s *Store) Records(statuses ...xinbox.Status) []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Record
	for _, r := range s.rows {
		if len(statuses) == 0 || slices.Contains(statuses, r.status) {
			out = append(out, Record{Message: copyMessage(r.m), Status: r.status, LastError: r.lastError})
		}
	}
	return out
}

func copyMessage(m xinbox.Message) xinbox.Message {
	m.Headers = maps.Clone(m.Headers)
	m.Payload = slices.Clone(m.Payload)
	if m.Payload == nil {
		m.Payload = []byte{}
	}
	return m
}
