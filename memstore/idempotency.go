package memstore

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/Ali127Dev/xinbox/idempotency"
)

// IdempotencyStore is an in-memory idempotency.Store. The zero value is not
// usable; call NewIdempotencyStore.
type IdempotencyStore struct {
	mu   sync.Mutex
	recs map[string]*keyRecord
}

type keyRecord struct {
	rec         idempotency.Record
	lockedUntil time.Time
}

var _ interface {
	idempotency.Store
	idempotency.Cleaner
} = (*IdempotencyStore)(nil)

// NewIdempotencyStore creates an empty store.
func NewIdempotencyStore() *IdempotencyStore {
	return &IdempotencyStore{recs: map[string]*keyRecord{}}
}

// Acquire implements idempotency.Store.
func (s *IdempotencyStore) Acquire(_ context.Context, key, fingerprint string, lock, ttl time.Duration) (idempotency.Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if r, ok := s.recs[key]; ok {
		takeover := r.rec.ExpiresAt.Before(now) || (r.rec.Status == idempotency.StatusInProgress &&
			r.lockedUntil.Before(now) && r.rec.Fingerprint == fingerprint)
		if !takeover {
			out := r.rec
			out.Token = ""
			out.Response = slices.Clone(out.Response)
			return out, false, nil
		}
	}
	rec := idempotency.Record{Key: key, Fingerprint: fingerprint, Status: idempotency.StatusInProgress,
		Token: idempotency.NewToken(), CreatedAt: now, ExpiresAt: now.Add(ttl)}
	s.recs[key] = &keyRecord{rec: rec, lockedUntil: now.Add(lock)}
	return rec, true, nil
}

func (s *IdempotencyStore) held(key, token string) (*keyRecord, bool) {
	r, ok := s.recs[key]
	if !ok || r.rec.Token != token || r.rec.Status != idempotency.StatusInProgress {
		return nil, false
	}
	return r, true
}

// Extend implements idempotency.Store.
func (s *IdempotencyStore) Extend(_ context.Context, key, token string, lock time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.held(key, token)
	if !ok {
		return idempotency.ErrLockLost
	}
	r.lockedUntil = time.Now().Add(lock)
	return nil
}

// Complete implements idempotency.Store.
func (s *IdempotencyStore) Complete(_ context.Context, key, token string, response []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.held(key, token)
	if !ok {
		return idempotency.ErrLockLost
	}
	r.rec.Status, r.rec.Token = idempotency.StatusCompleted, ""
	r.rec.Response = slices.Clone(response)
	r.rec.ExpiresAt = time.Now().Add(ttl)
	r.lockedUntil = time.Time{}
	return nil
}

// Release implements idempotency.Store.
func (s *IdempotencyStore) Release(_ context.Context, key, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.held(key, token); ok {
		delete(s.recs, key)
	}
	return nil
}

// Cleanup deletes expired records.
func (s *IdempotencyStore) Cleanup(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var n int64
	for k, r := range s.recs {
		if r.rec.ExpiresAt.Before(now) {
			delete(s.recs, k)
			n++
		}
	}
	return n, nil
}
