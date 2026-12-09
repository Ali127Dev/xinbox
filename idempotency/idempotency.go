// Package idempotency makes any operation safe to retry: the first request
// with a given idempotency key runs it, concurrent duplicates are refused, and
// later duplicates get the stored result back without running it again.
//
// It is the request-side counterpart of the inbox. Use Keeper.Do around any
// operation (gRPC methods, jobs, CLI commands), or Middleware for HTTP APIs,
// which implements the IETF "Idempotency-Key" header draft the way Stripe and
// other payment APIs do:
//
//	keeper := idempotency.New(postgres.NewIdempotencyStore(db))
//	mux.Handle("POST /payments", idempotency.Middleware(keeper,
//	    idempotency.WithScope(func(r *http.Request) string { return userID(r) }),
//	)(paymentsHandler))
//
// # Guarantees
//
// A key is locked for the duration of the operation, and the lock is extended
// by a heartbeat while the operation runs, so a duplicate arriving meanwhile is
// refused with ErrInProgress instead of running the operation a second time.
// If the process dies mid-operation, the lock expires (WithLockTimeout) and a
// retry may run the operation again — wrap the operation's own database writes
// in the same transaction-backed design (or make them idempotent) if even that
// window matters. Completed results are kept for the TTL (default 24h).
//
// Reusing a key with a different request (a different fingerprint) fails with
// ErrMismatch, so a client bug can never return one request's response for
// another.
package idempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Status is the state of an idempotency record.
type Status string

const (
	// StatusInProgress: the operation is running, or its process died before
	// finishing (the lock then expires).
	StatusInProgress Status = "in_progress"
	// StatusCompleted: the operation finished and its response is stored.
	StatusCompleted Status = "completed"
)

// MaxKeyLength is the longest key a Keeper accepts.
const MaxKeyLength = 255

// Errors returned by Keeper.Do.
var (
	// ErrInProgress: another request with the same key is running (HTTP 409).
	ErrInProgress = errors.New("idempotency: a request with this key is in progress")
	// ErrMismatch: the key was used before with a different request (HTTP 422).
	ErrMismatch = errors.New("idempotency: key reused with a different request")
	// ErrInvalidKey: the key is empty, too long or not printable ASCII (HTTP 400).
	ErrInvalidKey = errors.New("idempotency: invalid key")
	// ErrUnavailable wraps store failures that prevented starting the
	// operation; it never ran (HTTP 503).
	ErrUnavailable = errors.New("idempotency: store unavailable")
	// ErrLockLost is returned by stores when the caller's lock token is no
	// longer valid: the lock expired and another request took the key over.
	ErrLockLost = errors.New("idempotency: lock lost")
)

// Record is a stored idempotency key.
type Record struct {
	Key         string
	Fingerprint string
	Status      Status
	// Token identifies the lock holder. Acquire sets it only when the caller
	// acquired the key; Extend, Complete and Release require it.
	Token     string
	Response  []byte
	CreatedAt time.Time
	ExpiresAt time.Time
}

// Store persists idempotency records. Implementations must be safe for
// concurrent use across processes; built-in: postgres, mysql, sqlite, redis
// and memstore. Every store passes storetest.RunIdempotency.
type Store interface {
	// Acquire atomically creates an in-progress record for key, locked for
	// lock and kept for ttl, and returns it with acquired = true and a fresh
	// Token. If the key exists it returns the existing record instead — unless
	// that record has expired, or is in progress with an expired lock and the
	// same fingerprint, in which case the caller takes it over (acquired).
	Acquire(ctx context.Context, key, fingerprint string, lock, ttl time.Duration) (rec Record, acquired bool, err error)
	// Extend renews the lock of an in-progress record held with token.
	// It returns ErrLockLost if token no longer holds it.
	Extend(ctx context.Context, key, token string, lock time.Duration) error
	// Complete stores the response, marks the record completed and keeps it
	// for ttl. It returns ErrLockLost if token no longer holds the record.
	Complete(ctx context.Context, key, token string, response []byte, ttl time.Duration) error
	// Release deletes an in-progress record held with token, so the operation
	// can be retried. It is a no-op if token no longer holds it.
	Release(ctx context.Context, key, token string) error
}

// Cleaner is implemented by stores that need expired records deleted
// explicitly (the SQL stores; Redis expires keys itself).
type Cleaner interface {
	Cleanup(ctx context.Context) (deleted int64, err error)
}

// Hooks are optional callbacks for metrics. They must be fast and must not block.
type Hooks struct {
	OnExecuted   func(key string)            // the operation ran and its result was stored
	OnReplayed   func(key string)            // a stored result was returned
	OnRejected   func(key string, err error) // ErrInProgress or ErrMismatch
	OnStoreError func(op string, err error)  // op: acquire, extend, complete, release
}

// Option configures a Keeper.
type Option func(*options)

type options struct {
	ttl          time.Duration
	lock         time.Duration
	storeTimeout time.Duration
	logger       *slog.Logger
	hooks        []Hooks
}

// WithTTL sets how long completed results are kept and replayed (default 24h).
func WithTTL(d time.Duration) Option { return func(o *options) { o.ttl = d } }

// WithLockTimeout sets how long a key stays locked without a heartbeat
// (default 1m). While the operation runs the lock is extended every third of
// it, so this only bounds how long a crashed process blocks retries.
func WithLockTimeout(d time.Duration) Option { return func(o *options) { o.lock = d } }

// WithStoreTimeout bounds each store call (default 5s).
func WithStoreTimeout(d time.Duration) Option { return func(o *options) { o.storeTimeout = d } }

// WithLogger sets the structured logger (default slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithHooks installs metrics callbacks. Additive.
func WithHooks(h Hooks) Option { return func(o *options) { o.hooks = append(o.hooks, h) } }

// Keeper runs operations at most once per idempotency key.
type Keeper struct {
	store Store
	o     options
}

// New creates a Keeper. It panics if store is nil.
func New(store Store, opts ...Option) *Keeper {
	if store == nil {
		panic("idempotency: New: nil store")
	}
	o := options{ttl: 24 * time.Hour, lock: time.Minute, storeTimeout: 5 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	if o.ttl <= 0 {
		o.ttl = 24 * time.Hour
	}
	if o.lock <= 0 {
		o.lock = time.Minute
	}
	o.lock = max(o.lock, 300*time.Millisecond)
	if o.storeTimeout <= 0 {
		o.storeTimeout = 5 * time.Second
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	return &Keeper{store: store, o: o}
}

// Result is the outcome of Keeper.Do.
type Result struct {
	Response []byte
	// Replayed reports that the operation was not run: Response is the
	// stored result of an earlier request with the same key.
	Replayed bool
}

// Do runs fn once for key. The first call runs fn and stores its response;
// later calls with the same key and fingerprint return that response with
// Replayed set, without running fn. While fn runs, other calls fail with
// ErrInProgress. A call with the same key but another fingerprint fails with
// ErrMismatch.
//
// If fn returns an error, nothing is stored and the key is released, so the
// operation can be retried; to store a failure (and replay it), encode it in
// the response and return a nil error. If fn panics, the key is released and
// the panic continues. fn's context is cancelled if the key's lock is lost.
func (k *Keeper) Do(ctx context.Context, key, fingerprint string, fn func(ctx context.Context) ([]byte, error)) (Result, error) {
	if err := ValidateKey(key); err != nil {
		return Result{}, err
	}
	var (
		rec      Record
		acquired bool
	)
	err := k.call(ctx, "acquire", func(ctx context.Context) (err error) {
		rec, acquired, err = k.store.Acquire(ctx, key, fingerprint, k.o.lock, k.o.ttl)
		return err
	})
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !acquired {
		switch {
		case rec.Fingerprint != fingerprint:
			err = ErrMismatch
		case rec.Status != StatusCompleted:
			err = ErrInProgress
		default:
			k.each(func(h Hooks) {
				if h.OnReplayed != nil {
					h.OnReplayed(key)
				}
			})
			return Result{Response: rec.Response, Replayed: true}, nil
		}
		k.each(func(h Hooks) {
			if h.OnRejected != nil {
				h.OnRejected(key, err)
			}
		})
		return Result{}, err
	}

	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// The heartbeat and Complete must outlive the caller's context: if a
	// client disconnects while the operation still finishes, its result must
	// be stored, or a retry would run the operation again.
	keep := context.WithoutCancel(ctx)
	stop := k.heartbeat(keep, key, rec.Token, cancel)
	finished := false
	defer func() {
		stop()
		if !finished {
			// fn panicked: free the key, then let the panic continue.
			k.release(ctx, key, rec.Token)
		}
	}()

	resp, ferr := fn(runCtx)
	finished = true
	stop()
	if ferr != nil {
		k.release(ctx, key, rec.Token)
		return Result{}, ferr
	}
	if err := k.call(keep, "complete", func(ctx context.Context) error {
		return k.store.Complete(ctx, key, rec.Token, resp, k.o.ttl)
	}); err != nil {
		// The operation succeeded; failing the caller now would only make it
		// retry an operation that already happened.
		k.o.logger.Error("idempotency: result not stored; a retry may run the operation again",
			"key", key, "err", err)
		return Result{Response: resp}, nil
	}
	k.each(func(h Hooks) {
		if h.OnExecuted != nil {
			h.OnExecuted(key)
		}
	})
	return Result{Response: resp}, nil
}

// heartbeat extends the lock every third of its duration until stop is
// called. If the lock is lost it cancels the operation's context.
func (k *Keeper) heartbeat(ctx context.Context, key, token string, cancel context.CancelCauseFunc) (stop func()) {
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		t := time.NewTicker(k.o.lock / 3)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				err := k.call(ctx, "extend", func(ctx context.Context) error {
					return k.store.Extend(ctx, key, token, k.o.lock)
				})
				if errors.Is(err, ErrLockLost) {
					k.o.logger.Error("idempotency: lock lost while the operation was running", "key", key)
					cancel(ErrLockLost)
					return
				}
				if err != nil && ctx.Err() == nil {
					k.o.logger.Warn("idempotency: lock extension failed", "key", key, "err", err)
				}
			}
		}
	}()
	var stopped bool
	return func() {
		if !stopped {
			stopped = true
			close(done)
			<-exited
		}
	}
}

func (k *Keeper) release(ctx context.Context, key, token string) {
	if err := k.call(context.WithoutCancel(ctx), "release", func(ctx context.Context) error {
		return k.store.Release(ctx, key, token)
	}); err != nil {
		k.o.logger.Warn("idempotency: release failed; the key unlocks when its lock expires", "key", key, "err", err)
	}
}

// call runs a store operation with the store timeout and reports failures.
func (k *Keeper) call(ctx context.Context, op string, fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, k.o.storeTimeout)
	defer cancel()
	err := fn(ctx)
	if err != nil && !errors.Is(err, ErrLockLost) {
		k.each(func(h Hooks) {
			if h.OnStoreError != nil {
				h.OnStoreError(op, err)
			}
		})
	}
	return err
}

func (k *Keeper) each(fn func(Hooks)) {
	for _, h := range k.o.hooks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					k.o.logger.Error("idempotency: hook panic", "panic", r)
				}
			}()
			fn(h)
		}()
	}
}

// DoJSON is Do for operations returning a JSON-serializable value.
func DoJSON[T any](ctx context.Context, k *Keeper, key, fingerprint string, fn func(ctx context.Context) (T, error)) (v T, replayed bool, err error) {
	res, err := k.Do(ctx, key, fingerprint, func(ctx context.Context) ([]byte, error) {
		out, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		return json.Marshal(out)
	})
	if err != nil {
		return v, false, err
	}
	if err := json.Unmarshal(res.Response, &v); err != nil {
		return v, res.Replayed, fmt.Errorf("idempotency: decode stored response: %w", err)
	}
	return v, res.Replayed, nil
}

// ValidateKey returns ErrInvalidKey unless key is 1-255 bytes of printable ASCII.
func ValidateKey(key string) error {
	if key == "" || len(key) > MaxKeyLength {
		return ErrInvalidKey
	}
	for i := range len(key) {
		if key[i] < 0x20 || key[i] > 0x7e {
			return ErrInvalidKey
		}
	}
	return nil
}

// Fingerprint hashes the parts that identify a request (SHA-256, hex). Parts
// are length-prefixed, so ("ab", "c") and ("a", "bc") differ.
func Fingerprint(parts ...[]byte) string {
	h := sha256.New()
	var n [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write(p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// NewToken returns a random lock token, for Store implementations.
func NewToken() string { return rand.Text() }
