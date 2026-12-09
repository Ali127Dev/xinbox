package xinbox

import (
	"errors"
	"time"
)

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marks err as non-retryable: the message is dead-lettered at once
// instead of being retried. Use it for failures no retry can fix — a malformed
// payload, a reference to something that will never exist, a business rule
// violation. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err (or any error it wraps) was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

type retryAfterError struct {
	err   error
	delay time.Duration
}

func (r retryAfterError) Error() string { return r.err.Error() }
func (r retryAfterError) Unwrap() error { return r.err }

// RetryAfter makes the next attempt wait d instead of the backoff policy's
// delay — for example the Retry-After of a rate-limited API. It still counts
// as an attempt. RetryAfter(nil, d) returns nil.
func RetryAfter(err error, d time.Duration) error {
	if err == nil {
		return nil
	}
	return retryAfterError{err: err, delay: max(d, 0)}
}

// RetryDelay returns the delay requested with RetryAfter, if any.
func RetryDelay(err error) (time.Duration, bool) {
	var r retryAfterError
	if errors.As(err, &r) {
		return r.delay, true
	}
	return 0, false
}

// ErrLeaseLost is returned by Store.Complete when the worker no longer holds
// the message's lease (it expired and another worker claimed the message, or
// it was processed meanwhile). The handler's transaction was rolled back.
var ErrLeaseLost = errors.New("xinbox: lease lost")

// ErrBusy is returned by Processor.Process when a worker currently holds a
// lease on the message. It is retryable: the broker should redeliver later,
// by which time the message is processed and the redelivery is a duplicate.
var ErrBusy = errors.New("xinbox: message is being processed by a worker")

// ErrNoHandler is returned by Mux for a message type without a handler. It is
// permanent; register a Default handler to change that.
var ErrNoHandler = Permanent(errors.New("xinbox: no handler for message type"))
