package xinbox

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
)

// Status is the lifecycle state of an inbox row.
type Status string

const (
	// StatusPending: received, waiting to be processed (or to be retried).
	StatusPending Status = "pending"
	// StatusProcessing: leased to a worker.
	StatusProcessing Status = "processing"
	// StatusProcessed: the handler ran and its transaction committed. The row
	// stays as the de-duplication record until retention deletes it.
	StatusProcessed Status = "processed"
	// StatusDead: dead-lettered after a permanent error or too many attempts.
	StatusDead Status = "dead"
)

// Header names written by xoutbox publishers. The built-in consumers read the
// message ID, type and key from them, so an xoutbox → broker → xinbox pipeline
// de-duplicates end to end on the producer's event ID.
const (
	HeaderID   = "outbox-id"
	HeaderType = "outbox-type"
	HeaderKey  = "outbox-key"
)

// MaxIDLength is the longest message ID the stores accept. Use HashID to fit
// longer natural keys.
const MaxIDLength = 255

// ErrInvalidID is returned for a message whose ID is empty or longer than
// MaxIDLength. It is permanent: retrying cannot give the message an ID.
var ErrInvalidID = Permanent(errors.New("xinbox: message ID must be 1-255 bytes"))

// Message is a message received from a broker (or any other source) to be
// processed exactly once.
type Message struct {
	// ID is the de-duplication key: two messages with the same ID are the same
	// message, and only the first is processed. It must be stable across
	// redeliveries — the producer's event ID (xoutbox's outbox-id header), a
	// broker message ID, or a natural key such as "payment:" + paymentID.
	ID string
	// Topic is where the message came from (topic, queue, subject, stream).
	Topic string
	// Key is the ordering key (e.g. an aggregate ID). Messages sharing a key are
	// processed in the order they were received. Empty means unordered.
	Key string
	// Type is a free-form message name such as "order.created"; Mux dispatches on it.
	Type    string
	Payload []byte
	Headers map[string]string

	// AvailableAt delays processing until the given time. Zero means immediately.
	AvailableAt time.Time
	// MaxAttempts overrides the store default. Zero means the store default.
	MaxAttempts int

	// Attempts is set by the store: the number of this processing attempt, 1-based.
	Attempts int
	// ReceivedAt is set by the store: when the message was first stored.
	ReceivedAt time.Time
}

// NewMessage creates a message.
func NewMessage(id, topic, msgType string, payload []byte) Message {
	return Message{ID: id, Topic: topic, Type: msgType, Payload: payload}
}

// WithKey returns a copy of m with the ordering key set.
func (m Message) WithKey(key string) Message { m.Key = key; return m }

// WithHeader returns a copy of m with the header set. The original header map
// is not modified.
func (m Message) WithHeader(k, v string) Message {
	h := make(map[string]string, len(m.Headers)+1)
	maps.Copy(h, m.Headers)
	h[k] = v
	m.Headers = h
	return m
}

// WithDelay returns a copy of m that will not be processed before d has elapsed.
func (m Message) WithDelay(d time.Duration) Message { m.AvailableAt = time.Now().Add(d); return m }

// WithMaxAttempts returns a copy of m with a custom attempt limit.
func (m Message) WithMaxAttempts(n int) Message { m.MaxAttempts = n; return m }

// Header returns the value of header k, or "".
func (m Message) Header(k string) string { return m.Headers[k] }

// DecodeJSON unmarshals the payload into v. A malformed payload can never be
// processed, so the error is marked Permanent.
func (m Message) DecodeJSON(v any) error {
	if err := json.Unmarshal(m.Payload, v); err != nil {
		return Permanent(fmt.Errorf("xinbox: decode %s message %s: %w", m.Type, m.ID, err))
	}
	return nil
}

// Validate reports ErrInvalidID if m cannot be stored.
func (m Message) Validate() error {
	if m.ID == "" || len(m.ID) > MaxIDLength {
		return ErrInvalidID
	}
	return nil
}

// HashID derives a deterministic message ID from parts (SHA-256, 64 hex
// characters). Use it when the natural de-duplication key is composite or too
// long, e.g. HashID(topic, partition, offset). Parts are length-prefixed, so
// ("ab", "c") and ("a", "bc") give different IDs.
func HashID(parts ...string) string {
	h := sha256.New()
	var n [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// NewID returns a random UUIDv7 (time-ordered, index friendly). Only use it
// for messages that have no natural identity: a random ID defeats
// de-duplication across redeliveries.
func NewID() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixMilli())<<16) // 48-bit ms timestamp in b[0:6]
	_, _ = rand.Read(b[6:])
	b[6] = b[6]&0x0f | 0x70
	b[8] = b[8]&0x3f | 0x80

	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:], b[10:])
	return string(s[:])
}
