package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
)

// HeaderKey is the request header carrying the idempotency key (IETF draft
// "The Idempotency-Key HTTP Header Field").
const HeaderKey = "Idempotency-Key"

// HeaderReplayed is set to "true" on responses replayed from the store.
const HeaderReplayed = "Idempotent-Replayed"

// HTTPOption configures Middleware.
type HTTPOption func(*httpOptions)

type httpOptions struct {
	header       string
	methods      []string
	required     bool
	scope        func(*http.Request) string
	fingerprint  func(r *http.Request, body []byte) string
	maxBody      int64
	maxResponse  int
	cacheable    func(status int) bool
	failOpen     bool
	errorHandler func(w http.ResponseWriter, r *http.Request, status int, err error)
}

// WithHeader sets the request header name (default "Idempotency-Key").
func WithHeader(name string) HTTPOption { return func(o *httpOptions) { o.header = name } }

// WithMethods sets the methods the middleware applies to (default POST and
// PATCH, the non-idempotent ones). Other methods pass through.
func WithMethods(methods ...string) HTTPOption {
	return func(o *httpOptions) { o.methods = methods }
}

// WithRequired rejects requests without a key with 400 instead of passing
// them through.
func WithRequired() HTTPOption { return func(o *httpOptions) { o.required = true } }

// WithScope namespaces keys, typically by the authenticated user, tenant or
// API key, so that one client can never replay another client's response.
// Strongly recommended for any multi-user API. The default scope is empty.
func WithScope(fn func(*http.Request) string) HTTPOption {
	return func(o *httpOptions) { o.scope = fn }
}

// WithFingerprint sets how a request is fingerprinted (default: SHA-256 of
// method, path, query and body). Reusing a key with a different fingerprint
// is rejected with 422.
func WithFingerprint(fn func(r *http.Request, body []byte) string) HTTPOption {
	return func(o *httpOptions) { o.fingerprint = fn }
}

// WithMaxBodyBytes bounds the request body read for fingerprinting (default
// 1 MiB). Larger bodies are rejected with 413.
func WithMaxBodyBytes(n int64) HTTPOption { return func(o *httpOptions) { o.maxBody = n } }

// WithMaxResponseBytes bounds the response kept for replay (default 1 MiB).
// A larger response is streamed to the client and not stored; the key is
// released so the request can be retried.
func WithMaxResponseBytes(n int) HTTPOption { return func(o *httpOptions) { o.maxResponse = n } }

// WithCacheable decides which response statuses are stored and replayed
// (default: everything below 500). Other responses are sent as they are and
// the key is released, so the client can retry.
func WithCacheable(fn func(status int) bool) HTTPOption {
	return func(o *httpOptions) { o.cacheable = fn }
}

// WithFailOpen serves requests without idempotency protection when the store
// is unavailable, instead of answering 503 (the default).
func WithFailOpen() HTTPOption { return func(o *httpOptions) { o.failOpen = true } }

// WithErrorHandler replaces how rejections are written (default: an RFC 9457
// application/problem+json body). status is the suggested HTTP status.
func WithErrorHandler(fn func(w http.ResponseWriter, r *http.Request, status int, err error)) HTTPOption {
	return func(o *httpOptions) { o.errorHandler = fn }
}

// Errors reported to the error handler besides the Keeper's.
var (
	ErrMissingKey   = errors.New("idempotency: missing Idempotency-Key header")
	ErrBodyTooLarge = errors.New("idempotency: request body too large")
)

// errSkip makes Do release the key after the response was written live.
var errSkip = errors.New("idempotency: response not stored")

// Middleware makes HTTP handlers idempotent by request header. For requests
// with an Idempotency-Key:
//
//   - the first request runs the handler; its response is stored and sent;
//   - a retry with the same key and the same request gets the stored response,
//     with the header Idempotent-Replayed: true, without running the handler;
//   - a duplicate arriving while the first is running gets 409 Conflict;
//   - the same key with a different request gets 422 Unprocessable Content;
//   - an invalid key gets 400, and so does a missing key with WithRequired.
//
// Responses with status 5xx are not stored (configurable with WithCacheable),
// so a failed request can be retried with the same key.
func Middleware(k *Keeper, opts ...HTTPOption) func(http.Handler) http.Handler {
	o := httpOptions{
		header:       HeaderKey,
		methods:      []string{http.MethodPost, http.MethodPatch},
		scope:        func(*http.Request) string { return "" },
		fingerprint:  defaultFingerprint,
		maxBody:      1 << 20,
		maxResponse:  1 << 20,
		cacheable:    func(status int) bool { return status < 500 },
		errorHandler: writeProblem,
	}
	for _, opt := range opts {
		opt(&o)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !slices.Contains(o.methods, r.Method) {
				next.ServeHTTP(w, r)
				return
			}
			key := r.Header.Get(o.header)
			if key == "" {
				if o.required {
					o.errorHandler(w, r, http.StatusBadRequest, ErrMissingKey)
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			if err := ValidateKey(key); err != nil {
				o.errorHandler(w, r, http.StatusBadRequest, err)
				return
			}
			body, err := readBody(r, o.maxBody)
			if err != nil {
				o.errorHandler(w, r, http.StatusRequestEntityTooLarge, err)
				return
			}
			storeKey := scopedKey(o.scope(r), key)
			rec := &recorder{w: w, header: http.Header{}, max: o.maxResponse}
			res, err := k.Do(r.Context(), storeKey, o.fingerprint(r, body), func(ctx context.Context) ([]byte, error) {
				r.Body = io.NopCloser(bytes.NewReader(body))
				next.ServeHTTP(rec, r.WithContext(ctx))
				if rec.streaming || !o.cacheable(rec.statusCode()) {
					return nil, errSkip
				}
				return json.Marshal(storedResponse{Status: rec.statusCode(), Header: rec.header, Body: rec.buf.Bytes()})
			})
			o.respond(w, r, next, rec, body, res, err)
		})
	}
}

// respond writes the outcome of Keeper.Do.
func (o *httpOptions) respond(w http.ResponseWriter, r *http.Request, next http.Handler, rec *recorder, body []byte, res Result, err error) {
	switch {
	case err == nil && res.Replayed:
		replay(w, res.Response)
	case err == nil, errors.Is(err, errSkip):
		rec.flush()
	case errors.Is(err, ErrInProgress):
		w.Header().Set("Retry-After", "1")
		o.errorHandler(w, r, http.StatusConflict, err)
	case errors.Is(err, ErrMismatch):
		o.errorHandler(w, r, http.StatusUnprocessableEntity, err)
	case errors.Is(err, ErrUnavailable) && o.failOpen:
		r.Body = io.NopCloser(bytes.NewReader(body))
		next.ServeHTTP(w, r)
	case errors.Is(err, ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		o.errorHandler(w, r, http.StatusServiceUnavailable, err)
	default:
		// The handler's own error never reaches here (it runs inside Do and
		// writes its response); this is a store or encoding failure.
		o.errorHandler(w, r, http.StatusInternalServerError, err)
	}
}

// scopedKey joins scope and key, hashing the result if it would exceed the
// key length limit.
func scopedKey(scope, key string) string {
	if scope == "" {
		return key
	}
	k := scope + ":" + key
	if len(k) > MaxKeyLength || ValidateKey(k) != nil {
		return "sha256:" + Fingerprint([]byte(scope), []byte(key))
	}
	return k
}

func readBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, ErrBodyTooLarge
	}
	return body, nil
}

func defaultFingerprint(r *http.Request, body []byte) string {
	return Fingerprint([]byte(r.Method), []byte(r.URL.Path), []byte(r.URL.RawQuery), body)
}

type storedResponse struct {
	Status int         `json:"status"`
	Header http.Header `json:"header,omitempty"`
	Body   []byte      `json:"body,omitempty"`
}

// skipHeaders are not stored or replayed: hop-by-hop headers and values that
// are recomputed for each response.
var skipHeaders = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Transfer-Encoding": true, "Upgrade": true,
	"Trailer": true, "Date": true, "Content-Length": true,
}

func replay(w http.ResponseWriter, data []byte) {
	var s storedResponse
	if err := json.Unmarshal(data, &s); err != nil || s.Status == 0 {
		writeProblem(w, nil, http.StatusInternalServerError, fmt.Errorf("idempotency: corrupt stored response"))
		return
	}
	for k, v := range s.Header {
		if !skipHeaders[k] {
			w.Header()[k] = v
		}
	}
	w.Header().Set(HeaderReplayed, "true")
	w.WriteHeader(s.Status)
	_, _ = w.Write(s.Body)
}

// recorder buffers the response so it can be stored before it is sent. If the
// response outgrows max, it switches to streaming and is not stored.
type recorder struct {
	w         http.ResponseWriter
	header    http.Header
	status    int
	buf       bytes.Buffer
	max       int
	streaming bool
}

func (r *recorder) Header() http.Header {
	if r.streaming {
		return r.w.Header()
	}
	return r.header
}

func (r *recorder) WriteHeader(status int) {
	if r.status != 0 {
		return
	}
	if status >= 100 && status < 200 && status != http.StatusSwitchingProtocols {
		// Informational (e.g. 103 Early Hints): send it on, don't record it.
		maps.Copy(r.w.Header(), r.header)
		r.w.WriteHeader(status)
		return
	}
	r.status = status
}

func (r *recorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	if r.streaming {
		return r.w.Write(p)
	}
	if r.buf.Len()+len(p) > r.max {
		r.startStreaming()
		return r.w.Write(p)
	}
	return r.buf.Write(p)
}

func (r *recorder) startStreaming() {
	r.writeHead()
	_, _ = r.w.Write(r.buf.Bytes())
	r.buf.Reset()
	r.streaming = true
}

func (r *recorder) writeHead() {
	dst := r.w.Header()
	for k, v := range r.header {
		dst[k] = v
	}
	r.w.WriteHeader(r.statusCode())
}

// flush sends a buffered response (a streaming one is already sent).
func (r *recorder) flush() {
	if r.streaming {
		return
	}
	r.writeHead()
	_, _ = r.w.Write(r.buf.Bytes())
}

// writeProblem writes an RFC 9457 problem details response.
func writeProblem(w http.ResponseWriter, _ *http.Request, status int, err error) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":   "about:blank",
		"title":  http.StatusText(status),
		"status": status,
		"detail": strings.TrimPrefix(err.Error(), "idempotency: "),
	})
}
