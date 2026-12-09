package idempotency_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/memstore"
)

func server(t *testing.T, opts ...idempotency.HTTPOption) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	status := &atomic.Int32{}
	status.Store(http.StatusCreated)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Charge", "ch_"+strconv.Itoa(int(n)))
		w.WriteHeader(int(status.Load()))
		_ = json.NewEncoder(w).Encode(map[string]any{"charge": n, "echo": string(body)})
	})
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	srv := httptest.NewServer(idempotency.Middleware(k, opts...)(h))
	t.Cleanup(srv.Close)
	return srv, &calls, status
}

// result is a response with its body already read and closed.
type result struct {
	StatusCode int
	Header     http.Header
}

func do(t *testing.T, method, url, key, body string) (result, string) {
	t.Helper()
	req, _ := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	if key != "" {
		req.Header.Set(idempotency.HeaderKey, key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return result{resp.StatusCode, resp.Header}, string(b)
}

func TestMiddlewareReplays(t *testing.T) {
	srv, calls, _ := server(t)
	first, body1 := do(t, http.MethodPost, srv.URL+"/charges", "abc", `{"amount":10}`)
	second, body2 := do(t, http.MethodPost, srv.URL+"/charges", "abc", `{"amount":10}`)
	if first.StatusCode != http.StatusCreated || second.StatusCode != http.StatusCreated || body1 != body2 {
		t.Fatalf("first %d %s / second %d %s", first.StatusCode, body1, second.StatusCode, body2)
	}
	if calls.Load() != 1 || second.Header.Get(idempotency.HeaderReplayed) != "true" ||
		first.Header.Get(idempotency.HeaderReplayed) != "" || second.Header.Get("X-Charge") != "ch_1" {
		t.Fatalf("calls=%d headers=%v", calls.Load(), second.Header)
	}
	if !strings.Contains(body1, `\"amount\":10`) {
		t.Fatalf("handler did not see the request body: %s", body1)
	}
	resp, body := do(t, http.MethodPost, srv.URL+"/charges", "abc", `{"amount":99}`)
	if resp.StatusCode != http.StatusUnprocessableEntity || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("reused key = %d %s", resp.StatusCode, body)
	}
}

func TestMiddlewarePassThroughAndValidation(t *testing.T) {
	srv, calls, _ := server(t)
	do(t, http.MethodPost, srv.URL, "", "x")
	do(t, http.MethodGet, srv.URL, "abc", "")
	do(t, http.MethodGet, srv.URL, "abc", "")
	if calls.Load() != 3 {
		t.Fatalf("calls=%d: requests without a key or with a safe method must pass through", calls.Load())
	}
	if resp, _ := do(t, http.MethodPost, srv.URL, strings.Repeat("k", 300), "x"); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid key = %d", resp.StatusCode)
	}

	required, _, _ := server(t, idempotency.WithRequired(), idempotency.WithMaxBodyBytes(4))
	if resp, _ := do(t, http.MethodPost, required.URL, "", "x"); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing key = %d", resp.StatusCode)
	}
	if resp, _ := do(t, http.MethodPost, required.URL, "k", "too large"); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("large body = %d", resp.StatusCode)
	}
}

func TestMiddlewareDoesNotStoreServerErrors(t *testing.T) {
	srv, calls, status := server(t)
	status.Store(http.StatusServiceUnavailable)
	if resp, _ := do(t, http.MethodPost, srv.URL, "k", "x"); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatal(resp.StatusCode)
	}
	status.Store(http.StatusOK)
	resp, _ := do(t, http.MethodPost, srv.URL, "k", "x")
	if resp.StatusCode != http.StatusOK || calls.Load() != 2 || resp.Header.Get(idempotency.HeaderReplayed) != "" {
		t.Fatalf("retry after 503 = %d calls=%d", resp.StatusCode, calls.Load())
	}
}

func TestMiddlewareScopesKeys(t *testing.T) {
	srv, calls, _ := server(t, idempotency.WithScope(func(r *http.Request) string { return r.Header.Get("X-User") }))
	for _, user := range []string{"alice", "bob"} {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, strings.NewReader("x"))
		req.Header.Set(idempotency.HeaderKey, "same-key")
		req.Header.Set("X-User", user)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.Header.Get(idempotency.HeaderReplayed) != "" {
			t.Fatalf("%s got another user's response", user)
		}
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

func TestMiddlewareStreamsLargeResponses(t *testing.T) {
	big := strings.Repeat("x", 100)
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	var calls atomic.Int32
	srv := httptest.NewServer(idempotency.Middleware(k, idempotency.WithMaxResponseBytes(10))(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			_, _ = io.WriteString(w, big)
		})))
	defer srv.Close()
	for range 2 {
		if _, body := do(t, http.MethodPost, srv.URL, "k", ""); body != big {
			t.Fatalf("body %q", body)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("an unstored response must leave the key retryable: calls=%d", calls.Load())
	}
}
