package idempotency_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ali127Dev/xinbox/idempotency"
	"github.com/Ali127Dev/xinbox/memstore"
)

// A client that disconnects while the operation still succeeds must not make
// the operation run again: the result is stored with a context that outlives
// the request.
func TestDoStoresResultAfterCallerCancels(t *testing.T) {
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	ctx, cancel := context.WithCancel(context.Background())
	runs := 0
	res, err := k.Do(ctx, "pay-1", "fp", func(context.Context) ([]byte, error) {
		runs++
		cancel() // the client went away; the charge still went through
		return []byte("receipt"), nil
	})
	if err != nil || string(res.Response) != "receipt" {
		t.Fatalf("first = %+v, %v", res, err)
	}
	res, err = k.Do(context.Background(), "pay-1", "fp", func(context.Context) ([]byte, error) {
		runs++
		return []byte("second"), nil
	})
	if err != nil || !res.Replayed || string(res.Response) != "receipt" || runs != 1 {
		t.Fatalf("retry = %+v, %v, runs %d; want a replay", res, err, runs)
	}
}

// Informational responses (103 Early Hints) are sent on and never taken for
// the final status.
func TestMiddlewareInformationalStatus(t *testing.T) {
	k := idempotency.New(memstore.NewIdempotencyStore(), idempotency.WithLogger(quiet))
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Link", "</style.css>; rel=preload")
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "created")
	})
	srv := httptest.NewServer(idempotency.Middleware(k)(h))
	t.Cleanup(srv.Close)
	for i := range 2 {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, strings.NewReader("x"))
		req.Header.Set(idempotency.HeaderKey, "k-103")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusCreated || string(body) != "created" {
			t.Fatalf("request %d = %d %q", i, resp.StatusCode, body)
		}
		if replayed := resp.Header.Get("Idempotent-Replayed") == "true"; replayed != (i == 1) {
			t.Fatalf("request %d replayed=%v", i, replayed)
		}
	}
}
