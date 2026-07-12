package shipsilently_test

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	shipsilently "github.com/shipsilently/shipsilently-go"
)

func newTestClient(server *httptest.Server) *shipsilently.Client {
	return shipsilently.New(shipsilently.Config{
		APIKey: "test-key",
		APIURL: server.URL,
		HTTP:   server.Client(),
		Logger: log.New(io.Discard, "", 0),
	})
}

// fastRetry keeps reconnect tests snappy.
var fastRetry = shipsilently.RetryConfig{
	BaseDelay:        5 * time.Millisecond,
	MaxDelay:         20 * time.Millisecond,
	HeartbeatTimeout: 300 * time.Millisecond,
}

func newFastClient(server *httptest.Server, cfg shipsilently.Config) *shipsilently.Client {
	cfg.APIKey = "test-key"
	cfg.APIURL = server.URL
	cfg.HTTP = server.Client()
	if cfg.Retry == (shipsilently.RetryConfig{}) {
		cfg.Retry = fastRetry
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	return shipsilently.New(cfg)
}

// serveSSE writes SSE headers and flushes the given frames.
func serveSSE(w http.ResponseWriter, frames ...string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	f := w.(http.Flusher)
	f.Flush()
	for _, frame := range frames {
		w.Write([]byte(frame))
		f.Flush()
	}
}

func batchHandler(flags map[string]any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"flags": flags})
	}
}

func TestEvaluate_bool(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/evaluate" || r.Method != http.MethodPost {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.Header.Get("X-API-Key") != "test-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"value": true, "reason": "RULE_MATCH"})
	}))
	defer srv.Close()

	c := newTestClient(srv)
	val, err := shipsilently.Evaluate[bool](context.Background(), c, "new-checkout", nil, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !val {
		t.Errorf("expected true, got false")
	}
}

func TestEvaluate_string(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"value": "variant-b"})
	}))
	defer srv.Close()

	c := newTestClient(srv)
	val, err := shipsilently.Evaluate[string](context.Background(), c, "checkout-variant", nil, "control")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "variant-b" {
		t.Errorf("expected variant-b, got %q", val)
	}
}

func TestEvaluate_returnsDefaultOnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer srv.Close()

	c := newTestClient(srv)
	val, err := shipsilently.Evaluate[bool](context.Background(), c, "flag", nil, true)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !val {
		t.Errorf("expected defaultValue true, got false")
	}
}

func TestEvaluateAll(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/evaluate/batch" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"flags": map[string]any{
				"feature-a": true,
				"feature-b": "variant-x",
			},
		})
	}))
	defer srv.Close()

	c := newTestClient(srv)
	flags, err := c.EvaluateAll(context.Background(), shipsilently.UserContext{"userId": "u1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if flags["feature-a"] != true {
		t.Errorf("expected feature-a=true")
	}
	if flags["feature-b"] != "variant-x" {
		t.Errorf("expected feature-b=variant-x")
	}
}

func TestEvaluateAll_returnsErrorOnNonOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := newTestClient(srv)
	flags, err := c.EvaluateAll(context.Background(), nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if flags != nil {
		t.Errorf("expected nil flags on error")
	}
}

func TestStream_receivesUpdate(t *testing.T) {
	// The server signals changes with `event: flags.updated` carrying only
	// {envId}; the SDK fetches the actual flag state from the batch endpoint.
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate/batch", batchHandler(map[string]any{"my-flag": true}))
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		serveSSE(w, "event: flags.updated\ndata: {\"envId\":\"env_1\"}\n\n")
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{})
	received := make(chan map[string]any, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := c.Stream(ctx, nil, func(flags map[string]any) {
		select {
		case received <- flags:
		default:
		}
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case flags := <-received:
		if flags["my-flag"] != true {
			t.Errorf("expected my-flag=true")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for SSE-driven update")
	}
}

func TestStream_recoversAfterTransient401(t *testing.T) {
	// The incident shape: the control plane rejects valid credentials
	// transiently. The SDK must reconnect through the 401s with backoff and
	// recover without a restart — 401 is never a terminal state.
	var streamHits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate/batch", batchHandler(map[string]any{"kill-switch": "on"}))
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		if streamHits.Add(1) <= 2 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		serveSSE(w, "event: connected\ndata: {\"connectionId\":\"c1\"}\n\n")
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{})
	received := make(chan map[string]any, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := c.Stream(ctx, nil, func(flags map[string]any) {
		select {
		case received <- flags:
		default:
		}
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The stream must retry through both 401s and re-establish SSE — proving
	// 401 is never terminal. (Flag data also stays fresh via poll-while-
	// reconnecting, but here we assert the SSE reconnection specifically.)
	deadline := time.Now().Add(1500 * time.Millisecond)
	for streamHits.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits := streamHits.Load(); hits < 3 {
		t.Fatalf("stream did not retry through the 401s and reconnect (attempts=%d)", hits)
	}

	select {
	case flags := <-received:
		if flags["kill-switch"] != "on" {
			t.Errorf("expected kill-switch=on, got %v", flags)
		}
	case <-ctx.Done():
		t.Fatal("no flag value was ever delivered")
	}
}

func TestStream_402SwitchesToPollingOnly(t *testing.T) {
	// 402 is a feature gate, not an outage: the SDK polls the batch endpoint
	// and never retries SSE against a door that's closed on purpose.
	var streamHits, batchHits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate/batch", func(w http.ResponseWriter, r *http.Request) {
		batchHits.Add(1)
		json.NewEncoder(w).Encode(map[string]any{"flags": map[string]any{"polled": true}})
	})
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		streamHits.Add(1)
		http.Error(w, `{"error":"streaming_not_available"}`, http.StatusPaymentRequired)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{PollingInterval: 10 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	updates := make(chan struct{}, 16)
	if _, err := c.Stream(ctx, nil, func(map[string]any) { updates <- struct{}{} }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Wait for at least two poll refreshes.
	for i := 0; i < 2; i++ {
		select {
		case <-updates:
		case <-ctx.Done():
			t.Fatal("polling mode never delivered updates")
		}
	}
	if hits := streamHits.Load(); hits != 1 {
		t.Errorf("expected exactly 1 stream attempt against a 402 gate, got %d", hits)
	}
	if batchHits.Load() < 2 {
		t.Errorf("expected polling to keep refreshing, got %d batch calls", batchHits.Load())
	}
}

func TestStream_heartbeatNeverReachesHandler(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate/batch", batchHandler(map[string]any{"my-flag": true}))
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		serveSSE(w,
			"event: connected\ndata: {\"connectionId\":\"c1\"}\n\n",
			"event: heartbeat\ndata: {\"t\":1}\n\n",
			"event: heartbeat\ndata: {\"t\":2}\n\n",
			"event: flags.updated\ndata: {\"envId\":\"env_1\"}\n\n",
		)
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var calls atomic.Int32
	done := make(chan struct{}, 8)
	if _, err := c.Stream(ctx, nil, func(map[string]any) {
		calls.Add(1)
		done <- struct{}{}
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// connected + flags.updated each refresh → exactly 2 handler calls; the
	// two heartbeats must produce none.
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("timed out waiting for handler calls")
		}
	}
	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 2 {
		t.Errorf("expected exactly 2 handler calls (connected + flags.updated), got %d", got)
	}
}

func TestStream_watchdogReconnectsSilentStream(t *testing.T) {
	// A connection that goes quiet without erroring (dropped by a middlebox)
	// must be detected via missed heartbeats and replaced.
	var streamHits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate/batch", batchHandler(map[string]any{"my-flag": true}))
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		streamHits.Add(1)
		serveSSE(w, "event: connected\ndata: {\"connectionId\":\"c1\"}\n\n")
		// ...then total silence: no heartbeats, no close.
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{
		Retry: shipsilently.RetryConfig{
			BaseDelay:        5 * time.Millisecond,
			MaxDelay:         10 * time.Millisecond,
			HeartbeatTimeout: 80 * time.Millisecond,
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := c.Stream(ctx, nil, func(map[string]any) {}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	deadline := time.Now().Add(1 * time.Second)
	for streamHits.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits := streamHits.Load(); hits < 2 {
		t.Errorf("watchdog never forced a reconnect of the silent stream (hits=%d)", hits)
	}
}

func TestEvaluateAll_servesCachedOnFailure(t *testing.T) {
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"flags": map[string]any{"kill-switch": "on"},
		})
	}))
	defer srv.Close()

	c := newTestClient(srv)
	if _, err := c.EvaluateAll(context.Background(), nil); err != nil {
		t.Fatalf("unexpected error hydrating cache: %v", err)
	}

	// Auth failure must not clear or bypass the last-known-good cache.
	fail.Store(true)
	flags, err := c.EvaluateAll(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected cached flags with nil error, got %v", err)
	}
	if flags["kill-switch"] != "on" {
		t.Errorf("expected cached kill-switch=on, got %v", flags)
	}
}

func TestEvaluate_servesCachedOnFailure(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s := status.Load(); s != http.StatusOK {
			http.Error(w, "error", int(s))
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"value": "blue"})
	}))
	defer srv.Close()

	c := newTestClient(srv)
	if _, err := shipsilently.Evaluate[string](context.Background(), c, "color", nil, "red"); err != nil {
		t.Fatalf("unexpected error hydrating cache: %v", err)
	}

	// 500 and 401 serve last-known-good with nil error.
	for _, s := range []int32{http.StatusInternalServerError, http.StatusUnauthorized} {
		status.Store(s)
		val, err := shipsilently.Evaluate[string](context.Background(), c, "color", nil, "red")
		if err != nil {
			t.Fatalf("status %d: expected cached value with nil error, got %v", s, err)
		}
		if val != "blue" {
			t.Errorf("status %d: expected cached blue, got %q", s, val)
		}
	}

	// 404 is a definitive answer — default + error, never stale.
	status.Store(http.StatusNotFound)
	val, err := shipsilently.Evaluate[string](context.Background(), c, "color", nil, "red")
	if err == nil {
		t.Fatal("expected an error on 404")
	}
	if val != "red" {
		t.Errorf("expected defaultValue red on 404, got %q", val)
	}
}

func TestConcurrentEvaluateDuringStream(t *testing.T) {
	// Exercise the RWMutex: many Evaluate/EvaluateAll callers read the cache
	// while the stream goroutine writes it, so `go test -race` has a real
	// concurrent reader+writer on `cache` to inspect.
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/evaluate", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"value": "on"})
	})
	mux.HandleFunc("/v1/evaluate/batch", batchHandler(map[string]any{"kill-switch": "on"}))
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		serveSSE(w,
			"event: connected\ndata: {\"connectionId\":\"c1\"}\n\n",
			"event: flags.updated\ndata: {\"envId\":\"env_1\"}\n\n",
		)
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := newFastClient(srv, shipsilently.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := c.Stream(ctx, nil, func(map[string]any) {}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) {
				shipsilently.Evaluate[string](ctx, c, "kill-switch", nil, "off")
				c.EvaluateAll(ctx, nil)
			}
		}()
	}
	wg.Wait()
}

func TestEvaluate_disableCacheRestoresLegacyBehavior(t *testing.T) {
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "error", http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"value": "blue"})
	}))
	defer srv.Close()

	c := shipsilently.New(shipsilently.Config{
		APIKey:       "test-key",
		APIURL:       srv.URL,
		HTTP:         srv.Client(),
		DisableCache: true,
		Logger:       log.New(io.Discard, "", 0),
	})
	if _, err := shipsilently.Evaluate[string](context.Background(), c, "color", nil, "red"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	fail.Store(true)
	val, err := shipsilently.Evaluate[string](context.Background(), c, "color", nil, "red")
	if err == nil {
		t.Fatal("expected an error with the cache disabled")
	}
	if val != "red" {
		t.Errorf("expected defaultValue red, got %q", val)
	}
}
