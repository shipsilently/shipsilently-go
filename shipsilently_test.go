package shipsilently_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	shipsilently "github.com/shipsilently/shipsilently-go"
)

func newTestClient(server *httptest.Server) *shipsilently.Client {
	return shipsilently.New(shipsilently.Config{
		APIKey: "test-key",
		APIURL: server.URL,
		HTTP:   server.Client(),
	})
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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/stream" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		// Send one SSE event then close
		flags := map[string]any{"my-flag": true}
		data, _ := json.Marshal(flags)
		w.(http.Flusher).Flush()
		w.Write([]byte("data: " + string(data) + "\n\n"))
		w.(http.Flusher).Flush()
	}))
	defer srv.Close()

	c := newTestClient(srv)
	received := make(chan map[string]any, 1)
	ctx, cancel := context.WithCancel(context.Background())

	_, err := c.Stream(ctx, nil, func(flags map[string]any) {
		received <- flags
		cancel()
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
		if ctx.Err() == context.DeadlineExceeded {
			t.Fatal("timed out waiting for SSE event")
		}
	}
}
