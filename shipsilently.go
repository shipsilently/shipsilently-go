// Package shipsilently provides a Go client for the ShipSilently feature flag service.
package shipsilently

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const defaultAPIURL = "https://api.shipsilently.com"

// Config holds client configuration.
type Config struct {
	APIKey  string
	APIURL  string       // optional, defaults to https://api.shipsilently.com
	HTTP    *http.Client // optional, defaults to http.DefaultClient
}

// UserContext holds attributes used for flag targeting.
type UserContext map[string]any

// Client is the ShipSilently API client.
type Client struct {
	apiKey string
	apiURL string
	http   *http.Client
}

// New creates a new Client from the given Config.
func New(cfg Config) *Client {
	apiURL := cfg.APIURL
	if apiURL == "" {
		apiURL = defaultAPIURL
	}
	httpClient := cfg.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &Client{apiKey: cfg.APIKey, apiURL: apiURL, http: httpClient}
}

type evaluateRequest struct {
	FlagKey string      `json:"flagKey"`
	Context UserContext `json:"context"`
}

type evaluateResponse struct {
	Value any    `json:"value"`
	Reason string `json:"reason,omitempty"`
}

type evaluateAllRequest struct {
	Context UserContext `json:"context"`
}

type evaluateAllResponse struct {
	Flags map[string]any `json:"flags"`
}

// Evaluate evaluates a single flag for the given user context.
// Returns defaultValue on any error.
func Evaluate[T any](ctx context.Context, c *Client, flagKey string, userCtx UserContext, defaultValue T) (T, error) {
	body, err := json.Marshal(evaluateRequest{FlagKey: flagKey, Context: userCtx})
	if err != nil {
		return defaultValue, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL+"/v1/evaluate", bytes.NewReader(body))
	if err != nil {
		return defaultValue, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return defaultValue, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return defaultValue, fmt.Errorf("shipsilently: eval returned %d", resp.StatusCode)
	}

	var result evaluateResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return defaultValue, err
	}

	// Marshal and unmarshal via JSON to coerce any → T
	raw, err := json.Marshal(result.Value)
	if err != nil {
		return defaultValue, err
	}
	var typed T
	if err := json.Unmarshal(raw, &typed); err != nil {
		return defaultValue, err
	}
	return typed, nil
}

// EvaluateAll returns all flag values for the given user context.
func (c *Client) EvaluateAll(ctx context.Context, userCtx UserContext) (map[string]any, error) {
	body, err := json.Marshal(evaluateAllRequest{Context: userCtx})
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiURL+"/v1/evaluate/batch", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("shipsilently: batch eval returned %d", resp.StatusCode)
	}

	var result evaluateAllResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Flags, nil
}

// StreamHandler is called whenever the flag state changes.
type StreamHandler func(flags map[string]any)

// Stream opens an SSE connection to the flag stream and calls handler on every update.
// It reconnects automatically with exponential backoff.
// Returns a cancel function to stop the stream.
func (c *Client) Stream(ctx context.Context, userCtx UserContext, handler StreamHandler) (cancel context.CancelFunc, err error) {
	streamCtx, cancelFn := context.WithCancel(ctx)

	// Encode context as query params via a POST body sent as a query string isn't standard;
	// we'll send userCtx as a JSON query param.
	ctxJSON, err := json.Marshal(userCtx)
	if err != nil {
		cancelFn()
		return nil, err
	}

	go func() {
		backoff := 1 * time.Second
		for {
			if streamCtx.Err() != nil {
				return
			}
			connectErr := c.connectSSE(streamCtx, ctxJSON, handler)
			if errors.Is(connectErr, context.Canceled) || errors.Is(connectErr, context.DeadlineExceeded) {
				return
			}
			// Reconnect with backoff
			select {
			case <-streamCtx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, 30*time.Second)
			}
		}
	}()

	return cancelFn, nil
}

func (c *Client) connectSSE(ctx context.Context, ctxJSON []byte, handler StreamHandler) error {
	url := fmt.Sprintf("%s/v1/stream?context=%s", c.apiURL, ctxJSON)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.apiKey)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	// Use a client without timeout for SSE
	sseClient := &http.Client{}
	resp, err := sseClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("shipsilently: stream returned %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	var dataLines []string

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scanner.Text()

		switch {
		case strings.HasPrefix(line, "data:"):
			dataLines = append(dataLines, strings.TrimPrefix(line, "data:"))
		case line == "":
			// Blank line = dispatch the event
			if len(dataLines) > 0 {
				payload := strings.Join(dataLines, "\n")
				dataLines = dataLines[:0]
				var flags map[string]any
				if err := json.Unmarshal([]byte(payload), &flags); err == nil {
					handler(flags)
				}
			}
		}
	}

	return scanner.Err()
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
