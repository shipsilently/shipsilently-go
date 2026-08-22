// Package shipsilently provides a Go client for the ShipSilently feature flag service.
package shipsilently

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"time"
)

const defaultAPIURL = "https://api.shipsilently.com"

const (
	defaultBaseDelay        = 1 * time.Second
	defaultMaxDelay         = 60 * time.Second
	defaultHeartbeatTimeout = 90 * time.Second
	defaultPollingInterval  = 30 * time.Second
	// A retrying SDK must not turn one incident into thousands of log lines.
	warnDedupInterval = 60 * time.Second
)

// RetryConfig controls stream reconnection behavior.
type RetryConfig struct {
	// BaseDelay is the backoff base for the first reconnect attempt.
	// Defaults to 1s.
	BaseDelay time.Duration
	// MaxDelay is the backoff ceiling. Defaults to 60s.
	MaxDelay time.Duration
	// HeartbeatTimeout treats the stream as dead after this much silence.
	// The server heartbeats every 30s, so the default (90s) tolerates two
	// missed beats before reconnecting. A connection that survives one
	// heartbeat interval (HeartbeatTimeout/3) is considered healthy and
	// resets the backoff ladder.
	HeartbeatTimeout time.Duration
}

// Config holds client configuration.
type Config struct {
	APIKey string
	APIURL string       // optional, defaults to https://api.shipsilently.com
	HTTP   *http.Client // optional, defaults to a 5s-timeout client

	// Retry controls stream reconnection backoff. Zero values use defaults.
	Retry RetryConfig
	// PollingInterval is the refresh cadence when streaming is plan-gated
	// (HTTP 402). Defaults to 30s.
	PollingInterval time.Duration
	// DisableCache turns off the in-memory last-known-good cache, restoring
	// the legacy behavior where every failed evaluation surfaces its error
	// and the compile-time default.
	DisableCache bool
	// Logger receives connection-state warnings (deduplicated to at most one
	// line per minute per failure class). Defaults to log.Default().
	Logger *log.Logger
}

// UserContext holds attributes used for flag targeting.
type UserContext map[string]any

// Client is the ShipSilently API client.
type Client struct {
	apiKey          string
	apiURL          string
	http            *http.Client
	retry           RetryConfig
	pollingInterval time.Duration
	disableCache    bool
	logger          *log.Logger

	// Last-known-good flag values. Only ever replaced by a successful
	// response — no error, explicitly including 401/403, clears it.
	cacheMu sync.RWMutex
	cache   map[string]any

	warnMu     sync.Mutex
	lastWarnAt map[string]time.Time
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
	retry := cfg.Retry
	if retry.BaseDelay <= 0 {
		retry.BaseDelay = defaultBaseDelay
	}
	if retry.MaxDelay <= 0 {
		retry.MaxDelay = defaultMaxDelay
	}
	if retry.HeartbeatTimeout <= 0 {
		retry.HeartbeatTimeout = defaultHeartbeatTimeout
	}
	polling := cfg.PollingInterval
	if polling <= 0 {
		polling = defaultPollingInterval
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &Client{
		apiKey:          cfg.APIKey,
		apiURL:          apiURL,
		http:            httpClient,
		retry:           retry,
		pollingInterval: polling,
		disableCache:    cfg.DisableCache,
		logger:          logger,
		cache:           make(map[string]any),
		lastWarnAt:      make(map[string]time.Time),
	}
}

// httpStatusError carries the HTTP status of a failed request so callers can
// classify it: 402 = feature gate, 401/403 = auth (retryable — key rotations
// race caches, so auth errors are never treated as permanent), 404 =
// definitive miss, everything else = transient.
type httpStatusError struct{ code int }

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("shipsilently: HTTP %d", e.code)
}

type evaluateRequest struct {
	FlagKey string      `json:"flagKey"`
	Context UserContext `json:"context"`
}

type evaluateResponse struct {
	Value  any    `json:"value"`
	Reason string `json:"reason,omitempty"`
}

type evaluateAllRequest struct {
	Context UserContext `json:"context"`
}

type evaluateAllResponse struct {
	Flags map[string]any `json:"flags"`
}

// Evaluate evaluates a single flag for the given user context.
//
// Single network attempt — this sits on the caller's request path, so it
// never retries. On any failure other than a definitive 404 it serves the
// last-known-good cached value (with a nil error) before falling back to
// defaultValue with the underlying error. That includes 401/403: an auth
// error is never allowed to degrade a value the SDK already holds.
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
		return staleOr(c, flagKey, defaultValue, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		statusErr := &httpStatusError{code: resp.StatusCode}
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			c.warnDeduped("auth:evaluate", fmt.Sprintf(
				"shipsilently: authentication failed (%d) for flag %q — serving last-known-good values; check your API key if this persists",
				resp.StatusCode, flagKey,
			))
		}
		if resp.StatusCode == http.StatusNotFound {
			// Definitive answer: the flag doesn't exist. Don't serve stale.
			return defaultValue, statusErr
		}
		return staleOr(c, flagKey, defaultValue, statusErr)
	}

	var result evaluateResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return staleOr(c, flagKey, defaultValue, err)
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
	c.cacheSet(flagKey, result.Value)
	return typed, nil
}

// staleOr returns the cached last-known-good value for flagKey with a nil
// error, or defaultValue with the underlying cause when nothing is cached
// (or the cache is disabled).
func staleOr[T any](c *Client, flagKey string, defaultValue T, cause error) (T, error) {
	if v, ok := c.cacheGet(flagKey); ok {
		if raw, err := json.Marshal(v); err == nil {
			var typed T
			if err := json.Unmarshal(raw, &typed); err == nil {
				return typed, nil
			}
		}
	}
	return defaultValue, cause
}

// EvaluateAll returns all flag values for the given user context.
//
// The local cache is only ever replaced by a successful response. On any
// failure — network, 5xx, and explicitly 401/403 — the last-known-good flag
// map is returned with a nil error, so callers never regress to empty flag
// state because the control plane had a bad moment. When nothing has been
// cached yet (or DisableCache is set), the error is surfaced as before.
func (c *Client) EvaluateAll(ctx context.Context, userCtx UserContext) (map[string]any, error) {
	flags, err := c.fetchAll(ctx, userCtx)
	if err == nil {
		return flags, nil
	}

	var statusErr *httpStatusError
	if errors.As(err, &statusErr) && (statusErr.code == http.StatusUnauthorized || statusErr.code == http.StatusForbidden) {
		c.warnDeduped("auth:batch", fmt.Sprintf(
			"shipsilently: authentication failed (%d) for batch evaluation — serving last-known-good values; check your API key if this persists",
			statusErr.code,
		))
	}

	if cached, ok := c.cacheSnapshot(); ok {
		return cached, nil
	}
	return nil, err
}

// fetchAll performs the batch evaluation request and replaces the cache on
// success. Unlike EvaluateAll it never falls back to the cache, so internal
// callers (the stream/poll loops) can tell a real refresh from a stale one.
func (c *Client) fetchAll(ctx context.Context, userCtx UserContext) (map[string]any, error) {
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
		return nil, &httpStatusError{code: resp.StatusCode}
	}

	var result evaluateAllResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	c.cacheReplace(result.Flags)
	return result.Flags, nil
}

// StreamHandler is called whenever the flag state changes.
type StreamHandler func(flags map[string]any)

// Stream opens an SSE connection to the flag stream and calls handler with
// the full flag map on connect and on every update.
//
// The subscription has no terminal failure state. On any stream error —
// including auth errors (401/403), which can be transient (key rotation
// races, control-plane incidents) — it reconnects with full-jitter
// exponential backoff, forever, and never requires an application restart.
// The backoff ladder resets once a connection has stayed healthy for one
// heartbeat interval. A 402 (streaming not in plan) switches to polling
// /v1/evaluate/batch every PollingInterval instead — a feature gate, not a
// failure. A heartbeat watchdog forces a reconnect when the stream has been
// silent past Retry.HeartbeatTimeout.
//
// Returns a cancel function to stop the stream.
func (c *Client) Stream(ctx context.Context, userCtx UserContext, handler StreamHandler) (cancel context.CancelFunc, err error) {
	streamCtx, cancelFn := context.WithCancel(ctx)

	ctxJSON, err := json.Marshal(userCtx)
	if err != nil {
		cancelFn()
		return nil, err
	}

	go func() {
		attempt := 0
		hadFailure := false
		healthyAfter := c.retry.HeartbeatTimeout / 3
		for {
			if streamCtx.Err() != nil {
				return
			}
			start := time.Now()
			connectErr := c.connectSSE(streamCtx, ctxJSON, userCtx, handler, func() {
				if hadFailure {
					// Deduped like the warnings so a flapping connection doesn't
					// log one recovery line per reconnect.
					c.warnDeduped("stream:recovered", "shipsilently: stream connection recovered")
					hadFailure = false
				}
			})
			if streamCtx.Err() != nil || errors.Is(connectErr, context.Canceled) || errors.Is(connectErr, context.DeadlineExceeded) {
				return
			}
			hadFailure = true

			var statusErr *httpStatusError
			if errors.As(connectErr, &statusErr) {
				switch statusErr.code {
				case http.StatusPaymentRequired:
					// Streaming isn't in this plan — a feature gate, not an
					// outage. Poll; don't retry SSE against a door that's
					// closed on purpose.
					c.pollLoop(streamCtx, userCtx, handler)
					return
				case http.StatusUnauthorized, http.StatusForbidden:
					c.warnDeduped("auth:stream", fmt.Sprintf(
						"shipsilently: stream auth failed (%d) — retrying with backoff; auth errors can be transient (key rotation, control-plane incidents) and are never treated as fatal; check your API key if this persists",
						statusErr.code,
					))
				}
			}

			attempt = resetAttempt(attempt, time.Since(start), healthyAfter)
			delay := nextBackoff(attempt, c.retry.BaseDelay, c.retry.MaxDelay, rand.Int64N)
			attempt++

			// Poll while waiting out the backoff so flag data stays fresh during
			// the reconnect instead of going stale until SSE comes back.
			if !c.pollDuringBackoff(streamCtx, delay, userCtx, handler) {
				return
			}
		}
	}()

	return cancelFn, nil
}

// pollDuringBackoff refreshes flags while waiting out `delay`: once immediately
// (so data is fresh at the start of each reconnect wait) and then on the
// polling interval for longer waits. Returns false if the context was
// cancelled during the wait, signalling the caller to stop.
func (c *Client) pollDuringBackoff(ctx context.Context, delay time.Duration, userCtx UserContext, handler StreamHandler) bool {
	if flags, err := c.fetchAll(ctx, userCtx); err == nil {
		handler(flags)
	}
	done := time.NewTimer(delay)
	defer done.Stop()
	ticker := time.NewTicker(c.pollingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-done.C:
			return true
		case <-ticker.C:
			if flags, err := c.fetchAll(ctx, userCtx); err == nil {
				handler(flags)
			}
		}
	}
}

// pollLoop refreshes flags on a fixed interval. Terminal mode for plan-gated
// streaming; data stays fresh, the handler fires on every successful refresh.
func (c *Client) pollLoop(ctx context.Context, userCtx UserContext, handler StreamHandler) {
	if flags, err := c.fetchAll(ctx, userCtx); err == nil {
		handler(flags)
	}
	ticker := time.NewTicker(c.pollingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if flags, err := c.fetchAll(ctx, userCtx); err == nil {
				handler(flags)
			}
		}
	}
}

func (c *Client) connectSSE(ctx context.Context, ctxJSON []byte, userCtx UserContext, handler StreamHandler, onConnected func()) error {
	// The context JSON must be URL-encoded: raw JSON in the query string breaks
	// on spaces, `&`, `#`, or non-ASCII attribute values.
	streamURL := fmt.Sprintf("%s/v1/stream?context=%s", c.apiURL, neturl.QueryEscape(string(ctxJSON)))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.apiKey)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	// SSE needs a client without the overall request timeout, but must keep the
	// configured client's Transport (proxy, custom CA pool, mTLS) and cookie
	// jar — a bare &http.Client{} silently broke streaming for anyone who set
	// Config.HTTP for their network environment.
	sseClient := &http.Client{
		Transport:     c.http.Transport,
		CheckRedirect: c.http.CheckRedirect,
		Jar:           c.http.Jar,
	}
	resp, err := sseClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return &httpStatusError{code: resp.StatusCode}
	}
	onConnected()

	// Watchdog: the server heartbeats every 30s, so silence past the timeout
	// means the socket died without an error (e.g. dropped by a middlebox).
	// Closing the body forces the scanner out into the normal reconnect path.
	watchdog := time.AfterFunc(c.retry.HeartbeatTimeout, func() {
		c.warnDeduped("stream:stale", "shipsilently: stream silent past heartbeat timeout — reconnecting")
		resp.Body.Close()
	})
	defer watchdog.Stop()

	scanner := bufio.NewScanner(resp.Body)
	var eventName string
	var dataLines []string

	dispatch := func() {
		name := eventName
		eventName = ""
		dataLines = dataLines[:0]
		switch name {
		case "connected", "flags.updated":
			// Event payloads carry only identifiers ({connectionId}/{envId}),
			// not flag values — fetch the actual flag state.
			if flags, err := c.fetchAll(ctx, userCtx); err == nil {
				handler(flags)
			}
		case "heartbeat":
			// Liveness signal only — resets the watchdog, never reaches the
			// handler.
		default:
			// Unknown events: ignore rather than feeding raw payloads to the
			// handler.
		}
	}

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		watchdog.Reset(c.retry.HeartbeatTimeout)
		line := scanner.Text()

		switch {
		case strings.HasPrefix(line, "event:"):
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			dataLines = append(dataLines, strings.TrimPrefix(line, "data:"))
		case line == "":
			// Blank line = dispatch the event
			dispatch()
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	return scanner.Err()
}

// nextBackoff computes a full-jitter exponential backoff delay:
// a random duration in [0, min(max, base·2^attempt)]. Jitter spreads a
// fleet's reconnects out so recovery doesn't become a thundering herd.
// intn is the random source (rand.Int64N in production).
func nextBackoff(attempt int, base, max time.Duration, intn func(n int64) int64) time.Duration {
	ceiling := max
	// Only compute base<<shift when it provably can't overflow int64: if
	// base <= max>>shift then base<<shift <= max <= MaxInt64. Otherwise the
	// ceiling is capped at max anyway, so there's no reason to shift at all.
	if base > 0 && attempt >= 0 {
		shift := uint(min(attempt, 62))
		if base <= max>>shift {
			ceiling = base << shift
		}
	}
	return time.Duration(intn(int64(ceiling) + 1))
}

// resetAttempt returns 0 when the last connection stayed up long enough to
// count as healthy, otherwise the attempt counter unchanged. Resetting on
// connect alone would let a server that accepts and immediately drops
// connections get hammered at the base delay forever.
func resetAttempt(attempt int, connDuration, healthyAfter time.Duration) int {
	if connDuration >= healthyAfter {
		return 0
	}
	return attempt
}

func (c *Client) cacheGet(flagKey string) (any, bool) {
	if c.disableCache {
		return nil, false
	}
	c.cacheMu.RLock()
	defer c.cacheMu.RUnlock()
	v, ok := c.cache[flagKey]
	return v, ok
}

func (c *Client) cacheSet(flagKey string, value any) {
	if c.disableCache {
		return
	}
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	c.cache[flagKey] = value
}

func (c *Client) cacheReplace(flags map[string]any) {
	if c.disableCache {
		return
	}
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	c.cache = make(map[string]any, len(flags))
	for k, v := range flags {
		c.cache[k] = v
	}
}

func (c *Client) cacheSnapshot() (map[string]any, bool) {
	if c.disableCache {
		return nil, false
	}
	c.cacheMu.RLock()
	defer c.cacheMu.RUnlock()
	if len(c.cache) == 0 {
		return nil, false
	}
	out := make(map[string]any, len(c.cache))
	for k, v := range c.cache {
		out[k] = v
	}
	return out, true
}

// warnDeduped logs at most once per warnDedupInterval per key. State
// transitions get one line; steady-state failure repeats at most once a
// minute instead of once per retry.
func (c *Client) warnDeduped(key, msg string) {
	c.warnMu.Lock()
	defer c.warnMu.Unlock()
	if t, ok := c.lastWarnAt[key]; ok && time.Since(t) < warnDedupInterval {
		return
	}
	c.lastWarnAt[key] = time.Now()
	c.logger.Println(msg)
}
