# shipsilently-go

Go SDK for the [ShipSilently](https://shipsilently.com) feature flag service. See the [Go SDK docs](https://www.shipsilently.com/docs/go/) for the full guide.

## Installation

```bash
go get github.com/shipsilently/shipsilently-go
```

## Usage

```go
package main

import (
    "context"
    "fmt"
    "log"

    shipsilently "github.com/shipsilently/shipsilently-go"
)

func main() {
    client := shipsilently.New(shipsilently.Config{
        APIKey: "sk_live_...",
        // APIURL defaults to https://api.shipsilently.com
    })

    ctx := context.Background()
    userCtx := shipsilently.UserContext{
        "userId":  "user_123",
        "email":   "alice@example.com",
        "plan":    "pro",
        "country": "US",
    }

    // Evaluate a single boolean flag
    enabled, err := shipsilently.Evaluate[bool](ctx, client, "new-checkout", userCtx, false)
    if err != nil {
        log.Printf("flag eval error: %v", err)
    }
    fmt.Println("new-checkout enabled:", enabled)

    // Evaluate a string variant flag
    variant, err := shipsilently.Evaluate[string](ctx, client, "checkout-variant", userCtx, "control")
    if err != nil {
        log.Printf("flag eval error: %v", err)
    }
    fmt.Println("checkout variant:", variant)

    // Evaluate all flags in one batch call
    flags, err := client.EvaluateAll(ctx, userCtx)
    if err != nil {
        log.Printf("batch eval error: %v", err)
    }
    fmt.Println("all flags:", flags)

    // SSE streaming — called on every flag update, auto-reconnects
    cancel, err := client.Stream(ctx, userCtx, func(flags map[string]any) {
        fmt.Println("flags updated:", flags)
    })
    if err != nil {
        log.Fatalf("stream error: %v", err)
    }
    defer cancel()

    // ... your application logic ...
}
```

## API

### `shipsilently.New(cfg Config) *Client`

Creates a new client. `APIKey` is required. `APIURL` and `HTTP` are optional.

### `shipsilently.Evaluate[T](ctx, client, flagKey, userCtx, defaultValue) (T, error)`

Evaluates a single flag. Returns `defaultValue` on error. Supports any JSON-marshalable type `T` (bool, string, int, float64, struct, etc.).

### `(*Client).EvaluateAll(ctx, userCtx) (map[string]any, error)`

Evaluates all flags for the user context in a single batch request.

### `(*Client).Stream(ctx, userCtx, handler) (cancel func(), error)`

Opens an SSE connection. `handler` is called with the full flag map on connect and on every update. Call `cancel()` to stop.

## Resilience

The SDK is designed so that **no failure ever requires an application restart to recover**:

- **No terminal states.** On any stream failure the SDK polls to keep data fresh *while* reconnecting with full-jitter exponential backoff (base 1s, cap 60s), forever. The backoff ladder resets once a connection stays healthy for one heartbeat interval.
- **Auth errors are retryable.** A 401/403 gets the same backoff as a network error — key rotations race server-side caches, so a valid key can be rejected transiently and the SDK cannot distinguish that from revocation. If the key really is revoked, the cost is one small request a minute; if it isn't, your fleet self-heals with zero intervention.
- **Last-known-good cache.** `Evaluate`/`EvaluateAll` serve the most recent successful values (with a `nil` error) when a request fails, including on 401. Only a successful response ever replaces the cache; a definitive 404 returns your default. Opt out with `Config.DisableCache`.
- **Heartbeat watchdog.** The server sends a heartbeat every 30s; if the stream is silent past `Retry.HeartbeatTimeout` (default 90s), the SDK treats the connection as dead and reconnects — silent middlebox drops don't strand you on a stale stream.
- **Feature gates aren't outages.** A 402 (streaming requires Pro) switches to polling every `PollingInterval` (default 30s) instead of hammering a door that's closed on purpose.
- **Quiet logs.** Warnings are deduplicated to at most one line per minute per failure class via `Config.Logger`, with a single line on recovery.

Tuning:

```go
client := shipsilently.New(shipsilently.Config{
    APIKey: "sk_live_...",
    Retry: shipsilently.RetryConfig{
        BaseDelay:        time.Second,      // first-attempt backoff base
        MaxDelay:         60 * time.Second, // backoff ceiling
        HeartbeatTimeout: 90 * time.Second, // silence → reconnect
    },
    PollingInterval: 30 * time.Second, // refresh cadence when plan-gated
})
```

## UserContext

`UserContext` is `map[string]any`. Supported attributes depend on your flag targeting rules. Common fields:

| Field | Type | Purpose |
|-------|------|---------|
| `userId` | string | Per-user percentage rollouts |
| `email` | string | Email-based targeting |
| `plan` | string | Plan-based targeting |
| `country` | string | Geo targeting |
| anything | any | Custom attributes |
