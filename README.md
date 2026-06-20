# shipsilently-go

Go SDK for the [ShipSilently](https://shipsilently.com) feature flag service.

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

Opens an SSE connection. `handler` is called with the full flag map on every update. Reconnects automatically with exponential backoff (up to 30s). Call `cancel()` to stop.

## UserContext

`UserContext` is `map[string]any`. Supported attributes depend on your flag targeting rules. Common fields:

| Field | Type | Purpose |
|-------|------|---------|
| `userId` | string | Per-user percentage rollouts |
| `email` | string | Email-based targeting |
| `plan` | string | Plan-based targeting |
| `country` | string | Geo targeting |
| anything | any | Custom attributes |
