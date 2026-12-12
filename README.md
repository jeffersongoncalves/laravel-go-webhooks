# Laravel Go Webhooks

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-go-webhooks?style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-webhooks/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-go-webhooks/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-webhooks/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-go-webhooks?style=flat-square)](LICENSE.md)

Outgoing webhooks for a [Laravel for Go](https://go.laravel.com) app: endpoints stored in a `webhooks` table, each listening to `created`, `updated` and `deleted` events of one model or of every model, HMAC-signed JSON calls on the queue with retries, and a delivery log.

Go take on [jeffersongoncalves/laravel-webhooks](https://github.com/jeffersongoncalves/laravel-webhooks). Its own signed delivery replaces spatie/laravel-webhook-server and keeps its `Signature` header. The tables are the PHP package's. Go has no model events, so the app calls `Dispatch` after it creates, updates or deletes a model.

> Laravel for Go is in beta (0.x). This module follows it and may break with it until 1.0.

## Installation

```bash
go get github.com/jeffersongoncalves/laravel-go-webhooks
```

```go
import "github.com/jeffersongoncalves/laravel-go-webhooks"

laravel.Options{
	Packages: []laravel.Package{webhooks.New()},
}
```

The package registers the `webhooks` and `webhook_logs` migration and the `webhooks.call` job. Run `laravel migrate` and a queue worker.

| Env | Default | |
|---|---|---|
| `WEBHOOKS_ENABLED` | `true` | off = `Dispatch` sends nothing |
| `WEBHOOKS_QUEUE` | `true` | off = `Dispatch` sends inline, one attempt |
| `WEBHOOKS_LOGGING_ENABLED` | `true` | store every attempt in `webhook_logs` |
| `WEBHOOKS_QUEUE_CONNECTION`, `WEBHOOKS_QUEUE_NAME` | the app's | where the calls are queued |

`Config` also sets the call `Timeout` (3s), the `SignatureHeader` (`Signature`) and the HTTP `Client`.

## Usage

Store endpoints (an admin screen, a seeder):

```go
secret := "a-long-random-secret"
usersModel := "users"
w := webhooks.Webhook{Name: "CRM", URL: "https://crm.example.com/hooks", Secret: &secret,
	Events: db.JSON[[]string]{V: []string{"created", "updated"}}, Model: &usersModel, IsActive: true} // Model nil = every model
err := model.Create(ctx, &w)
```

Send after a change:

```go
err := webhooks.Dispatch(ctx, "users", webhooks.Created, user) // data is marshalled as "data"
```

The body is `{"event":"created","model":"users","data":{...}}`, with `Signature: hex(HMAC-SHA256(body, secret))` when the webhook has a secret. A queued call gets 3 attempts, 10s and 100s apart; every attempt is logged (`Log`: response code and body, error, attempt) and dispatches `webhooks.CallSucceeded` or `webhooks.CallFailed` (`Final` on the last one). A call to a webhook deleted meanwhile is dropped.

```go
log, err := webhooks.Test(ctx, w)     // a test call, inline: log.Success, log.ResponseCode
hooks, err := webhooks.Matching(ctx, "users", webhooks.Updated)

// in the receiving app
ok := webhooks.Verify(body, secret, r.Header.Get("Signature"))
```

## Differences from the PHP package

- No model traits: call `Dispatch` with the model name your webhooks store (`users`, `App\Models\User`...).
- Errors come back as `error`.

## Testing

```bash
go test ./...
```

## License

MIT. See [LICENSE.md](LICENSE.md).
