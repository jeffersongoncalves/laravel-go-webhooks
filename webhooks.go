// Package webhooks sends outgoing webhooks from a Laravel for Go app: endpoints stored in a
// webhooks table, each listening to created/updated/deleted events of one model or of every
// model, HMAC-signed JSON calls on the queue with retries, and a delivery log.
//
// A Go take on jeffersongoncalves/laravel-webhooks. Its own signed delivery replaces
// spatie/laravel-webhook-server, with the same Signature header. Go has no model events, so
// the app calls Dispatch after it creates, updates or deletes a model.
package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
)

// Event is a model lifecycle event a webhook listens to.
type Event string

const (
	Created Event = "created"
	Updated Event = "updated"
	Deleted Event = "deleted"
)

// Events lists every event, in form order.
var Events = []Event{Created, Updated, Deleted}

// Webhook is an endpoint. Model "" listens to every model.
type Webhook struct {
	ID        int64             `json:"id"`
	Name      string            `json:"name"`
	URL       string            `json:"url"`
	Secret    *string           `json:"-"`
	Events    db.JSON[[]string] `json:"events"`
	Model     *string           `json:"model"`
	IsActive  bool              `json:"is_active"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at"`
	Logs      []Log             `json:"logs,omitzero" model:"has_many,foreign_key=webhook_id"`
}

func (Webhook) TableName() string { return "webhooks" }

// ListensTo reports whether the webhook listens to e.
func (w Webhook) ListensTo(e Event) bool { return slices.Contains(w.Events.V, string(e)) }

// Log is one delivery attempt.
type Log struct {
	ID           int64                    `json:"id"`
	WebhookID    *int64                   `json:"webhook_id"`
	Event        *string                  `json:"event"`
	URL          string                   `json:"url"`
	Payload      db.JSON[json.RawMessage] `json:"payload"`
	ResponseCode *int                     `json:"response_code"`
	ResponseBody *string                  `json:"response_body"`
	Success      bool                     `json:"success"`
	ErrorMessage *string                  `json:"error_message"`
	Attempt      int                      `json:"attempt"`
	CreatedAt    time.Time                `json:"created_at"`
	UpdatedAt    time.Time                `json:"updated_at"`
}

func (Log) TableName() string { return "webhook_logs" }

// Migrations creates the webhooks and webhook_logs tables, as the PHP package does.
var Migrations = []db.Migration{{Name: "2026_12_12_700000_create_webhooks_tables", Run: func(ctx context.Context) error {
	err := schema.Create(ctx, "webhooks", func(t *schema.Blueprint) {
		t.ID()
		t.String("name")
		t.String("url")
		t.String("secret").Nullable()
		t.JSON("events")
		t.String("model").Nullable().Index()
		t.Boolean("is_active").Default(true).Index()
		t.Timestamps()
	})
	if err != nil {
		return err
	}
	return schema.Create(ctx, "webhook_logs", func(t *schema.Blueprint) {
		t.ID()
		t.ForeignID("webhook_id").Nullable().Constrained().NullOnDelete()
		t.String("event").Nullable().Index()
		t.String("url")
		t.JSON("payload").Nullable()
		t.Integer("response_code").Nullable()
		t.LongText("response_body").Nullable()
		t.Boolean("success").Default(false).Index()
		t.Text("error_message").Nullable()
		t.Integer("attempt").Default(1)
		t.Timestamps()
	})
}}}

// Config is the webhooks configuration.
type Config struct {
	Enabled bool          // WEBHOOKS_ENABLED, default true: off = Dispatch sends nothing
	Queue   bool          // WEBHOOKS_QUEUE, default true: off = Dispatch sends inline, one attempt
	Logging bool          // WEBHOOKS_LOGGING_ENABLED, default true: store every attempt
	Timeout time.Duration // per call, default 3s (spatie's)
	// Connection and QueueName route the delivery jobs (WEBHOOKS_QUEUE_CONNECTION, WEBHOOKS_QUEUE_NAME).
	Connection, QueueName string
	// SignatureHeader carries the HMAC-SHA256 of the body, default Signature (spatie's).
	SignatureHeader string
	// Client sends the calls, default an http.Client with Timeout.
	Client *http.Client
}

// Package installs the tables, the delivery job and the configuration.
type Package struct {
	configure []func(cfg *Config)
	config    Config
	appName   string
}

// New returns the package; configure runs after the environment is read.
func New(configure ...func(cfg *Config)) *Package { return &Package{configure: configure} }

func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := Config{
		Enabled:         env.Bool("WEBHOOKS_ENABLED", true),
		Queue:           env.Bool("WEBHOOKS_QUEUE", true),
		Logging:         env.Bool("WEBHOOKS_LOGGING_ENABLED", true),
		Timeout:         3 * time.Second,
		Connection:      env.String("WEBHOOKS_QUEUE_CONNECTION", ""),
		QueueName:       env.String("WEBHOOKS_QUEUE_NAME", ""),
		SignatureHeader: "Signature",
	}
	for _, c := range p.configure {
		c(&cfg)
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	p.config = cfg
	p.appName = app.Config().App.Name
	app.Migrations(Migrations...)
	app.Jobs(Call{})
	app.Services(p)
	return nil
}

// From returns the registered package.
func From(ctx context.Context) *Package { return laravel.ServicesOf[*Package](ctx) }

// Payload is the JSON body of a call.
type Payload struct {
	Event Event  `json:"event"`
	Model string `json:"model,omitempty"`
	Data  any    `json:"data"`
}

// Matching lists the active webhooks for modelName and e.
func Matching(ctx context.Context, modelName string, e Event) ([]Webhook, error) {
	hooks, err := model.Query[Webhook]().WhereEq("is_active", true).Get(ctx)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(hooks, func(w Webhook) bool {
		return !w.ListensTo(e) || (w.Model != nil && *w.Model != "" && *w.Model != modelName)
	}), nil
}

// Dispatch sends data to every active webhook listening to e on modelName (App\Models\User or
// users: any name the webhooks store), on the queue or inline per Config.Queue. Call it after
// the model is saved, or inside db.AfterCommit.
func Dispatch(ctx context.Context, modelName string, e Event, data any) error {
	p := From(ctx)
	if !p.config.Enabled {
		return nil
	}
	hooks, err := Matching(ctx, modelName, e)
	if err != nil || len(hooks) == 0 {
		return err
	}
	body, err := json.Marshal(Payload{Event: e, Model: modelName, Data: data})
	if err != nil {
		return err
	}
	for _, w := range hooks {
		call := Call{WebhookID: w.ID, Event: e, Body: body}
		if !p.config.Queue {
			if _, err := p.deliver(ctx, call, 1, true); err != nil {
				return err
			}
			continue
		}
		pending := queue.OnConnection(p.config.Connection).OnQueue(p.config.QueueName)
		if _, err := pending.Dispatch(ctx, call); err != nil {
			return err
		}
	}
	return nil
}

// Test sends a test call to w inline and returns its log (stored when logging is on).
func Test(ctx context.Context, w Webhook) (Log, error) {
	p := From(ctx)
	modelName := ""
	if w.Model != nil {
		modelName = *w.Model
	}
	body, err := json.Marshal(Payload{Event: Created, Model: modelName, Data: map[string]string{
		"message":   "This is a test webhook dispatched from " + appName(ctx) + ".",
		"timestamp": date.Now(ctx).Format(time.DateTime),
	}})
	if err != nil {
		return Log{}, err
	}
	return p.deliver(ctx, Call{WebhookID: w.ID, Event: Created, Body: body}, 1, true)
}

func appName(ctx context.Context) string {
	if name := From(ctx).appName; name != "" {
		return name
	}
	return "Laravel"
}

// Sign returns the hex HMAC-SHA256 of body with secret: the Signature header.
func Sign(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks a received body against its Signature header, for the receiving app.
func Verify(body []byte, secret, signature string) bool {
	return hmac.Equal([]byte(Sign(body, secret)), []byte(signature))
}

// Tries is how many attempts a queued call gets; retries wait 10s, 100s, then 1000s (spatie's
// exponential backoff).
const Tries = 3

// Call is the queued delivery of one payload to one webhook.
type Call struct {
	WebhookID int64           `json:"webhook_id"`
	Event     Event           `json:"event"`
	Body      json.RawMessage `json:"body"`
}

func (Call) JobName() string { return "webhooks.call" }

func (Call) JobOptions() queue.Options {
	return queue.Options{Tries: Tries, Backoff: []time.Duration{10 * time.Second, 100 * time.Second, 1000 * time.Second}}
}

func (c Call) Handle(ctx context.Context) error {
	attempt := queue.AttemptOf(ctx).Number()
	log, err := From(ctx).deliver(ctx, c, attempt, attempt >= Tries)
	if db.IsNotFound(err) {
		return queue.Delete() // the webhook was deleted meanwhile
	}
	if err != nil {
		return err
	}
	if !log.Success {
		return fmt.Errorf("webhooks: call to %s failed: %s", log.URL, deref(log.ErrorMessage))
	}
	return nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// CallSucceeded is dispatched after a call got a 2xx answer.
type CallSucceeded struct{ Log Log }

// CallFailed is dispatched after a failed attempt; Final when no retry follows.
type CallFailed struct {
	Log   Log
	Final bool
}

// deliver sends one attempt, logs it and dispatches its event. The error is for the database
// or events only: a failed call comes back as Log.Success false.
func (p *Package) deliver(ctx context.Context, c Call, attempt int, final bool) (Log, error) {
	w, err := model.Query[Webhook]().WhereEq("id", c.WebhookID).First(ctx)
	if err != nil {
		return Log{}, err
	}
	ev := string(c.Event)
	log := Log{WebhookID: &w.ID, Event: &ev, URL: w.URL, Payload: db.JSON[json.RawMessage]{V: c.Body}, Attempt: attempt}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(c.Body))
	if err == nil {
		req.Header.Set("Content-Type", "application/json")
		if w.Secret != nil && *w.Secret != "" {
			req.Header.Set(p.config.SignatureHeader, Sign(c.Body, *w.Secret))
		}
		var res *http.Response
		if res, err = p.config.Client.Do(req); err == nil {
			body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
			res.Body.Close()
			code, text := res.StatusCode, string(body)
			log.ResponseCode, log.ResponseBody = &code, &text
			log.Success = code >= 200 && code < 300
			if !log.Success {
				err = fmt.Errorf("HTTP %d", code)
			}
		}
	}
	if err != nil {
		msg := err.Error()
		log.ErrorMessage = &msg
	}
	if p.config.Logging {
		if err := model.Create(ctx, &log); err != nil {
			return log, err
		}
	}
	if log.Success {
		return log, event.Dispatch(ctx, CallSucceeded{Log: log})
	}
	return log, event.Dispatch(ctx, CallFailed{Log: log, Final: final})
}
