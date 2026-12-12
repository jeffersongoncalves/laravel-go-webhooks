package webhooks_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/eventtest"
	"go.laravel.com/laraveltest"
	"go.laravel.com/model"
	"go.laravel.com/queuetest"

	"github.com/jeffersongoncalves/laravel-go-webhooks"
)

type received struct {
	body      []byte
	signature string
}

type receiver struct {
	*httptest.Server
	mu     sync.Mutex
	calls  []received
	status int
}

func newReceiver(t *testing.T) *receiver {
	r := &receiver{status: 200}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.calls = append(r.calls, received{body, req.Header.Get("Signature")})
		status := r.status
		r.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(r.Close)
	return r
}

func newApp(t *testing.T, env map[string]string) *laraveltest.Client {
	t.Helper()
	env["DATABASE_URL"] = "sqlite::memory:"
	env["APP_NAME"] = "Shop"
	return laraveltest.New(t, laravel.Options{
		Drivers:  []db.Driver{sqlite.Driver},
		Packages: []laravel.Package{webhooks.New()},
	}, laraveltest.Env(env), laraveltest.RefreshDatabase)
}

func ptr[T any](v T) *T { return &v }

func hook(t *testing.T, client *laraveltest.Client, url string, modelName *string, secret *string, events ...string) webhooks.Webhook {
	t.Helper()
	w := webhooks.Webhook{Name: "h", URL: url, Secret: secret, Events: db.JSON[[]string]{V: events}, Model: modelName, IsActive: true}
	if err := model.Create(client.Context(), &w); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestInlineDispatchSignsFiltersAndLogs(t *testing.T) {
	r := newReceiver(t)
	client := newApp(t, map[string]string{"WEBHOOKS_QUEUE": "false"})
	ctx := client.Context()
	hook(t, client, r.URL, ptr("users"), ptr("s3cret"), "created")
	hook(t, client, r.URL, nil, nil, "created", "deleted")  // every model, unsigned
	hook(t, client, r.URL, ptr("orders"), nil, "created")   // other model
	inactive := hook(t, client, r.URL, nil, nil, "created") // switched off below
	_, _ = model.Query[webhooks.Webhook]().WhereEq("id", inactive.ID).Update(ctx, db.Values{"is_active": false})

	if err := webhooks.Dispatch(ctx, "users", webhooks.Created, map[string]any{"id": 1}); err != nil {
		t.Fatal(err)
	}
	if len(r.calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(r.calls))
	}
	signed := r.calls[0]
	if !webhooks.Verify(signed.body, "s3cret", signed.signature) || r.calls[1].signature != "" {
		t.Fatalf("signatures = %q, %q", signed.signature, r.calls[1].signature)
	}
	var p struct {
		Event string         `json:"event"`
		Model string         `json:"model"`
		Data  map[string]int `json:"data"`
	}
	_ = json.Unmarshal(signed.body, &p)
	if p.Event != "created" || p.Model != "users" || p.Data["id"] != 1 {
		t.Fatalf("payload = %s", signed.body)
	}
	logs, _ := model.Query[webhooks.Log]().Get(ctx)
	if len(logs) != 2 || !logs[0].Success || *logs[0].ResponseCode != 200 {
		t.Fatalf("logs = %+v", logs)
	}

	if err := webhooks.Dispatch(ctx, "users", webhooks.Updated, nil); err != nil || len(r.calls) != 2 {
		t.Fatalf("updated reached %d calls, %v", len(r.calls), err)
	}
}

func TestQueuedCallRetriesAndEvents(t *testing.T) {
	r := newReceiver(t)
	r.status = 500
	client := newApp(t, map[string]string{})
	ctx := client.Context()
	jobs := queuetest.New(client)
	events := eventtest.New(client)
	w := hook(t, client, r.URL, nil, nil, "deleted")

	if err := webhooks.Dispatch(ctx, "posts", webhooks.Deleted, map[string]int{"id": 9}); err != nil {
		t.Fatal(err)
	}
	var call webhooks.Call
	jobs.AssertPushed(func(j queuetest.Job[webhooks.Call]) bool { call = j.Job; return j.Job.WebhookID == w.ID })
	if len(r.calls) != 0 {
		t.Fatal("sent before the worker ran")
	}

	client.Attempt(call).AssertFailed()
	events.AssertDispatched(func(e webhooks.CallFailed) bool { return !e.Final && *e.Log.ResponseCode == 500 })

	r.status = 204
	client.Attempt(call).AssertSucceeded()
	events.AssertDispatched(func(e webhooks.CallSucceeded) bool { return e.Log.Success })
	if n, _ := model.Query[webhooks.Log]().Count(ctx); n != 2 {
		t.Fatalf("logs = %d", n)
	}

	// The webhook is gone: the job is dropped.
	_, _ = model.Query[webhooks.Webhook]().WhereEq("id", w.ID).Delete(ctx)
	client.Attempt(call).AssertDeleted()
}

func TestTestCallAndSwitches(t *testing.T) {
	r := newReceiver(t)
	client := newApp(t, map[string]string{"WEBHOOKS_LOGGING_ENABLED": "false"})
	ctx := client.Context()
	w := hook(t, client, r.URL, nil, ptr("k"), "created")

	log, err := webhooks.Test(ctx, w)
	if err != nil || !log.Success || len(r.calls) != 1 {
		t.Fatalf("test = %+v, %v", log, err)
	}
	if n, _ := model.Query[webhooks.Log]().Count(ctx); n != 0 {
		t.Fatal("logged with logging off")
	}

	off := newApp(t, map[string]string{"WEBHOOKS_ENABLED": "false"})
	jobs := queuetest.New(off)
	hook(t, off, r.URL, nil, nil, "created")
	if err := webhooks.Dispatch(off.Context(), "users", webhooks.Created, nil); err != nil {
		t.Fatal(err)
	}
	jobs.AssertNothingPushed()
}
