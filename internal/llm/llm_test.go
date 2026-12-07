package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

type flaky struct {
	errs  []error
	calls atomic.Int32
}

func (f *flaky) Name() string { return "flaky" }

func (f *flaky) Complete(context.Context, Request) (Response, error) {
	n := int(f.calls.Add(1)) - 1
	if n < len(f.errs) && f.errs[n] != nil {
		return Response{}, f.errs[n]
	}
	return Response{Text: "ok"}, nil
}

func noSleep(context.Context, time.Duration) error { return nil }

func TestRetryRecoversFromTransientErrors(t *testing.T) {
	f := &flaky{errs: []error{&StatusError{StatusCode: 429}, &StatusError{StatusCode: 503}}}
	p := WithRetry(f, RetryPolicy{MaxAttempts: 4, BaseDelay: time.Millisecond, Sleep: noSleep})
	resp, err := p.Complete(context.Background(), Request{})
	if err != nil || resp.Text != "ok" {
		t.Fatalf("got %q, %v", resp.Text, err)
	}
	if got := f.calls.Load(); got != 3 {
		t.Fatalf("calls = %d, want 3", got)
	}
}

func TestRetryStopsOnClientError(t *testing.T) {
	f := &flaky{errs: []error{&StatusError{StatusCode: 400}}}
	p := WithRetry(f, RetryPolicy{MaxAttempts: 4, Sleep: noSleep})
	if _, err := p.Complete(context.Background(), Request{}); err == nil {
		t.Fatal("expected error")
	}
	if got := f.calls.Load(); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
}

func TestRetryGivesUpAfterMaxAttempts(t *testing.T) {
	e := &StatusError{StatusCode: 500}
	f := &flaky{errs: []error{e, e, e, e}}
	p := WithRetry(f, RetryPolicy{MaxAttempts: 3, Sleep: noSleep})
	_, err := p.Complete(context.Background(), Request{})
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != 500 {
		t.Fatalf("err = %v", err)
	}
	if got := f.calls.Load(); got != 3 {
		t.Fatalf("calls = %d, want 3", got)
	}
}

func TestRetryHonoursContextCancel(t *testing.T) {
	f := &flaky{errs: []error{&StatusError{StatusCode: 503}, &StatusError{StatusCode: 503}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := WithRetry(f, RetryPolicy{MaxAttempts: 5, BaseDelay: time.Hour})
	if _, err := p.Complete(ctx, Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestRouterRoutesByTierAndMeters(t *testing.T) {
	var gotModel, gotEffort string
	m := &Mock{Respond: func(r Request) (string, error) { gotModel, gotEffort = r.Model, r.Effort; return "one two three", nil }}
	meter := NewMeter()
	r, err := NewRouter(meter, map[Tier]Route{
		TierFast:   {Provider: m, Model: "claude-haiku-5-5", Effort: "low"},
		TierStrong: {Provider: m, Model: "claude-opus-5-5", Effort: "high"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Complete(context.Background(), TierFast, Request{Messages: []Message{{Role: RoleUser, Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if gotModel != "claude-haiku-5-5" || gotEffort != "low" {
		t.Fatalf("routed to %s/%s", gotModel, gotEffort)
	}
	snap := meter.Snapshot()
	if len(snap) != 1 || snap[0].Calls != 1 || snap[0].Usage.OutputTokens != 3 {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestRouterRequiresStrongTier(t *testing.T) {
	if _, err := NewRouter(nil, map[Tier]Route{TierFast: {}}); err == nil {
		t.Fatal("expected error without strong route")
	}
}

func TestMeterPricesKnownModels(t *testing.T) {
	m := NewMeter()
	m.Add("claude-opus-5-5", Usage{InputTokens: 1_000_000, OutputTokens: 1_000_000})
	m.Add("qwen2.5:7b", Usage{InputTokens: 1_000_000})
	snap := m.Snapshot()
	if snap[0].CostUSD != 24 || snap[1].CostUSD != 0 {
		t.Fatalf("costs = %v / %v", snap[0].CostUSD, snap[1].CostUSD)
	}
}

func anthropicServer(t *testing.T, status int, body string, seen *http.Request) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*seen = *r.Clone(context.Background())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

const okMessage = `{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5",
"content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","stop_sequence":null,
"usage":{"input_tokens":12,"output_tokens":3}}`

func TestAnthropicCompleteAndFallbackHeader(t *testing.T) {
	var seen http.Request
	srv := anthropicServer(t, 200, okMessage, &seen)
	a := NewAnthropic(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))

	resp, err := a.Complete(context.Background(), Request{Model: "claude-opus-5-5", System: "be brief", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Text != "hello" || resp.Usage.InputTokens != 12 {
		t.Fatalf("resp = %+v", resp)
	}
	if !strings.Contains(seen.Header.Get("anthropic-beta"), "server-side-fallback") {
		t.Fatalf("missing fallback beta header: %v", seen.Header)
	}

	srv2 := anthropicServer(t, 200, okMessage, &seen)
	a2 := NewAnthropic(option.WithBaseURL(srv2.URL), option.WithAPIKey("test"))
	if _, err := a2.Complete(context.Background(), Request{Model: "claude-haiku-5-5", Messages: []Message{{Role: RoleUser, Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if seen.Header.Get("anthropic-beta") != "" {
		t.Fatalf("haiku request must not ask for server fallback, got %q", seen.Header.Get("anthropic-beta"))
	}
}

func TestAnthropicMapsErrors(t *testing.T) {
	var seen http.Request
	srv := anthropicServer(t, 429, `{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`, &seen)
	a := NewAnthropic(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
	_, err := a.Complete(context.Background(), Request{Model: "claude-opus-5-5", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != 429 || !se.Retryable() {
		t.Fatalf("err = %v", err)
	}
}

func TestAnthropicRefusal(t *testing.T) {
	var seen http.Request
	body := strings.Replace(okMessage, `"end_turn"`, `"refusal"`, 1)
	srv := anthropicServer(t, 200, body, &seen)
	a := NewAnthropic(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
	_, err := a.Complete(context.Background(), Request{Model: "claude-opus-5-5", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if !errors.Is(err, ErrRefused) {
		t.Fatalf("err = %v, want ErrRefused", err)
	}
}

func TestOllamaComplete(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req ollamaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if r.URL.Path != "/api/chat" || req.Stream || req.Messages[0].Role != "system" {
			t.Errorf("unexpected request %s %+v", r.URL.Path, req)
		}
		io.WriteString(w, `{"model":"qwen2.5:7b","message":{"role":"assistant","content":"hey"},"prompt_eval_count":5,"eval_count":1}`)
	}))
	defer srv.Close()

	resp, err := NewOllama(srv.URL).Complete(context.Background(), Request{Model: "qwen2.5:7b", System: "s", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if err != nil || resp.Text != "hey" || resp.Usage.InputTokens != 5 {
		t.Fatalf("resp = %+v, err = %v", resp, err)
	}
}
