package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
	"github.com/IVPRTRGo/agent-gates/internal/store"
	"github.com/IVPRTRGo/agent-gates/pipelines"
)

func newTestServer(t *testing.T) (*httptest.Server, *Service) {
	t.Helper()
	router, err := llm.NewRouter(nil, map[llm.Tier]llm.Route{llm.TierStrong: {Provider: llm.DemoMock(), Model: "m"}})
	if err != nil {
		t.Fatal(err)
	}
	pipes, err := pipelines.LoadAll()
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewService(store.NewMemory(), &pipeline.Engine{LLM: router}, pipes, log, 16)
	ctx, cancel := context.WithCancel(context.Background())
	svc.Start(ctx, 2)
	srv := httptest.NewServer(Handler(svc, router.Meter()))
	t.Cleanup(func() { srv.Close(); cancel(); svc.Wait() })
	return srv, svc
}

func do(t *testing.T, method, url string, body any) (*http.Response, pipeline.Run) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req, _ := http.NewRequest(method, url, &buf)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var run pipeline.Run
	_ = json.NewDecoder(resp.Body).Decode(&run)
	return resp, run
}

func waitFor(t *testing.T, base, id string, want pipeline.Status) pipeline.Run {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, run := do(t, http.MethodGet, base+"/v1/runs/"+id, nil)
		if run.Status == want {
			return run
		}
		if run.Status == pipeline.StatusFailed {
			t.Fatalf("run failed: %s", run.Error)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s never reached %s", id, want)
	return pipeline.Run{}
}

func TestFullRunOverHTTP(t *testing.T) {
	srv, _ := newTestServer(t)

	resp, run := do(t, http.MethodPost, srv.URL+"/v1/runs", map[string]string{"pipeline": "spec-writer", "input": "a bot"})
	if resp.StatusCode != http.StatusAccepted || run.ID == "" {
		t.Fatalf("create: %d %+v", resp.StatusCode, run)
	}

	waitFor(t, srv.URL, run.ID, pipeline.StatusAwaitingApproval)
	if resp, _ := do(t, http.MethodPost, srv.URL+"/v1/runs/"+run.ID+"/reject", map[string]string{"feedback": "add pricing"}); resp.StatusCode != 200 {
		t.Fatalf("reject: %d", resp.StatusCode)
	}
	waitFor(t, srv.URL, run.ID, pipeline.StatusAwaitingApproval)
	do(t, http.MethodPost, srv.URL+"/v1/runs/"+run.ID+"/approve", nil)
	got := waitFor(t, srv.URL, run.ID, pipeline.StatusAwaitingApproval)
	if got.StageIndex != 1 {
		t.Fatalf("stage index = %d, want 1", got.StageIndex)
	}
	do(t, http.MethodPost, srv.URL+"/v1/runs/"+run.ID+"/approve", nil)
	final := waitFor(t, srv.URL, run.ID, pipeline.StatusCompleted)
	if len(final.History) != 4 { // brief, brief (rerun), api-design, test-plan
		t.Fatalf("history = %d", len(final.History))
	}
}

func TestHTTPErrors(t *testing.T) {
	srv, _ := newTestServer(t)
	cases := []struct {
		name, method, path string
		body               any
		want               int
	}{
		{"unknown pipeline", "POST", "/v1/runs", map[string]string{"pipeline": "nope", "input": "x"}, 400},
		{"empty input", "POST", "/v1/runs", map[string]string{"pipeline": "spec-writer"}, 400},
		{"unknown field", "POST", "/v1/runs", map[string]string{"pipeline": "spec-writer", "input": "x", "extra": "y"}, 400},
		{"missing run", "GET", "/v1/runs/nope", nil, 404},
		{"approve missing", "POST", "/v1/runs/nope/approve", nil, 404},
		{"reject without feedback", "POST", "/v1/runs/nope/reject", map[string]string{}, 400},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resp, _ := do(t, c.method, srv.URL+c.path, c.body)
			if resp.StatusCode != c.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, c.want)
			}
		})
	}
}

func TestApproveWrongStateIsConflict(t *testing.T) {
	srv, svc := newTestServer(t)
	run := pipeline.NewRun("fixed", "spec-writer", "x", time.Now())
	run.Status = pipeline.StatusCompleted
	if err := svc.Store.Create(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	resp, _ := do(t, http.MethodPost, srv.URL+"/v1/runs/fixed/approve", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.StatusCode)
	}
}

func TestRecoverRequeuesInterruptedRuns(t *testing.T) {
	srv, svc := newTestServer(t)
	run := pipeline.NewRun("crashed", "spec-writer", "x", time.Now())
	run.Status = pipeline.StatusRunning // as if the process died mid-stage
	if err := svc.Store.Create(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	if err := svc.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, srv.URL, "crashed", pipeline.StatusAwaitingApproval)
}
