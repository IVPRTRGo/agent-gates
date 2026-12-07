package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
)

// fakeLLM answers by role: experts return a note, the synthesizer returns
// the sections it was asked for (optionally broken on the first try).
type fakeLLM struct {
	mu          sync.Mutex
	synthCalls  int
	breakFirst  bool
	failExperts map[string]bool
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	lastPrompt  string
}

func (f *fakeLLM) Complete(_ context.Context, _ llm.Tier, req llm.Request) (llm.Response, error) {
	n := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for {
		m := f.maxInFlight.Load()
		if n <= m || f.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(5 * time.Millisecond)

	role := strings.TrimPrefix(strings.SplitN(req.System, "\n", 2)[0], "ROLE: ")
	if role != "synthesizer" {
		if f.failExperts[role] {
			return llm.Response{}, errors.New("boom")
		}
		return llm.Response{Text: "- note from " + role}, nil
	}
	f.mu.Lock()
	f.synthCalls++
	f.lastPrompt = req.Messages[0].Content
	f.mu.Unlock()

	if f.breakFirst && len(req.Messages) == 1 {
		return llm.Response{Text: "## A\ntext"}, nil
	}
	return llm.Response{Text: "## A\ntext\n## B\ntext"}, nil
}

func testPipeline(t *testing.T, gated bool) Pipeline {
	t.Helper()
	gate := "false"
	if gated {
		gate = "true"
	}
	def := `{"name":"t","stages":[
	 {"name":"one","goal":"g1","experts":[{"name":"e1","prompt":"p"},{"name":"e2","prompt":"p"},{"name":"e3","prompt":"p"}],
	  "quorum":2,"synthesizer":{"prompt":"merge"},
	  "validators":[{"type":"required_sections","sections":["A","B"]}],"requires_approval":` + gate + `,"max_repairs":1},
	 {"name":"two","goal":"g2","experts":[{"name":"e1","prompt":"p"}],"synthesizer":{"prompt":"merge"},
	  "validators":[{"type":"required_sections","sections":["A","B"]}],"requires_approval":false,"max_repairs":0}]}`
	p, err := Load(strings.NewReader(def))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func start(t *testing.T, r *Run) {
	t.Helper()
	if err := r.Start(time.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestAdvanceStopsAtGateThenCompletes(t *testing.T) {
	p := testPipeline(t, true)
	f := &fakeLLM{}
	e := &Engine{LLM: f}
	run := NewRun("r1", p.Name, "an idea", time.Now())

	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
	if run.Status != StatusAwaitingApproval || run.StageIndex != 0 {
		t.Fatalf("status=%s stage=%d", run.Status, run.StageIndex)
	}
	if err := run.Approve(len(p.Stages), time.Now()); err != nil {
		t.Fatal(err)
	}
	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
	if run.Status != StatusCompleted || len(run.History) != 2 {
		t.Fatalf("status=%s history=%d", run.Status, len(run.History))
	}
	if !strings.Contains(f.lastPrompt, "APPROVED ONE") {
		t.Fatal("second stage must see the approved output of the first")
	}
}

func TestRejectRerunsStageWithFeedback(t *testing.T) {
	p := testPipeline(t, true)
	f := &fakeLLM{}
	e := &Engine{LLM: f}
	run := NewRun("r1", p.Name, "an idea", time.Now())
	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
	if err := run.Reject("make it shorter", time.Now()); err != nil {
		t.Fatal(err)
	}
	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
	if run.StageIndex != 0 || len(run.History) != 2 || run.History[1].Feedback != "make it shorter" {
		t.Fatalf("stage=%d history=%+v", run.StageIndex, run.History)
	}
	if !strings.Contains(f.lastPrompt, "HUMAN FEEDBACK") || !strings.Contains(f.lastPrompt, "PREVIOUS DRAFT") {
		t.Fatal("rerun must include the feedback and the rejected draft")
	}
}

func TestRepairLoopFixesValidatorIssues(t *testing.T) {
	p := testPipeline(t, false)
	f := &fakeLLM{breakFirst: true}
	e := &Engine{LLM: f}
	run := NewRun("r1", p.Name, "x", time.Now())
	start(t, run)
	// Stage one may repair once and succeeds; stage two has max_repairs 0
	// and its first answer is broken, so the run fails validation.
	err := e.Advance(context.Background(), p, run)
	if run.History[0].Repairs != 1 || len(run.History[0].Issues) != 0 {
		t.Fatalf("stage one: %+v", run.History[0])
	}
	if !errors.Is(err, ErrValidation) || run.Status != StatusFailed {
		t.Fatalf("err=%v status=%s", err, run.Status)
	}
}

func TestQuorumFailure(t *testing.T) {
	p := testPipeline(t, true)
	f := &fakeLLM{failExperts: map[string]bool{"e1": true, "e2": true}}
	e := &Engine{LLM: f}
	run := NewRun("r1", p.Name, "x", time.Now())
	start(t, run)
	err := e.Advance(context.Background(), p, run)
	if !errors.Is(err, ErrQuorum) || run.Status != StatusFailed {
		t.Fatalf("err=%v status=%s", err, run.Status)
	}
}

func TestQuorumToleratesOneFailure(t *testing.T) {
	p := testPipeline(t, true)
	f := &fakeLLM{failExperts: map[string]bool{"e3": true}}
	e := &Engine{LLM: f}
	run := NewRun("r1", p.Name, "x", time.Now())
	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
}

func TestExpertsRunConcurrentlyWithinLimit(t *testing.T) {
	p := testPipeline(t, true)
	f := &fakeLLM{}
	e := &Engine{LLM: f, MaxParallel: 2}
	run := NewRun("r1", p.Name, "x", time.Now())
	start(t, run)
	if err := e.Advance(context.Background(), p, run); err != nil {
		t.Fatal(err)
	}
	if got := f.maxInFlight.Load(); got != 2 {
		t.Fatalf("max in flight = %d, want 2", got)
	}
}

func TestIllegalTransitions(t *testing.T) {
	run := NewRun("r", "p", "x", time.Now())
	if err := run.Approve(2, time.Now()); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("approve pending: %v", err)
	}
	start(t, run)
	if err := run.Start(time.Now()); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("double start: %v", err)
	}
}

func TestLoadRejectsBadDefinitions(t *testing.T) {
	cases := map[string]string{
		"unknown field":  `{"name":"x","stages":[],"oops":1}`,
		"no stages":      `{"name":"x","stages":[]}`,
		"bad quorum":     `{"name":"x","stages":[{"name":"s","experts":[{"name":"e"}],"quorum":2,"synthesizer":{"prompt":"p"}}]}`,
		"bad validator":  `{"name":"x","stages":[{"name":"s","experts":[{"name":"e"}],"synthesizer":{"prompt":"p"},"validators":[{"type":"nope"}]}]}`,
		"duplicate name": `{"name":"x","stages":[{"name":"s","experts":[{"name":"e"}],"synthesizer":{"prompt":"p"}},{"name":"s","experts":[{"name":"e"}],"synthesizer":{"prompt":"p"}}]}`,
	}
	for name, def := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(strings.NewReader(def)); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestValidators(t *testing.T) {
	doc := "# Problem\ntext text\n## Users\nmore TODO"
	sec, _ := BuildValidator(ValidatorSpec{Type: "required_sections", Sections: []string{"problem", "Users", "Risks"}})
	if got := sec.Check(doc); len(got) != 1 || !strings.Contains(got[0].Message, "Risks") {
		t.Fatalf("sections: %+v", got)
	}
	wc, _ := BuildValidator(ValidatorSpec{Type: "word_count", Max: 3})
	if got := wc.Check(doc); len(got) != 1 {
		t.Fatalf("word_count: %+v", got)
	}
	fp, _ := BuildValidator(ValidatorSpec{Type: "forbidden_phrases", Phrases: []string{"todo"}})
	if got := fp.Check(doc); len(got) != 1 {
		t.Fatalf("forbidden: %+v", got)
	}
}
