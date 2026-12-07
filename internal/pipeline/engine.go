package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
)

// Completer is the part of llm.Router the engine needs.
type Completer interface {
	Complete(ctx context.Context, tier llm.Tier, req llm.Request) (llm.Response, error)
}

// Errors returned by a failed stage.
var (
	ErrQuorum     = errors.New("not enough experts answered")
	ErrValidation = errors.New("output failed validation after repairs")
)

// Engine executes pipeline stages.
type Engine struct {
	LLM Completer
	// MaxParallel bounds concurrent expert calls per stage.
	MaxParallel int
	// ExpertTimeout bounds a single expert call.
	ExpertTimeout time.Duration
	Now           func() time.Time
}

func (e *Engine) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now().UTC()
}

// Advance executes stages of a running run until it reaches a gate,
// completes or fails. The caller persists the run afterwards.
func (e *Engine) Advance(ctx context.Context, p Pipeline, run *Run) error {
	if run.Status != StatusRunning {
		return fmt.Errorf("%w: advance needs a running run, got %s", ErrInvalidTransition, run.Status)
	}
	for run.StageIndex < len(p.Stages) {
		st := &p.Stages[run.StageIndex]
		res, err := e.runStage(ctx, p, st, run)
		run.History = append(run.History, res)
		if err != nil {
			run.Error = fmt.Sprintf("stage %s: %v", st.Name, err)
			if terr := run.transition(StatusFailed, e.now()); terr != nil {
				return errors.Join(err, terr)
			}
			return err
		}
		run.Feedback = ""
		if st.RequiresApproval {
			return run.transition(StatusAwaitingApproval, e.now())
		}
		run.StageIndex++
	}
	return run.transition(StatusCompleted, e.now())
}

func (e *Engine) runStage(ctx context.Context, p Pipeline, st *Stage, run *Run) (StageResult, error) {
	res := StageResult{Stage: st.Name, Feedback: run.Feedback, StartedAt: e.now()}
	defer func() { res.FinishedAt = e.now() }()

	brief := e.stageBrief(p, st, run)
	res.Notes = e.consult(ctx, st, brief)
	ok := 0
	var errs []error
	for _, n := range res.Notes {
		if n.Error == "" {
			ok++
		} else {
			errs = append(errs, fmt.Errorf("%s: %s", n.Expert, n.Error))
		}
	}
	if ok < st.Quorum {
		return res, fmt.Errorf("%w (%d/%d): %w", ErrQuorum, ok, st.Quorum, errors.Join(errs...))
	}

	out, issues, repairs, err := e.synthesize(ctx, st, brief, res.Notes)
	res.Output, res.Issues, res.Repairs = out, issues, repairs
	if err != nil {
		return res, err
	}
	// A gated stage lets the human see remaining issues and decide;
	// an ungated one must be clean to continue.
	if len(issues) > 0 && !st.RequiresApproval {
		return res, fmt.Errorf("%w: %d issue(s)", ErrValidation, len(issues))
	}
	return res, nil
}

// stageBrief is the shared context every call in the stage sees.
func (e *Engine) stageBrief(p Pipeline, st *Stage, run *Run) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "TASK: %s\n\nINPUT:\n%s\n", st.Goal, run.Input)
	prev := run.approvedOutputs(p)
	for _, earlier := range p.Stages {
		if earlier.Name == st.Name {
			break
		}
		if out, ok := prev[earlier.Name]; ok {
			fmt.Fprintf(&sb, "\nAPPROVED %s:\n%s\n", strings.ToUpper(earlier.Name), out)
		}
	}
	if run.Feedback != "" {
		if last, ok := run.LastResult(); ok && last.Stage == st.Name {
			fmt.Fprintf(&sb, "\nPREVIOUS DRAFT (rejected):\n%s\n", last.Output)
		}
		fmt.Fprintf(&sb, "\nHUMAN FEEDBACK (must be addressed):\n%s\n", run.Feedback)
	}
	return sb.String()
}

// consult asks all experts concurrently. Each goroutine writes only its own
// slot of the result slice, so no mutex is needed.
func (e *Engine) consult(ctx context.Context, st *Stage, brief string) []ExpertNote {
	limit := e.MaxParallel
	if limit <= 0 {
		limit = len(st.Experts)
	}
	sem := make(chan struct{}, limit)
	notes := make([]ExpertNote, len(st.Experts))
	var wg sync.WaitGroup
	for i, ex := range st.Experts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			notes[i].Expert = ex.Name
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				notes[i].Error = ctx.Err().Error()
				return
			}
			callCtx := ctx
			if e.ExpertTimeout > 0 {
				var cancel context.CancelFunc
				callCtx, cancel = context.WithTimeout(ctx, e.ExpertTimeout)
				defer cancel()
			}
			resp, err := e.LLM.Complete(callCtx, ex.Tier, llm.Request{
				System:    "ROLE: " + ex.Name + "\n" + ex.Prompt,
				Messages:  []llm.Message{{Role: llm.RoleUser, Content: brief}},
				MaxTokens: 2000,
			})
			if err != nil {
				notes[i].Error = err.Error()
				return
			}
			notes[i].Text = resp.Text
		}()
	}
	wg.Wait()
	return notes
}

// synthesize merges expert notes and runs the validate-repair loop. Repairs
// continue the same conversation, so the model sees its own draft and the
// exact issues found in it.
func (e *Engine) synthesize(ctx context.Context, st *Stage, brief string, notes []ExpertNote) (string, []Issue, int, error) {
	var sb strings.Builder
	sb.WriteString(brief)
	sb.WriteString("\nEXPERT NOTES:\n")
	for _, n := range notes {
		if n.Error == "" {
			fmt.Fprintf(&sb, "\n[%s]\n%s\n", n.Expert, n.Text)
		}
	}
	if secs := st.requiredSections(); len(secs) > 0 {
		fmt.Fprintf(&sb, "\nREQUIRED SECTIONS: %s\nUse a markdown heading (##) for each section.\n", strings.Join(secs, " | "))
	}

	tier := st.Synthesizer.Tier
	if tier == "" {
		tier = llm.TierStrong
	}
	req := llm.Request{
		System:    "ROLE: synthesizer\n" + st.Synthesizer.Prompt,
		Messages:  []llm.Message{{Role: llm.RoleUser, Content: sb.String()}},
		MaxTokens: 4000,
	}
	for attempt := 0; ; attempt++ {
		resp, err := e.LLM.Complete(ctx, tier, req)
		if err != nil {
			return "", nil, attempt, fmt.Errorf("synthesizer: %w", err)
		}
		issues := RunValidators(st.validators, resp.Text)
		if len(issues) == 0 || attempt >= st.MaxRepairs {
			return resp.Text, issues, attempt, nil
		}
		var fix strings.Builder
		fix.WriteString("Fix these issues and return the full corrected document:\n")
		for _, is := range issues {
			fmt.Fprintf(&fix, "- %s: %s\n", is.Validator, is.Message)
		}
		req.Messages = append(req.Messages,
			llm.Message{Role: llm.RoleAssistant, Content: resp.Text},
			llm.Message{Role: llm.RoleUser, Content: fix.String()},
		)
	}
}
