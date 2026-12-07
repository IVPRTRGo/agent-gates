package pipeline

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Status of a run.
type Status string

const (
	StatusPending          Status = "pending"           // queued for a worker
	StatusRunning          Status = "running"           // a worker is executing stages
	StatusAwaitingApproval Status = "awaiting_approval" // stopped at a gate
	StatusCompleted        Status = "completed"
	StatusFailed           Status = "failed"
)

// allowed lists the legal state transitions.
var allowed = map[Status][]Status{
	StatusPending:          {StatusRunning, StatusFailed},
	StatusRunning:          {StatusAwaitingApproval, StatusCompleted, StatusFailed, StatusPending},
	StatusAwaitingApproval: {StatusPending, StatusCompleted},
}

// ErrInvalidTransition is returned for an illegal status change.
var ErrInvalidTransition = errors.New("invalid status transition")

// ExpertNote is one expert's contribution to a stage attempt.
type ExpertNote struct {
	Expert string `json:"expert"`
	Text   string `json:"text,omitempty"`
	Error  string `json:"error,omitempty"`
}

// StageResult records one execution of a stage.
type StageResult struct {
	Stage      string       `json:"stage"`
	Notes      []ExpertNote `json:"notes"`
	Output     string       `json:"output"`
	Issues     []Issue      `json:"issues,omitempty"`
	Repairs    int          `json:"repairs"`
	Feedback   string       `json:"feedback,omitempty"` // human feedback this attempt answered
	Approved   bool         `json:"approved"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
}

// Run is one execution of a pipeline. Version supports optimistic locking
// in the store: an update based on a stale copy is rejected.
type Run struct {
	ID         string        `json:"id"`
	Pipeline   string        `json:"pipeline"`
	Input      string        `json:"input"`
	Status     Status        `json:"status"`
	StageIndex int           `json:"stage_index"`
	History    []StageResult `json:"history"`
	Feedback   string        `json:"feedback,omitempty"` // pending feedback for the next attempt
	Error      string        `json:"error,omitempty"`
	Version    int           `json:"version"`
	CreatedAt  time.Time     `json:"created_at"`
	UpdatedAt  time.Time     `json:"updated_at"`
}

// NewRun creates a pending run.
func NewRun(id, pipeline, input string, now time.Time) *Run {
	return &Run{ID: id, Pipeline: pipeline, Input: input, Status: StatusPending, CreatedAt: now, UpdatedAt: now}
}

func (r *Run) transition(to Status, now time.Time) error {
	if !slices.Contains(allowed[r.Status], to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, r.Status, to)
	}
	r.Status = to
	r.UpdatedAt = now
	return nil
}

// Start marks a pending run as picked up by a worker.
func (r *Run) Start(now time.Time) error { return r.transition(StatusRunning, now) }

// Requeue returns a run that was interrupted mid-execution (for example by
// a crash) to the queue.
func (r *Run) Requeue(now time.Time) error { return r.transition(StatusPending, now) }

// Approve accepts the output waiting at the current gate. The run either
// completes or is queued for the next stage.
func (r *Run) Approve(stageCount int, now time.Time) error {
	if r.Status != StatusAwaitingApproval {
		return fmt.Errorf("%w: cannot approve a %s run", ErrInvalidTransition, r.Status)
	}
	if n := len(r.History); n > 0 {
		r.History[n-1].Approved = true
	}
	r.Feedback = ""
	if r.StageIndex+1 >= stageCount {
		return r.transition(StatusCompleted, now)
	}
	r.StageIndex++
	return r.transition(StatusPending, now)
}

// Reject sends the current stage back for another attempt with feedback.
func (r *Run) Reject(feedback string, now time.Time) error {
	if r.Status != StatusAwaitingApproval {
		return fmt.Errorf("%w: cannot reject a %s run", ErrInvalidTransition, r.Status)
	}
	if feedback == "" {
		return errors.New("feedback is required when rejecting")
	}
	r.Feedback = feedback
	return r.transition(StatusPending, now)
}

// LastResult returns the most recent stage result, if any.
func (r *Run) LastResult() (StageResult, bool) {
	if len(r.History) == 0 {
		return StageResult{}, false
	}
	return r.History[len(r.History)-1], true
}

// approvedOutputs returns, per stage, the output that moved the run on:
// an approved result, or the last result of an ungated stage.
func (r *Run) approvedOutputs(p Pipeline) map[string]string {
	gated := map[string]bool{}
	for _, st := range p.Stages {
		gated[st.Name] = st.RequiresApproval
	}
	out := map[string]string{}
	for _, h := range r.History {
		if h.Approved || !gated[h.Stage] {
			out[h.Stage] = h.Output
		}
	}
	return out
}
