// Package pipeline runs multi-stage LLM workflows with human approval gates.
//
// Each stage asks several "expert" prompts in parallel, merges their notes
// with one "synthesizer" call, checks the result with deterministic
// validators (asking the model to repair it if needed) and, if the stage is
// gated, waits for a human to approve or reject it before moving on.
package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
)

// Expert is one role consulted in a stage.
type Expert struct {
	Name   string   `json:"name"`
	Prompt string   `json:"prompt"`
	Tier   llm.Tier `json:"tier"`
}

// Stage is one step of a pipeline.
type Stage struct {
	Name        string          `json:"name"`
	Goal        string          `json:"goal"`
	Experts     []Expert        `json:"experts"`
	Quorum      int             `json:"quorum"`
	Synthesizer Expert          `json:"synthesizer"`
	Validators  []ValidatorSpec `json:"validators"`
	// RequiresApproval stops the run until a human approves the output.
	RequiresApproval bool `json:"requires_approval"`
	// MaxRepairs is how many times the synthesizer may fix validator issues.
	MaxRepairs int `json:"max_repairs"`

	validators []Validator
}

// Pipeline is an ordered list of stages.
type Pipeline struct {
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Stages      []Stage `json:"stages"`
}

// Load decodes and validates a pipeline definition. Unknown fields are
// rejected so typos in config fail loudly instead of being ignored.
func Load(r io.Reader) (Pipeline, error) {
	var p Pipeline
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Pipeline{}, fmt.Errorf("pipeline: decode: %w", err)
	}
	if err := p.compile(); err != nil {
		return Pipeline{}, err
	}
	return p, nil
}

// compile validates the definition and builds validators.
func (p *Pipeline) compile() error {
	var errs []error
	if p.Name == "" {
		errs = append(errs, errors.New("name is required"))
	}
	if len(p.Stages) == 0 {
		errs = append(errs, errors.New("at least one stage is required"))
	}
	seen := map[string]bool{}
	for i := range p.Stages {
		st := &p.Stages[i]
		where := fmt.Sprintf("stage %d (%s)", i, st.Name)
		if st.Name == "" {
			errs = append(errs, fmt.Errorf("%s: name is required", where))
		}
		if seen[st.Name] {
			errs = append(errs, fmt.Errorf("%s: duplicate stage name", where))
		}
		seen[st.Name] = true
		if len(st.Experts) == 0 {
			errs = append(errs, fmt.Errorf("%s: at least one expert is required", where))
		}
		if st.Quorum <= 0 {
			st.Quorum = len(st.Experts)
		}
		if st.Quorum > len(st.Experts) {
			errs = append(errs, fmt.Errorf("%s: quorum %d > %d experts", where, st.Quorum, len(st.Experts)))
		}
		if st.Synthesizer.Prompt == "" {
			errs = append(errs, fmt.Errorf("%s: synthesizer prompt is required", where))
		}
		if st.MaxRepairs < 0 {
			errs = append(errs, fmt.Errorf("%s: max_repairs must be >= 0", where))
		}
		st.validators = st.validators[:0]
		for _, vs := range st.Validators {
			v, err := BuildValidator(vs)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", where, err))
				continue
			}
			st.validators = append(st.validators, v)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("pipeline %q: %w", p.Name, errors.Join(errs...))
	}
	return nil
}

// requiredSections lists headings demanded by the stage validators, so the
// synthesizer is told the constraints up front instead of only on repair.
func (st *Stage) requiredSections() []string {
	var out []string
	for _, vs := range st.Validators {
		if vs.Type == "required_sections" {
			out = append(out, vs.Sections...)
		}
	}
	return out
}
