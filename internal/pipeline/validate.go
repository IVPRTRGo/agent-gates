package pipeline

import (
	"fmt"
	"strings"
)

// ValidatorSpec is the JSON form of a validator.
type ValidatorSpec struct {
	Type     string   `json:"type"`
	Sections []string `json:"sections,omitempty"`
	Max      int      `json:"max,omitempty"`
	Min      int      `json:"min,omitempty"`
	Phrases  []string `json:"phrases,omitempty"`
}

// Issue is one problem found in model output.
type Issue struct {
	Validator string `json:"validator"`
	Message   string `json:"message"`
}

// Validator is a deterministic check of model output. The model proposes,
// code verifies: anything that can be checked without a model should be.
type Validator interface {
	Name() string
	Check(text string) []Issue
}

// BuildValidator turns a spec into a Validator.
func BuildValidator(s ValidatorSpec) (Validator, error) {
	switch s.Type {
	case "required_sections":
		if len(s.Sections) == 0 {
			return nil, fmt.Errorf("required_sections: sections list is empty")
		}
		return requiredSections(s.Sections), nil
	case "word_count":
		if s.Max > 0 && s.Min > s.Max {
			return nil, fmt.Errorf("word_count: min %d > max %d", s.Min, s.Max)
		}
		return wordCount{min: s.Min, max: s.Max}, nil
	case "forbidden_phrases":
		if len(s.Phrases) == 0 {
			return nil, fmt.Errorf("forbidden_phrases: phrases list is empty")
		}
		return forbiddenPhrases(s.Phrases), nil
	default:
		return nil, fmt.Errorf("unknown validator type %q", s.Type)
	}
}

// RunValidators applies all validators and collects their issues.
func RunValidators(vs []Validator, text string) []Issue {
	var out []Issue
	for _, v := range vs {
		out = append(out, v.Check(text)...)
	}
	return out
}

type requiredSections []string

func (requiredSections) Name() string { return "required_sections" }

// Check looks for markdown headings ("#", "##", ...) matching each section.
func (r requiredSections) Check(text string) []Issue {
	have := map[string]bool{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "#") {
			continue
		}
		have[strings.ToLower(strings.TrimSpace(strings.TrimLeft(line, "#")))] = true
	}
	var out []Issue
	for _, s := range r {
		if !have[strings.ToLower(s)] {
			out = append(out, Issue{Validator: r.Name(), Message: fmt.Sprintf("missing section %q", s)})
		}
	}
	return out
}

type wordCount struct{ min, max int }

func (wordCount) Name() string { return "word_count" }

func (w wordCount) Check(text string) []Issue {
	n := len(strings.Fields(text))
	switch {
	case w.max > 0 && n > w.max:
		return []Issue{{Validator: w.Name(), Message: fmt.Sprintf("%d words, limit is %d", n, w.max)}}
	case n < w.min:
		return []Issue{{Validator: w.Name(), Message: fmt.Sprintf("%d words, minimum is %d", n, w.min)}}
	}
	return nil
}

type forbiddenPhrases []string

func (forbiddenPhrases) Name() string { return "forbidden_phrases" }

func (f forbiddenPhrases) Check(text string) []Issue {
	lower := strings.ToLower(text)
	var out []Issue
	for _, p := range f {
		if strings.Contains(lower, strings.ToLower(p)) {
			out = append(out, Issue{Validator: f.Name(), Message: fmt.Sprintf("contains %q", p)})
		}
	}
	return out
}
