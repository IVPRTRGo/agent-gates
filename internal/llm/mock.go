package llm

import (
	"context"
	"fmt"
	"strings"
)

// Mock is a deterministic Provider for tests and offline demos.
type Mock struct {
	Respond func(req Request) (string, error)
}

func (m *Mock) Name() string { return "mock" }

func (m *Mock) Complete(ctx context.Context, req Request) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	text, err := m.Respond(req)
	if err != nil {
		return Response{}, err
	}
	in := 0
	for _, msg := range req.Messages {
		in += len(strings.Fields(msg.Content))
	}
	in += len(strings.Fields(req.System))
	return Response{
		Text:  text,
		Model: "mock-" + req.Model,
		Usage: Usage{InputTokens: int64(in), OutputTokens: int64(len(strings.Fields(text)))},
	}, nil
}

// DemoMock imitates the pipeline roles well enough to walk through every
// stage offline. On the first synthesis attempt it deliberately drops the
// last required section, so the validator-driven repair loop is visible.
func DemoMock() *Mock {
	return &Mock{Respond: func(req Request) (string, error) {
		role := roleOf(req.System)
		last := ""
		if n := len(req.Messages); n > 0 {
			last = req.Messages[n-1].Content
		}
		if role != "synthesizer" {
			return fmt.Sprintf("- [%s] main concern: keep the first version small and measurable.\n- [%s] watch out for: unclear ownership of failures.", role, role), nil
		}
		sections := requiredSections(req.Messages[0].Content)
		repairing := strings.Contains(last, "Fix these issues")
		if !repairing && len(sections) > 1 {
			sections = sections[:len(sections)-1]
		}
		var sb strings.Builder
		for _, s := range sections {
			fmt.Fprintf(&sb, "## %s\nA short, concrete paragraph about %s, merged from the expert notes.\n\n", s, strings.ToLower(s))
		}
		return sb.String(), nil
	}}
}

// roleOf reads "ROLE: name" from the first line of a system prompt.
func roleOf(system string) string {
	first, _, _ := strings.Cut(system, "\n")
	if name, ok := strings.CutPrefix(first, "ROLE: "); ok {
		return strings.TrimSpace(name)
	}
	return "assistant"
}

// requiredSections parses a "REQUIRED SECTIONS: a | b" line.
func requiredSections(prompt string) []string {
	for _, line := range strings.Split(prompt, "\n") {
		if rest, ok := strings.CutPrefix(line, "REQUIRED SECTIONS: "); ok {
			var out []string
			for _, s := range strings.Split(rest, "|") {
				if s = strings.TrimSpace(s); s != "" {
					out = append(out, s)
				}
			}
			return out
		}
	}
	return nil
}
