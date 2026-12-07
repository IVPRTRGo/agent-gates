package llm

import (
	"context"
	"errors"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

// Anthropic is a Provider backed by the official Claude SDK.
type Anthropic struct {
	client anthropic.Client
}

// NewAnthropic builds a client. Credentials come from the environment
// (ANTHROPIC_API_KEY or an `ant auth login` profile) unless opts override.
// SDK-level retries are disabled: retries are owned by WithRetry so there is
// exactly one retry layer.
func NewAnthropic(opts ...option.RequestOption) *Anthropic {
	all := append([]option.RequestOption{option.WithMaxRetries(0)}, opts...)
	return &Anthropic{client: anthropic.NewClient(all...)}
}

func (a *Anthropic) Name() string { return "anthropic" }

// serverFallbackModels accept the server-side refusal fallback.
var serverFallbackModels = map[string]bool{
	"claude-opus-5-5":   true,
	"claude-sonnet-5-5": true,
	"claude-opus-5":     true,
	"claude-fable-5-2":  true,
	"claude-fable-5-1":  true,
}

func (a *Anthropic) Complete(ctx context.Context, req Request) (Response, error) {
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 16000
	}
	msgs := make([]anthropic.BetaMessageParam, 0, len(req.Messages))
	for _, m := range req.Messages {
		block := anthropic.NewBetaTextBlock(m.Content)
		if m.Role == RoleAssistant {
			msgs = append(msgs, anthropic.BetaMessageParam{OfAssistant: &anthropic.BetaAssistantMessageParam{
				Content: []anthropic.BetaContentBlockParamUnion{block},
			}})
			continue
		}
		msgs = append(msgs, anthropic.NewBetaUserMessage(block))
	}

	params := anthropic.BetaMessageNewParams{
		Model:     anthropic.Model(req.Model),
		MaxTokens: int64(maxTokens),
		Messages:  msgs,
	}
	if req.System != "" {
		params.System = []anthropic.BetaTextBlockParam{{Text: req.System}}
	}
	if req.Effort != "" {
		params.OutputConfig = anthropic.BetaOutputConfigParam{Effort: anthropic.BetaOutputConfigEffort(req.Effort)}
	}
	if serverFallbackModels[req.Model] {
		// If the model declines, the API retries on a fallback model inside the same call.
		params.Betas = []anthropic.AnthropicBeta{anthropic.AnthropicBetaServerSideFallback2026_07_01}
		params.Fallbacks = anthropic.BetaFallbacksParamOfDefault()
	}

	msg, err := a.client.Beta.Messages.New(ctx, params)
	if err != nil {
		var apiErr *anthropic.Error
		if errors.As(err, &apiErr) {
			return Response{}, &StatusError{Provider: a.Name(), StatusCode: apiErr.StatusCode, Message: apiErr.Error()}
		}
		return Response{}, err
	}
	if msg.StopReason == anthropic.BetaStopReasonRefusal {
		return Response{}, ErrRefused
	}

	var sb strings.Builder
	for _, block := range msg.Content {
		if t, ok := block.AsAny().(anthropic.BetaTextBlock); ok {
			sb.WriteString(t.Text)
		}
	}
	return Response{
		Text:  sb.String(),
		Model: string(msg.Model),
		Usage: Usage{InputTokens: msg.Usage.InputTokens, OutputTokens: msg.Usage.OutputTokens},
	}, nil
}
