// Package llm defines a provider-agnostic interface to large language models
// and the plumbing around it: retries, tiered routing and token accounting.
package llm

import (
	"context"
	"errors"
	"fmt"
)

// Role of a chat message.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
)

// Message is one turn of a conversation.
type Message struct {
	Role    Role   `json:"role"`
	Content string `json:"content"`
}

// Request is a single completion request. Model and Effort are usually
// filled in by the Router from the selected tier, not by the caller.
type Request struct {
	Model     string
	System    string
	Messages  []Message
	MaxTokens int
	// Effort is a provider hint ("low", "medium", "high"). Providers that do
	// not support it ignore it.
	Effort string
}

// Usage is the token cost of one call.
type Usage struct {
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
}

// Response is the model output.
type Response struct {
	Text  string
	Model string
	Usage Usage
}

// Provider is anything that can complete a Request.
type Provider interface {
	Name() string
	Complete(ctx context.Context, req Request) (Response, error)
}

// ErrRefused is returned when the model declines to answer.
var ErrRefused = errors.New("llm: model refused the request")

// StatusError is an HTTP-level failure reported by a provider.
type StatusError struct {
	Provider   string
	StatusCode int
	Message    string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s: status %d: %s", e.Provider, e.StatusCode, e.Message)
}

// Retryable reports whether repeating the same request may succeed.
func (e *StatusError) Retryable() bool {
	return e.StatusCode == 429 || e.StatusCode == 529 || e.StatusCode >= 500
}
