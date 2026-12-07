package llm

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// Tier names a class of model. Cheap work (brainstorming by many experts)
// goes to TierFast; the one call that must be right goes to TierStrong.
type Tier string

const (
	TierFast   Tier = "fast"
	TierStrong Tier = "strong"
)

// Route binds a tier to a concrete provider and model.
type Route struct {
	Provider Provider
	Model    string
	Effort   string
}

// Router sends each request to the provider configured for its tier and
// records token usage per model.
type Router struct {
	routes map[Tier]Route
	meter  *Meter
}

// NewRouter requires a TierStrong route; TierFast falls back to it.
func NewRouter(meter *Meter, routes map[Tier]Route) (*Router, error) {
	if _, ok := routes[TierStrong]; !ok {
		return nil, fmt.Errorf("llm: router needs a %q route", TierStrong)
	}
	if meter == nil {
		meter = NewMeter()
	}
	return &Router{routes: routes, meter: meter}, nil
}

// Complete routes req by tier. Model and Effort on req are overwritten.
func (r *Router) Complete(ctx context.Context, tier Tier, req Request) (Response, error) {
	route, ok := r.routes[tier]
	if !ok {
		route = r.routes[TierStrong]
	}
	req.Model = route.Model
	req.Effort = route.Effort
	resp, err := route.Provider.Complete(ctx, req)
	if err != nil {
		return Response{}, fmt.Errorf("%s/%s: %w", route.Provider.Name(), route.Model, err)
	}
	model := resp.Model
	if model == "" {
		model = route.Model
	}
	r.meter.Add(model, resp.Usage)
	return resp, nil
}

// Meter returns the usage meter.
func (r *Router) Meter() *Meter { return r.meter }

// Price is USD per million tokens.
type Price struct {
	InputPerMTok  float64 `json:"input_per_mtok"`
	OutputPerMTok float64 `json:"output_per_mtok"`
}

// DefaultPrices are list prices at the time of writing; override from config
// when they change.
var DefaultPrices = map[string]Price{
	"claude-opus-5-5":   {InputPerMTok: 4, OutputPerMTok: 20},
	"claude-sonnet-5-5": {InputPerMTok: 2, OutputPerMTok: 10},
	"claude-haiku-5-5":  {InputPerMTok: 0.10, OutputPerMTok: 0.50},
}

// Meter accumulates usage per model. Safe for concurrent use.
type Meter struct {
	mu     sync.Mutex
	usage  map[string]Usage
	calls  map[string]int
	prices map[string]Price
}

// NewMeter creates a meter with DefaultPrices.
func NewMeter() *Meter {
	return &Meter{usage: map[string]Usage{}, calls: map[string]int{}, prices: DefaultPrices}
}

// Add records one call.
func (m *Meter) Add(model string, u Usage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.usage[model]
	cur.InputTokens += u.InputTokens
	cur.OutputTokens += u.OutputTokens
	m.usage[model] = cur
	m.calls[model]++
}

// ModelUsage is a reporting row.
type ModelUsage struct {
	Model   string  `json:"model"`
	Calls   int     `json:"calls"`
	Usage   Usage   `json:"usage"`
	CostUSD float64 `json:"cost_usd"`
}

// Snapshot returns per-model totals sorted by model name. Models without a
// known price report a cost of zero (local models are free).
func (m *Meter) Snapshot() []ModelUsage {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ModelUsage, 0, len(m.usage))
	for model, u := range m.usage {
		p := m.prices[model]
		cost := float64(u.InputTokens)/1e6*p.InputPerMTok + float64(u.OutputTokens)/1e6*p.OutputPerMTok
		out = append(out, ModelUsage{Model: model, Calls: m.calls[model], Usage: u, CostUSD: cost})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	return out
}
