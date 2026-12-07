# agent-gates

A Go service that runs **multi-agent LLM pipelines with human approval gates**.

Each stage of a pipeline:

1. **Consults several expert prompts in parallel** (bounded goroutine fan-out, per-call timeout, quorum: the stage survives if some experts fail).
2. **Merges their notes with one synthesizer call** on a stronger model.
3. **Checks the result with deterministic validators** (required sections, word limits, forbidden phrases). If a check fails, the model gets the exact issues and repairs its own draft in the same conversation, up to a limit.
4. **Stops at a gate** if the stage requires approval. A human approves (the run moves on) or rejects with feedback (the stage reruns and sees the rejected draft and the feedback).

The idea behind it: **the model proposes, code verifies, a human decides.** Anything that can be checked without a model is checked by code, and expensive model calls are spent only where they matter.

```
            ┌────────── stage ──────────────────────────────────────────┐
 input ──▶  │ experts (fast tier, parallel) ──▶ synthesizer (strong tier)│
            │        ▲ quorum                     │                       │
            │                                     ▼                       │
            │                         validators ──fail──▶ repair (≤ N)   │
            └─────────────────────────────┬───────────────────────────────┘
                                          ▼
                              gate: approve ─▶ next stage
                                    reject + feedback ─▶ rerun stage
```

## Features

- **Provider-agnostic LLM layer**: Claude (official Go SDK), local models via Ollama, and a deterministic mock for tests and offline demos.
- **Tiered routing for cost**: many cheap expert calls go to a fast model, the single synthesis call goes to a strong one. Token usage and cost are metered per model (`GET /v1/usage`).
- **One retry layer**: exponential backoff with full jitter on 429/5xx/timeouts; client errors and refusals fail fast. SDK-level retries are turned off so retries don't multiply.
- **Explicit state machine** for runs (`pending → running → awaiting_approval → … → completed | failed`); illegal transitions return `409 Conflict`.
- **Optimistic locking** in the store: every update carries a version, so two workers can never execute the same run and a stale approve can't overwrite fresh state.
- **Crash recovery**: on start-up, runs left `running` by a dead process are re-queued.
- **File store with atomic writes** (temp file + fsync + rename) and path-traversal-safe IDs; in-memory store for tests.
- **Graceful shutdown**: stop accepting HTTP, finish in-flight requests, then stop workers.
- **Pipelines are data**: JSON definitions embedded with `go:embed`, validated strictly at start-up (unknown fields, bad quorum, unknown validators all fail loudly).

## Quick start

```bash
make demo        # walk the built-in pipeline in the terminal with the mock provider
make test        # go test -race ./...
make serve       # HTTP API on :8080, runs saved to ./data
```

With a real model:

```bash
ant auth login   # or export ANTHROPIC_API_KEY=...
go run ./cmd/agent-gates run -provider anthropic "A Telegram bot that reminds a team about overdue tasks"

# or fully local
go run ./cmd/agent-gates run -provider ollama -fast-model qwen2.5:7b -strong-model qwen2.5:14b "..."
```

## HTTP API

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/runs` | `{"pipeline":"spec-writer","input":"..."}` → `202` + run, executed asynchronously |
| `GET` | `/v1/runs/{id}` | Run status, stage history, expert notes, validator issues |
| `GET` | `/v1/runs` | All runs |
| `POST` | `/v1/runs/{id}/approve` | Accept the output at the current gate |
| `POST` | `/v1/runs/{id}/reject` | `{"feedback":"..."}` → rerun the stage with feedback |
| `GET` | `/v1/pipelines` | Available pipelines |
| `GET` | `/v1/usage` | Tokens and cost per model |
| `GET` | `/healthz` | Liveness |

```bash
curl -s localhost:8080/v1/runs -d '{"pipeline":"spec-writer","input":"Expense tracker for a small team"}'
curl -s localhost:8080/v1/runs/<id> | jq '.status, .history[-1].output'
curl -s -X POST localhost:8080/v1/runs/<id>/reject -d '{"feedback":"Add an offline mode"}'
curl -s -X POST localhost:8080/v1/runs/<id>/approve
```

## Layout

```
cmd/agent-gates/      CLI: serve (HTTP + workers) and run (interactive)
internal/llm/         Provider interface, Anthropic / Ollama / mock, retry, tier router, usage meter
internal/pipeline/    Pipeline definitions, validators, run state machine, execution engine
internal/store/       Run persistence: memory and file, optimistic locking
internal/server/      Service (queue, workers, recovery) and HTTP handlers
pipelines/            Embedded pipeline definitions (spec-writer.json)
```

## Writing a pipeline

```json
{
  "name": "brief",
  "goal": "Turn the raw idea into a one-page product brief.",
  "experts": [
    {"name": "product-manager", "tier": "fast", "prompt": "..."},
    {"name": "skeptic", "tier": "fast", "prompt": "..."}
  ],
  "quorum": 1,
  "synthesizer": {"tier": "strong", "prompt": "..."},
  "validators": [
    {"type": "required_sections", "sections": ["Problem", "Users", "Risks"]},
    {"type": "word_count", "max": 450}
  ],
  "requires_approval": true,
  "max_repairs": 2
}
```

Validator types: `required_sections`, `word_count` (`min` / `max`), `forbidden_phrases`.
