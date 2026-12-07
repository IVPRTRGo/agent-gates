package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
	"github.com/IVPRTRGo/agent-gates/internal/store"
)

var errBadRequest = errors.New("bad request")

const maxBody = 1 << 20

// Handler returns the HTTP API.
func Handler(svc *Service, meter *llm.Meter) http.Handler {
	h := &api{svc: svc, meter: meter}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/pipelines", h.listPipelines)
	mux.HandleFunc("POST /v1/runs", h.createRun)
	mux.HandleFunc("GET /v1/runs", h.listRuns)
	mux.HandleFunc("GET /v1/runs/{id}", h.getRun)
	mux.HandleFunc("POST /v1/runs/{id}/approve", h.approve)
	mux.HandleFunc("POST /v1/runs/{id}/reject", h.reject)
	mux.HandleFunc("GET /v1/usage", h.usage)
	return recoverer(svc.Log, logRequests(svc.Log, mux))
}

type api struct {
	svc   *Service
	meter *llm.Meter
}

func (a *api) listPipelines(w http.ResponseWriter, _ *http.Request) {
	type item struct {
		Name        string   `json:"name"`
		Description string   `json:"description"`
		Stages      []string `json:"stages"`
	}
	out := []item{}
	for _, p := range a.svc.Pipelines {
		it := item{Name: p.Name, Description: p.Description}
		for _, st := range p.Stages {
			it.Stages = append(it.Stages, st.Name)
		}
		out = append(out, it)
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *api) createRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Pipeline string `json:"pipeline"`
		Input    string `json:"input"`
	}
	if !decode(w, r, &body) {
		return
	}
	run, err := a.svc.Create(r.Context(), body.Pipeline, body.Input)
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Location", "/v1/runs/"+run.ID)
	writeJSON(w, http.StatusAccepted, run)
}

func (a *api) listRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := a.svc.Store.List(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, runs)
}

func (a *api) getRun(w http.ResponseWriter, r *http.Request) {
	run, err := a.svc.Store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (a *api) approve(w http.ResponseWriter, r *http.Request) {
	run, err := a.svc.Approve(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (a *api) reject(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Feedback string `json:"feedback"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.Feedback == "" {
		writeError(w, fmt.Errorf("%w: feedback is required", errBadRequest))
		return
	}
	run, err := a.svc.Reject(r.Context(), r.PathValue("id"), body.Feedback)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (a *api) usage(w http.ResponseWriter, _ *http.Request) {
	rows := a.meter.Snapshot()
	total := 0.0
	for _, row := range rows {
		total += row.CostUSD
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": rows, "total_cost_usd": total})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, fmt.Errorf("%w: %v", errBadRequest, err))
		return false
	}
	return true
}

// writeError maps domain errors to HTTP status codes in one place.
func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, errBadRequest):
		status = http.StatusBadRequest
	case errors.Is(err, store.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, store.ErrConflict), errors.Is(err, pipeline.ErrInvalidTransition):
		status = http.StatusConflict
	case errors.Is(err, ErrQueueFull):
		status = http.StatusServiceUnavailable
	}
	msg := err.Error()
	if status == http.StatusInternalServerError {
		msg = "internal error"
	}
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func logRequests(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Info("http", "method", r.Method, "path", r.URL.Path, "status", rec.status, "dur", time.Since(start))
	})
}

func recoverer(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				log.Error("panic", "value", v, "stack", string(debug.Stack()))
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}
