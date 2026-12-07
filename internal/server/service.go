// Package server exposes pipeline runs over HTTP and executes them on a
// pool of background workers.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
	"github.com/IVPRTRGo/agent-gates/internal/store"
)

// ErrQueueFull is returned when the work queue cannot accept a run.
var ErrQueueFull = errors.New("work queue is full")

// Service owns the run lifecycle: create, execute, approve, reject.
type Service struct {
	Store     store.Store
	Engine    *pipeline.Engine
	Pipelines map[string]pipeline.Pipeline
	Log       *slog.Logger

	queue chan string
	wg    sync.WaitGroup
}

// NewService builds a service with a bounded queue.
func NewService(st store.Store, eng *pipeline.Engine, pipes map[string]pipeline.Pipeline, log *slog.Logger, queueSize int) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{Store: st, Engine: eng, Pipelines: pipes, Log: log, queue: make(chan string, queueSize)}
}

// Start launches workers. They stop when ctx is cancelled; Wait blocks
// until they have finished their current run.
func (s *Service) Start(ctx context.Context, workers int) {
	for i := range workers {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.worker(ctx, i)
		}()
	}
}

// Wait blocks until all workers exit.
func (s *Service) Wait() { s.wg.Wait() }

// Recover re-queues work left over from a previous process: pending runs,
// and runs that were mid-execution when the process died.
func (s *Service) Recover(ctx context.Context) error {
	runs, err := s.Store.List(ctx)
	if err != nil {
		return err
	}
	for _, r := range runs {
		switch r.Status {
		case pipeline.StatusRunning:
			if err := r.Requeue(s.now()); err != nil {
				return err
			}
			if err := s.Store.Update(ctx, &r); err != nil {
				return err
			}
			fallthrough
		case pipeline.StatusPending:
			if err := s.enqueue(r.ID); err != nil {
				return err
			}
			s.Log.Info("recovered run", "run", r.ID)
		}
	}
	return nil
}

func (s *Service) now() time.Time { return time.Now().UTC() }

func (s *Service) enqueue(id string) error {
	select {
	case s.queue <- id:
		return nil
	default:
		return ErrQueueFull
	}
}

// Create validates input, stores a new run and queues it.
func (s *Service) Create(ctx context.Context, pipelineName, input string) (pipeline.Run, error) {
	if _, ok := s.Pipelines[pipelineName]; !ok {
		return pipeline.Run{}, fmt.Errorf("%w: unknown pipeline %q", errBadRequest, pipelineName)
	}
	if input == "" {
		return pipeline.Run{}, fmt.Errorf("%w: input is required", errBadRequest)
	}
	if len(s.queue) == cap(s.queue) {
		return pipeline.Run{}, ErrQueueFull
	}
	run := pipeline.NewRun(newID(), pipelineName, input, s.now())
	if err := s.Store.Create(ctx, run); err != nil {
		return pipeline.Run{}, err
	}
	if err := s.enqueue(run.ID); err != nil {
		run.Error = err.Error()
		_ = s.fail(ctx, run)
		return pipeline.Run{}, err
	}
	return *run, nil
}

func (s *Service) fail(ctx context.Context, run *pipeline.Run) error {
	run.Status = pipeline.StatusFailed
	return s.Store.Update(ctx, run)
}

// Approve accepts the output at the current gate.
func (s *Service) Approve(ctx context.Context, id string) (pipeline.Run, error) {
	run, err := s.Store.Get(ctx, id)
	if err != nil {
		return pipeline.Run{}, err
	}
	p := s.Pipelines[run.Pipeline]
	if err := run.Approve(len(p.Stages), s.now()); err != nil {
		return pipeline.Run{}, err
	}
	return s.saveAndQueue(ctx, &run)
}

// Reject sends the current stage back with feedback.
func (s *Service) Reject(ctx context.Context, id, feedback string) (pipeline.Run, error) {
	run, err := s.Store.Get(ctx, id)
	if err != nil {
		return pipeline.Run{}, err
	}
	if err := run.Reject(feedback, s.now()); err != nil {
		return pipeline.Run{}, err
	}
	return s.saveAndQueue(ctx, &run)
}

func (s *Service) saveAndQueue(ctx context.Context, run *pipeline.Run) (pipeline.Run, error) {
	if err := s.Store.Update(ctx, run); err != nil {
		return pipeline.Run{}, err
	}
	if run.Status == pipeline.StatusPending {
		if err := s.enqueue(run.ID); err != nil {
			// The run stays pending in the store; Recover picks it up on restart.
			s.Log.Warn("queue full, run left pending", "run", run.ID)
		}
	}
	return *run, nil
}

func (s *Service) worker(ctx context.Context, n int) {
	log := s.Log.With("worker", n)
	for {
		select {
		case <-ctx.Done():
			return
		case id := <-s.queue:
			if err := s.execute(ctx, id); err != nil {
				log.Error("run failed", "run", id, "err", err)
			}
		}
	}
}

// execute claims a pending run, advances it and saves the result. The
// claim is an optimistic-lock update, so two workers can never run the
// same run.
func (s *Service) execute(ctx context.Context, id string) error {
	run, err := s.Store.Get(ctx, id)
	if err != nil {
		return err
	}
	if run.Status != pipeline.StatusPending {
		return nil // already handled
	}
	if err := run.Start(s.now()); err != nil {
		return err
	}
	if err := s.Store.Update(ctx, &run); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return nil // someone else claimed it
		}
		return err
	}
	p := s.Pipelines[run.Pipeline]
	advErr := s.Engine.Advance(ctx, p, &run)
	if ctx.Err() != nil {
		// Shutting down: leave the run "running"; Recover re-queues it.
		return ctx.Err()
	}
	if err := s.Store.Update(context.WithoutCancel(ctx), &run); err != nil {
		return errors.Join(advErr, err)
	}
	s.Log.Info("run advanced", "run", run.ID, "status", run.Status, "stage", run.StageIndex)
	return advErr
}

func newID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
