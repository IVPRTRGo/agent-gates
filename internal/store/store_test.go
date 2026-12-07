package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
)

func stores(t *testing.T) map[string]Store {
	f, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return map[string]Store{"memory": NewMemory(), "file": f}
}

func TestStoreContract(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		t.Run(name, func(t *testing.T) {
			run := pipeline.NewRun("abc", "p", "input", time.Now())
			if err := s.Create(ctx, run); err != nil {
				t.Fatal(err)
			}
			if err := s.Create(ctx, run); !errors.Is(err, ErrExists) {
				t.Fatalf("duplicate create: %v", err)
			}

			a, _ := s.Get(ctx, "abc")
			b, _ := s.Get(ctx, "abc")
			a.Input = "first writer"
			if err := s.Update(ctx, &a); err != nil {
				t.Fatal(err)
			}
			b.Input = "stale writer"
			if err := s.Update(ctx, &b); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale update: %v", err)
			}

			got, err := s.Get(ctx, "abc")
			if err != nil || got.Input != "first writer" || got.Version != 2 {
				t.Fatalf("got %+v, %v", got, err)
			}
			if _, err := s.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing: %v", err)
			}
			list, err := s.List(ctx)
			if err != nil || len(list) != 1 {
				t.Fatalf("list = %d, %v", len(list), err)
			}
		})
	}
}

func TestMemoryReturnsCopies(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	run := pipeline.NewRun("abc", "p", "x", time.Now())
	run.History = []pipeline.StageResult{{Stage: "one"}}
	if err := s.Create(ctx, run); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, "abc")
	got.History[0].Stage = "mutated"
	again, _ := s.Get(ctx, "abc")
	if again.History[0].Stage != "one" {
		t.Fatal("store leaked internal state")
	}
}

func TestFileRejectsPathTraversal(t *testing.T) {
	f, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Get(context.Background(), "../../etc/passwd"); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("expected invalid id error, got %v", err)
	}
}
