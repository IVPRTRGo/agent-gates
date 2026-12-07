// Package store persists pipeline runs with optimistic concurrency control.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"

	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
)

var (
	ErrNotFound = errors.New("run not found")
	ErrExists   = errors.New("run already exists")
	// ErrConflict means the run changed since it was read.
	ErrConflict = errors.New("run was modified concurrently")
)

// Store persists runs. Update succeeds only if run.Version matches the
// stored version; on success the version is incremented in place.
type Store interface {
	Create(ctx context.Context, run *pipeline.Run) error
	Get(ctx context.Context, id string) (pipeline.Run, error)
	Update(ctx context.Context, run *pipeline.Run) error
	List(ctx context.Context) ([]pipeline.Run, error)
}

// clone deep-copies a run so callers never share slices with the store.
func clone(r pipeline.Run) pipeline.Run {
	b, err := json.Marshal(r)
	if err != nil {
		panic(fmt.Sprintf("store: marshal run: %v", err))
	}
	var out pipeline.Run
	if err := json.Unmarshal(b, &out); err != nil {
		panic(fmt.Sprintf("store: unmarshal run: %v", err))
	}
	return out
}

func sortRuns(runs []pipeline.Run) {
	sort.Slice(runs, func(i, j int) bool { return runs[i].CreatedAt.Before(runs[j].CreatedAt) })
}

// Memory is an in-process Store.
type Memory struct {
	mu   sync.RWMutex
	runs map[string]pipeline.Run
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory { return &Memory{runs: map[string]pipeline.Run{}} }

func (m *Memory) Create(_ context.Context, run *pipeline.Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[run.ID]; ok {
		return ErrExists
	}
	run.Version = 1
	m.runs[run.ID] = clone(*run)
	return nil
}

func (m *Memory) Get(_ context.Context, id string) (pipeline.Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.runs[id]
	if !ok {
		return pipeline.Run{}, ErrNotFound
	}
	return clone(r), nil
}

func (m *Memory) Update(_ context.Context, run *pipeline.Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.runs[run.ID]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != run.Version {
		return ErrConflict
	}
	run.Version++
	m.runs[run.ID] = clone(*run)
	return nil
}

func (m *Memory) List(_ context.Context) ([]pipeline.Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]pipeline.Run, 0, len(m.runs))
	for _, r := range m.runs {
		out = append(out, clone(r))
	}
	sortRuns(out)
	return out, nil
}

// File stores one JSON file per run. Writes go to a temp file that is then
// renamed, so a crash never leaves a half-written run behind.
type File struct {
	dir string
	mu  sync.Mutex
}

var validID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// NewFile creates the directory if needed.
func NewFile(dir string) (*File, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &File{dir: dir}, nil
}

// path validates the id so it can never escape the store directory.
func (f *File) path(id string) (string, error) {
	if !validID.MatchString(id) {
		return "", fmt.Errorf("store: invalid run id %q", id)
	}
	return filepath.Join(f.dir, id+".json"), nil
}

func (f *File) read(id string) (pipeline.Run, error) {
	p, err := f.path(id)
	if err != nil {
		return pipeline.Run{}, err
	}
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return pipeline.Run{}, ErrNotFound
	}
	if err != nil {
		return pipeline.Run{}, err
	}
	var r pipeline.Run
	if err := json.Unmarshal(b, &r); err != nil {
		return pipeline.Run{}, fmt.Errorf("store: %s: %w", id, err)
	}
	return r, nil
}

func (f *File) write(r pipeline.Run) error {
	p, err := f.path(r.ID)
	if err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(f.dir, r.ID+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), p)
}

func (f *File) Create(_ context.Context, run *pipeline.Run) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.read(run.ID); err == nil {
		return ErrExists
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	run.Version = 1
	return f.write(*run)
}

func (f *File) Get(_ context.Context, id string) (pipeline.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.read(id)
}

func (f *File) Update(_ context.Context, run *pipeline.Run) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur, err := f.read(run.ID)
	if err != nil {
		return err
	}
	if cur.Version != run.Version {
		return ErrConflict
	}
	run.Version++
	if err := f.write(*run); err != nil {
		run.Version--
		return err
	}
	return nil
}

func (f *File) List(_ context.Context) ([]pipeline.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	matches, err := filepath.Glob(filepath.Join(f.dir, "*.json"))
	if err != nil {
		return nil, err
	}
	out := make([]pipeline.Run, 0, len(matches))
	for _, m := range matches {
		id := filepath.Base(m)
		id = id[:len(id)-len(".json")]
		r, err := f.read(id)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	sortRuns(out)
	return out, nil
}
