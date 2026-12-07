// Package pipelines ships the built-in pipeline definitions.
package pipelines

import (
	"embed"
	"fmt"
	"io/fs"

	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
)

//go:embed *.json
var files embed.FS

// LoadAll parses every embedded definition, keyed by pipeline name.
func LoadAll() (map[string]pipeline.Pipeline, error) {
	names, err := fs.Glob(files, "*.json")
	if err != nil {
		return nil, err
	}
	out := map[string]pipeline.Pipeline{}
	for _, name := range names {
		f, err := files.Open(name)
		if err != nil {
			return nil, err
		}
		p, err := pipeline.Load(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		out[p.Name] = p
	}
	return out, nil
}
