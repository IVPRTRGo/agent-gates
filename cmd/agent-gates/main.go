// Command agent-gates runs multi-agent LLM pipelines with human approval gates.
//
//	agent-gates run   -provider mock "idea text"   # interactive, in the terminal
//	agent-gates serve -provider mock -addr :8080   # HTTP API + workers
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IVPRTRGo/agent-gates/internal/llm"
	"github.com/IVPRTRGo/agent-gates/internal/pipeline"
	"github.com/IVPRTRGo/agent-gates/internal/server"
	"github.com/IVPRTRGo/agent-gates/internal/store"
	"github.com/IVPRTRGo/agent-gates/pipelines"
)

type config struct {
	provider    string
	ollamaURL   string
	fastModel   string
	strongModel string
	pipeline    string
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(ctx, os.Args[2:])
	case "run":
		err = runInteractive(ctx, os.Args[2:], os.Stdin, os.Stdout)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: agent-gates <serve|run> [flags]")
}

func commonFlags(fs *flag.FlagSet) *config {
	c := &config{}
	fs.StringVar(&c.provider, "provider", "mock", "mock | anthropic | ollama")
	fs.StringVar(&c.ollamaURL, "ollama-url", "http://localhost:11434", "Ollama base URL")
	fs.StringVar(&c.fastModel, "fast-model", "", "model for the fast tier (default depends on provider)")
	fs.StringVar(&c.strongModel, "strong-model", "", "model for the strong tier (default depends on provider)")
	fs.StringVar(&c.pipeline, "pipeline", "spec-writer", "pipeline name")
	return c
}

// buildRouter wires providers to tiers. Many cheap expert calls go to the
// fast tier; the single synthesis call goes to the strong tier.
func buildRouter(c *config) (*llm.Router, error) {
	var provider llm.Provider
	fast, strong := c.fastModel, c.strongModel
	fastEffort, strongEffort := "", ""
	switch c.provider {
	case "mock":
		provider = llm.DemoMock()
		fast, strong = or(fast, "fast"), or(strong, "strong")
	case "anthropic":
		provider = llm.NewAnthropic()
		fast, strong = or(fast, "claude-haiku-5-5"), or(strong, "claude-opus-5-5")
		fastEffort, strongEffort = "low", "high"
	case "ollama":
		provider = llm.NewOllama(c.ollamaURL)
		fast, strong = or(fast, "qwen2.5:7b"), or(strong, "qwen2.5:14b")
	default:
		return nil, fmt.Errorf("unknown provider %q", c.provider)
	}
	provider = llm.WithRetry(provider, llm.DefaultRetryPolicy)
	return llm.NewRouter(llm.NewMeter(), map[llm.Tier]llm.Route{
		llm.TierFast:   {Provider: provider, Model: fast, Effort: fastEffort},
		llm.TierStrong: {Provider: provider, Model: strong, Effort: strongEffort},
	})
}

func or(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	c := commonFlags(fs)
	addr := fs.String("addr", ":8080", "listen address")
	dataDir := fs.String("data", "", "directory for run files (empty = in memory)")
	workers := fs.Int("workers", 4, "number of workers")
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	router, err := buildRouter(c)
	if err != nil {
		return err
	}
	pipes, err := pipelines.LoadAll()
	if err != nil {
		return err
	}
	var st store.Store = store.NewMemory()
	if *dataDir != "" {
		if st, err = store.NewFile(*dataDir); err != nil {
			return err
		}
	}
	eng := &pipeline.Engine{LLM: router, MaxParallel: 4, ExpertTimeout: 2 * time.Minute}
	svc := server.NewService(st, eng, pipes, log, 256)
	if err := svc.Recover(ctx); err != nil {
		return fmt.Errorf("recover: %w", err)
	}

	workCtx, cancelWork := context.WithCancel(context.Background())
	svc.Start(workCtx, *workers)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           server.Handler(svc, router.Meter()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", *addr, "provider", c.provider)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		cancelWork()
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = srv.Shutdown(shutdownCtx) // stop accepting requests, finish in-flight ones
	cancelWork()                    // then stop workers
	svc.Wait()
	return err
}

// runInteractive walks one run through all stages in the terminal.
func runInteractive(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	c := commonFlags(fs)
	autoApprove := fs.Bool("yes", false, "approve every gate automatically")
	if err := fs.Parse(args); err != nil {
		return err
	}
	input := strings.Join(fs.Args(), " ")
	if input == "" {
		input = "A Telegram bot that reminds a small team about overdue tasks and lets them snooze reminders."
	}

	router, err := buildRouter(c)
	if err != nil {
		return err
	}
	pipes, err := pipelines.LoadAll()
	if err != nil {
		return err
	}
	p, ok := pipes[c.pipeline]
	if !ok {
		return fmt.Errorf("unknown pipeline %q", c.pipeline)
	}
	eng := &pipeline.Engine{LLM: router, MaxParallel: 4, ExpertTimeout: 2 * time.Minute}
	run := pipeline.NewRun("local", p.Name, input, time.Now().UTC())
	reader := bufio.NewReader(in)
	shown := 0

	for {
		if err := run.Start(time.Now().UTC()); err != nil {
			return err
		}
		advErr := eng.Advance(ctx, p, run)
		shown = printStages(out, run, shown)
		if advErr != nil {
			return advErr
		}
		if run.Status == pipeline.StatusCompleted {
			break
		}
		fmt.Fprintf(out, "\n[gate] stage %q is waiting. a = approve, r = reject with feedback, q = quit: ", p.Stages[run.StageIndex].Name)
		answer := "a"
		if !*autoApprove {
			line, err := reader.ReadString('\n')
			if err != nil && line == "" {
				return err
			}
			answer = strings.TrimSpace(line)
		} else {
			fmt.Fprintln(out, "a")
		}
		switch answer {
		case "a", "":
			if err := run.Approve(len(p.Stages), time.Now().UTC()); err != nil {
				return err
			}
		case "r":
			fmt.Fprint(out, "feedback: ")
			fb, _ := reader.ReadString('\n')
			if err := run.Reject(strings.TrimSpace(fb), time.Now().UTC()); err != nil {
				return err
			}
		default:
			return nil
		}
		if run.Status == pipeline.StatusCompleted {
			break
		}
	}

	fmt.Fprintln(out, "\n== run completed ==")
	for _, row := range router.Meter().Snapshot() {
		fmt.Fprintf(out, "%-20s calls=%-3d in=%-6d out=%-6d cost=$%.4f\n", row.Model, row.Calls, row.Usage.InputTokens, row.Usage.OutputTokens, row.CostUSD)
	}
	return nil
}

// printStages prints stage results from index `from` and returns the new count.
func printStages(out io.Writer, run *pipeline.Run, from int) int {
	for _, res := range run.History[from:] {
		fmt.Fprintf(out, "\n===== stage: %s (repairs: %d) =====\n", res.Stage, res.Repairs)
		for _, n := range res.Notes {
			if n.Error != "" {
				fmt.Fprintf(out, "  expert %s failed: %s\n", n.Expert, n.Error)
			}
		}
		fmt.Fprintln(out, strings.TrimSpace(res.Output))
		for _, is := range res.Issues {
			fmt.Fprintf(out, "  ! %s: %s\n", is.Validator, is.Message)
		}
	}
	return len(run.History)
}
