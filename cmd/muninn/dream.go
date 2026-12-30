package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	muninn "github.com/scrypster/muninndb"
	"github.com/scrypster/muninndb/internal/consolidation"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/upgrade"
)

func runDream(args []string) {
	fs := flag.NewFlagSet("dream", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.Usage = subcommandHelp["dream"]

	var opts muninn.DreamOpts
	fs.BoolVar(&opts.Force, "force", false, "reserved for compatibility")
	fs.BoolVar(&opts.DryRun, "dry-run", false, "preview changes without writing")
	fs.Func("scope", "limit to a single vault", func(name string) error {
		if strings.TrimSpace(name) == "" {
			return errors.New("expected a vault name")
		}
		opts.Scope = name
		return nil
	})
	dataDir := defaultDataDir()
	fs.Func("data-dir", "data directory", func(path string) error {
		if strings.TrimSpace(path) == "" {
			return errors.New("expected a data directory")
		}
		dataDir = path
		return nil
	})
	for i, arg := range args {
		switch arg {
		case "-scope", "--scope", "-data-dir", "--data-dir":
			if i+1 < len(args) && strings.HasPrefix(args[i+1], "-") {
				fmt.Fprintf(os.Stderr, "dream: %s requires a value. Use %s=value for a value starting with '-'.\n", arg, arg)
				osExit(2)
				return
			}
		}
	}
	if err := fs.Parse(args); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			osExit(2)
		}
		return
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "dream: unexpected argument %q. Set boolean flags with =, for example --force=true.\n", fs.Arg(0))
		osExit(2)
		return
	}

	// Check server is not running (Pebble exclusive lock).
	pidPath := filepath.Join(dataDir, "muninn.pid")
	if pid, err := readPID(pidPath); err == nil && isProcessRunning(pid) {
		fmt.Fprintf(os.Stderr, "error: muninn is running (pid %d) — cannot run offline dream\n", pid)
		fmt.Fprintln(os.Stderr, "Stop the server first: muninn stop")
		osExit(1)
		return
	}

	// Suppress slog output — dream writes structured output to stdout.
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	report, err := executeDream(ctx, dataDir, opts)
	stop()
	slog.SetDefault(logger)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		if !errors.Is(err, os.ErrNotExist) && isExecLockError(err) {
			fmt.Fprintln(os.Stderr, "Stop the server first: muninn stop")
		}
		osExit(1)
		return
	}

	var failed bool
	for _, r := range report.Reports {
		for _, message := range r.Errors {
			fmt.Fprintf(os.Stderr, "dream: vault %q: %s\n", r.Vault, message)
			failed = true
		}
	}
	if failed {
		osExit(1)
		return
	}
	printDreamReport(report, opts.DryRun)
}

func executeDream(ctx context.Context, dir string, opts muninn.DreamOpts) (*muninn.DreamReport, error) {
	if opts.DryRun {
		clock := policy.NewSystemClock()
		db, err := upgrade.OpenReadOnly(dir, clock)
		if err != nil {
			return nil, err
		}
		store := v2bridge.New(db, clock)
		worker := consolidation.NewWorker(dreamPreview{store})
		report, err := worker.DreamOnce(ctx, consolidation.DreamOpts(opts))
		return report, errors.Join(err, store.Close())
	}
	db, err := muninn.Open(dir)
	if err != nil {
		return nil, err
	}
	report, err := db.Dream(ctx, opts)
	return report, errors.Join(err, db.Close())
}

type dreamPreview struct {
	store *v2bridge.Store
}

func (p dreamPreview) Store() storage.EngineStore { return p.store }

func (p dreamPreview) ListVaults(context.Context) ([]string, error) {
	return p.store.ListVaultNames()
}

func (dreamPreview) MergeDuplicates(context.Context, string, [8]byte, storage.DuplicateCluster) (int, error) {
	return 0, errors.New("cannot merge during a dream preview")
}

func printDreamReport(report *muninn.DreamReport, dryRun bool) {
	if dryRun {
		fmt.Println("[DRY RUN] No changes were written.")
		fmt.Println()
	}

	fmt.Printf("Dream completed in %s\n", report.TotalDuration.Round(100*time.Millisecond))
	fmt.Println()

	for _, r := range report.Reports {
		if r.Orient != nil && r.Orient.IsLegal {
			fmt.Printf("  %-16s  %d engrams (protected, skipped)\n", r.Vault, r.LegalSkipped)
			continue
		}

		scanned := 0
		if r.Orient != nil {
			scanned = r.Orient.EngramCount
		}

		fmt.Printf("  %-16s  scanned %d engrams", r.Vault, scanned)
		var changes []string
		if r.MergedEngrams > 0 {
			changes = append(changes, fmt.Sprintf("merged %d", r.MergedEngrams))
		}
		if r.InferredEdges > 0 {
			changes = append(changes, fmt.Sprintf("inferred %d edges", r.InferredEdges))
		}
		if len(changes) > 0 {
			fmt.Printf("  (%s)", strings.Join(changes, ", "))
		}
		fmt.Println()
	}

	if len(report.Skipped) > 0 {
		fmt.Printf("\nSkipped (legal): %s\n", strings.Join(report.Skipped, ", "))
	}
}
