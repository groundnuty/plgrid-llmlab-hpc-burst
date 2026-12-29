package main

// hpcburst logs prune (HBEP-11, Single-user host; beta, proposed; #834; amended 2026-12-29): removes the
// rotated process logs older than --older-than, and with --audit the API server's rotated audit files whose
// newest entry is older than the stack's latest grant end, after their count is typed at a terminal. The
// rules, the output and the exit codes are internal/logprune's; this reads the flags, builds the API client
// as can-submit does, and says whether stdin and stdout are both terminals (bothTerminals).

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/term"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/logprune"
)

const logsUsage = `usage:
  hpcburst logs prune --older-than D [--audit] [--state-dir DIR] [--json]

prune removes the rotated process logs in the state directory's logs/ whose name's time and modification time
are both older than D, a Go duration (720h) or a number of days (30d), at least 1h: <name>.log.<time>.gz, and frp's
earlier frps.<time>.log and frps-bulk.<time>.log. It never removes a live log, a temporary file, an audit file, a
symbolic link or any other name. With --audit it acts on the API server's rotated audit files only, audit-<time>.log.gz
whose newest entry is older than the latest grant end of the stack's Providers, and removes them only after you type
their count at a terminal; --audit --json lists them and removes nothing. Exit: 0 done, nothing to remove included;
1 a removal failed; 2 usage; 3 refused (no terminal, a count not confirmed, or the grant's end not known).`

type logsPruneFlags struct {
	olderThan, stateDir string
	audit, asJSON       bool
}

func (a *logsPruneFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&a.olderThan, "older-than", "", "remove what is older than this: a Go duration (720h) or a number of days (30d), at least 1h (required)")
	fs.BoolVar(&a.audit, "audit", false, "act on the API server's rotated audit files only, those whose newest entry is older than the latest grant end of the stack's Providers; removed only after their count is typed at a terminal")
	fs.StringVar(&a.stateDir, "state-dir", "", stateDirUsage)
	fs.BoolVar(&a.asJSON, "json", false, "print the report as JSON (with --audit: list only, remove nothing)")
}

func cmdLogs(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help") {
		fs := flag.NewFlagSet("logs", flag.ContinueOnError)
		fs.SetOutput(stdout)
		new(logsPruneFlags).register(fs)
		fmt.Fprintln(stdout, logsUsage)
		fs.PrintDefaults()
		return exitOK
	}
	if len(args) == 0 || args[0] != "prune" {
		fmt.Fprintln(stderr, logsUsage)
		return exitUsage
	}
	fs := flags("logs prune", stderr)
	fs.Usage = func() { fmt.Fprintln(stderr, logsUsage); fs.PrintDefaults() }
	var a logsPruneFlags
	a.register(fs)
	if code, done := parse(fs, args[1:]); done {
		return code
	}
	if a.olderThan == "" {
		fmt.Fprintln(stderr, "hpcburst logs prune: --older-than is required")
		return exitUsage
	}
	age, err := logprune.ParseAge(a.olderThan)
	if err != nil {
		fmt.Fprintf(stderr, "hpcburst logs prune: --older-than: %v\n", err)
		return exitUsage
	}
	dir, err := stateDir(a.stateDir)
	if err != nil {
		fmt.Fprintf(stderr, "hpcburst logs prune: %v\n", err)
		return exitUsage
	}
	in := logprune.Input{StateDir: dir, OlderThan: age, Audit: a.audit, JSON: a.asJSON, Now: time.Now(),
		Terminal: bothTerminals(term.IsTerminal, os.Stdin, stdout), In: os.Stdin}
	if a.audit {
		// The stack's own API, with its admin kubeconfig and the production scheme, as can-submit reads it.
		in.GrantEnd = func(ctx context.Context) (time.Time, error) {
			c, err := canSubmitClient(filepath.Join(dir, "kubeconfig"))
			if err != nil {
				return time.Time{}, fmt.Errorf("the Providers could not be read (the stack down, or its API not answering): %w", err)
			}
			return logprune.LatestGrantEnd(ctx, c)
		}
	}
	return logprune.Run(ctx, in, stdout, stderr)
}
