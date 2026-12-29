package main

// hpcburst restart front: the supervised front restarted alone (HBEP-10, Client keys and the front's restart;
// HBEP-11, the launcher; #834, amended 2026-12-29). The work is internal/launcher/frontctl.go; this file is the
// command line, the front's own checks it is given (internal/front), and the report.

import (
	"context"
	"fmt"
	"io"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// restartUsage is the help of hpcburst restart.
const restartUsage = `usage: hpcburst restart front [--state-dir DIR] [--json]

Restarts the front the supervisor runs, alone. It first runs the front's own start-time checks of its
configuration, short of binding its ports, and reads the client keys file with the front's loader, and
refuses to stop the front when one fails. It then sends SIGTERM to the supervised front through a checked
pidfd, and SIGKILL after ` + "%s" + ` if it has not exited; the supervisor starts it again after its backoff,
and the command waits up to 2 minutes for a new process, /healthz healthy and a request with no key
answering 401.

The restart cuts the clients' streams and drops every Instance's frpc tunnel until each registers again.
A change to the client keys uses hpcburst keys reload, never a restart: the restart is for a change to the
front's configuration, or for a front that misbehaves.

Exit 0: the front is back. 1: a check failed and nothing was stopped, or the front came back unhealthy, or
exited again (it crashes at start). 2: no front is configured. 3: no host runs, the supervisor holds the
front in its backoff with no process to stop, or the wait ended with nothing known.`

func cmdRestart(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	usage := fmt.Sprintf(restartUsage, launcher.FrontTermGrace)
	if len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help") {
		args = []string{"front", "-h"}
	}
	if len(args) == 0 || args[0] != "front" {
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	fs := flags("restart front", stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, usage)
		fs.PrintDefaults()
	}
	var sd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args[1:]); done {
		return code
	}
	dir, err := stateDir(sd)
	if err != nil {
		return fail(stderr, err)
	}
	rep := launcher.RestartFront(ctx, launcher.RestartFrontOptions{StateDir: dir, Check: frontStartCheck, ClientAddr: frontClientAddr, Log: stderr})
	code := exitStopped
	switch rep.Outcome {
	case launcher.RestartDone:
		code = exitOK
	case launcher.RestartRefused, launcher.RestartFailed:
		code = exitFail
	case launcher.RestartNotConfigured:
		code = exitUsage
	}
	if asJSON {
		emitJSON(stdout, rep)
	} else if code == exitOK {
		fmt.Fprintf(stdout, "front restarted: pid %d is now pid %d; %s\n", rep.OldPID, rep.NewPID, rep.Detail)
		if rep.Killed {
			fmt.Fprintf(stdout, "the old front outlived its %s grace and was killed\n", launcher.FrontTermGrace)
		}
	}
	if code != exitOK {
		fmt.Fprintf(stderr, "hpcburst restart front: %s: %s\n", rep.Outcome, rep.Detail)
	}
	return code
}

// frontStartCheck is the front's own start-time checks for restart front: its configuration's loader, the
// checks Run starts with (front.CheckStart: the dial-home address for its mode, frps's addresses, the bulk
// path's settings), and the client keys file's loader.
func frontStartCheck(s launcher.FrontStart) error {
	cfg, err := front.LoadConfig(s.Config)
	if err != nil {
		return fmt.Errorf("the front's configuration: %w", err)
	}
	if err := front.CheckStart(cfg, agentapi.Host{StateDir: s.StateDir, PortBase: s.PortBase}, s.Mode, s.BulkPath); err != nil {
		return fmt.Errorf("the front's start-time checks of %s: %w", s.Config, err)
	}
	if _, err := front.ReadClientKeys(launcher.ResolveKeysFile(s.StateDir, cfg.ClientKeysFile)); err != nil {
		return err
	}
	return nil
}

// frontClientAddr is the front's client address from its configuration, by the front's own loader, its
// default applied (127.0.0.1:8000).
func frontClientAddr(config string) (string, error) {
	cfg, err := front.LoadConfig(config)
	if err != nil {
		return "", err
	}
	return cfg.ClientListen, nil
}

// frontKeysCheck reads the front's configuration and the client keys file it names with the front's own
// loaders, for up and upgrade's refusal (HBEP-11). Both refuse a keys file the loader rejects. A configuration
// the front's loader cannot read is a refusal for upgrade (strict), which would stop a running front to start
// one that fails on it (the science agent's ruling of 29 Dec 2026), and for up, which has no running front to
// protect, nothing here: up has already warned about it (frontClientListen).
func frontKeysCheck(strict bool) func(config, stateDir string) error {
	return func(config, stateDir string) error {
		cfg, err := front.LoadConfig(config)
		if err != nil {
			if strict {
				return fmt.Errorf("the front's configuration fails the front's own loader, so a front started on it would fail: %w; fix the configuration, then upgrade", err)
			}
			return nil
		}
		if _, err := front.ReadClientKeys(launcher.ResolveKeysFile(stateDir, cfg.ClientKeysFile)); err != nil {
			return fmt.Errorf("the front's client keys file fails the front's loader: %w; fix the file with hpcburst keys or an edit, since the front would fail its start on it", err)
		}
		return nil
	}
}
