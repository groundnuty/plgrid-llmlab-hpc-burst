package main

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// cmdSupervise is the supervisor's body, started by up as a detached process and not listed in the
// usage: it keeps the controllers running and restarts any that exits, until it gets SIGTERM.
func cmdSupervise(ctx context.Context, args []string, _, stderr io.Writer) int {
	fs := flags("supervise", stderr)
	var o launcher.SuperviseOptions
	var sd string
	var handoffFD int
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.IntVar(&handoffFD, "handoff-fd", 0, "descriptor of the pipe on which up confirms that it has recorded this process (required; only up starts a supervisor)")
	if code, done := parse(fs, args); done {
		return code
	}
	if handoffFD == 0 {
		fmt.Fprintln(stderr, "supervise: --handoff-fd is required: only hpcburst up starts a supervisor")
		return exitUsage
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	if o.Handoff, err = launcher.OpenHandoff(handoffFD); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	if err := launcher.Supervise(ctx, o); err != nil {
		return fail(stderr, err)
	}
	return exitOK
}

// printSupervision writes what status found about the supervisor and the processes it keeps.
func printSupervision(w io.Writer, r *launcher.StatusReport) {
	// A stack that needs a frps and records none (HBEP-11, #834) says so where the supervised frps's line would be.
	defer func() {
		if r.FrpsAbsent != "" {
			fmt.Fprintf(w, "supervised frps: absent (%s)\n", r.FrpsAbsent)
		}
	}()
	if r.Supervisor == nil {
		if r.Version != "" {
			fmt.Fprintln(w, "controllers: none (no controller binary was found when the host started)")
		}
		return
	}
	line := fmt.Sprintf("supervisor pid %d: running=%v", r.Supervisor.PID, r.Supervisor.Running)
	if r.Supervisor.Detail != "" {
		line += " (" + r.Supervisor.Detail + ")"
	}
	fmt.Fprintln(w, line)
	for _, c := range r.Controllers {
		line := fmt.Sprintf("supervised %s: running=%v pid %d, %s, restarts %d", c.Name, c.Running, c.PID, c.State, c.Restarts)
		if c.HealthzOK != nil {
			line += fmt.Sprintf(", GET /healthz on %s: %v", c.Health, *c.HealthzOK)
		}
		if c.PingOK != nil {
			// The relay keeper (HBEP-11): its ping, and the E it answered with.
			line += fmt.Sprintf(", ping on %s: %v", c.HealthSocket, *c.PingOK)
			if *c.PingOK {
				line += fmt.Sprintf(", E %d", c.KeeperEpoch)
			}
		}
		if c.ReadyzOK != nil {
			// The state is empty when the readiness could not be read at all.
			line += ", readiness: " + cmp.Or(c.ReadyzState, "not read")
		}
		// A tunnel process's open files (HBEP-11, #431): the reading, or that it could not be read.
		// An unknown is never shown as a number.
		if of := c.OpenFiles; of != nil {
			line += fmt.Sprintf(", open files %d in use, soft limit %s, hard limit %s", of.InUse, of.Soft, of.Hard)
		} else if c.OpenFilesUnknown != "" {
			line += ", open files unknown (" + c.OpenFilesUnknown + ")"
		}
		// The durable log (HBEP-8): each stream's bytes and messages, against its cap.
		for _, st := range c.Streams {
			line += fmt.Sprintf(", %s %d messages %d bytes (cap %d)", st.Name, st.Messages, st.Bytes, st.MaxBytes)
		}
		if c.Degraded != "" {
			line += ", degraded: " + c.Degraded
		}
		if c.UsageState == launcher.UsageUnknown {
			line += ", usage state unknown"
		}
		if c.LastExit != nil {
			line += fmt.Sprintf(", last exit %q (code %d) at %s", c.LastExit.Detail, c.LastExit.Code, c.LastExit.At.Format("15:04:05"))
		}
		fmt.Fprintln(w, line)
		printFrontClient(w, c)
	}
}

// printFrontClient prints the front's client keys and its keyless probe (HBEP-11; #834): one line each, for
// the front only, and none when no front is configured. A front whose /healthz states no keys member (one
// built before v0.1.0-alpha.6) gets launcher.KeysNotReported in place of the keys line.
func printFrontClient(w io.Writer, c launcher.EntryHealth) {
	if k := c.Keys; k != nil {
		line := fmt.Sprintf("front client keys: generation %d, %d in force (sha256 %.12s), %d reloads tried", k.Generation, k.Count, k.SHA256, k.Attempts)
		if k.LastError != "" {
			line += fmt.Sprintf(", the last refused: %s", k.LastError)
		}
		fmt.Fprintln(w, line)
	} else if c.KeysNote != "" {
		fmt.Fprintf(w, "front client %s\n", c.KeysNote)
	}
	p := c.ClientProbe
	switch {
	case p == nil:
	case p.Skipped != "":
		fmt.Fprintf(w, "front client: keyless probe not made (%s)\n", p.Skipped)
	case p.Status == http.StatusUnauthorized:
		fmt.Fprintf(w, "front client %s: keyless %d\n", p.Addr, p.Status)
	case p.Status == http.StatusOK:
		fmt.Fprintf(w, "front client %s: keyless %d: CLIENT KEYS ARE NOT ENFORCED\n", p.Addr, p.Status)
	case p.Status != 0:
		fmt.Fprintf(w, "front client %s: keyless %d, want 401\n", p.Addr, p.Status)
	default:
		fmt.Fprintf(w, "front client %s: keyless probe failed: %s\n", p.Addr, p.Error)
	}
}
