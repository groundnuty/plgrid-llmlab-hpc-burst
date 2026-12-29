package launcher

// The front's client keys and its restart as launcher commands (HBEP-10, Client keys and the front's
// restart; HBEP-11, Single-user host, the launcher; #834, amended 2026-12-29). This package cannot import
// the front (internal/front), so what needs its loaders comes in from cmd/hpcburst: the keys file's
// loader, the front's own start-time checks, and its configuration's client address. What is here is the
// launcher's part: where the front's configuration is recorded, which process is the supervised front (a
// pidfd checked as the launcher's handles are, handle.go), the front's /healthz keys member, and the
// keyless probe of its client port.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// FrontConfigSource is where a command found the front's configuration.
type FrontConfigSource string

// The places HBEP-10 names, in its order.
const (
	FrontConfigFromFlag   FrontConfigSource = "--front-config"
	FrontConfigFromRecord FrontConfigSource = "the running host's record"
	FrontConfigFromLastUp FrontConfigSource = LastUpFileName
)

// ErrNoFrontConfig is FindFrontConfig's error when no front configuration is found: a usage error for
// hpcburst keys (exit 2).
var ErrNoFrontConfig = errors.New("no front configuration: give --front-config, or run the command against a state directory whose host was started with one (its record, or " + LastUpFileName + ")")

// FrontConfigFound is the front configuration a command reads, and the one the state directory's record
// says its running front was started with.
type FrontConfigFound struct {
	// Path is the configuration, absolute.
	Path   string            `json:"path"`
	Source FrontConfigSource `json:"source"`
	// Recorded is the front configuration in the state directory's record (state.json), absolute: the one
	// the supervised front runs with. Empty when there is no record or it names no front.
	Recorded string `json:"recorded,omitempty"`
	// StateDir is the state directory, absolute: a relative clientKeysFile is resolved against it, since
	// the supervisor runs the front there.
	StateDir string `json:"state_dir"`
}

// RecordedIsThis reports whether the recorded front reads this configuration: the same path, or the same
// file. A command given another configuration with --front-config signals no front (HBEP-10).
func (f FrontConfigFound) RecordedIsThis() bool {
	if f.Recorded == "" {
		return false
	}
	if f.Recorded == f.Path {
		return true
	}
	a, err1 := os.Stat(f.Recorded)
	b, err2 := os.Stat(f.Path)
	return err1 == nil && err2 == nil && os.SameFile(a, b)
}

// FindFrontConfig finds the front's configuration in HBEP-10's order: given (--front-config); else the
// state directory's record of up's front configuration; else the last start's options, last-up.json,
// which down keeps. ErrNoFrontConfig (wrapped) when there is none.
func FindFrontConfig(stateDir, given string) (FrontConfigFound, error) {
	l, err := newLayout(stateDir)
	if err != nil {
		return FrontConfigFound{}, err
	}
	found := FrontConfigFound{StateDir: l.dir}
	st, err := l.loadState()
	if err != nil {
		return found, err
	}
	if st != nil && st.FrontRun != nil {
		found.Recorded = st.FrontRun.Config
	}
	switch {
	case given != "":
		if found.Path, err = filepath.Abs(given); err != nil {
			return found, err
		}
		found.Source = FrontConfigFromFlag
		return found, nil
	case found.Recorded != "":
		found.Path, found.Source = found.Recorded, FrontConfigFromRecord
		return found, nil
	}
	lu, err := l.readLastUp()
	switch {
	case errors.Is(err, ErrNoLastUp):
		return found, fmt.Errorf("%w (state directory %s)", ErrNoFrontConfig, l.dir)
	case err != nil:
		return found, err
	case lu.FrontConfig == "":
		return found, fmt.Errorf("%w (state directory %s: its host was started with no front)", ErrNoFrontConfig, l.dir)
	}
	found.Path, found.Source = lu.FrontConfig, FrontConfigFromLastUp
	return found, nil
}

// ResolveKeysFile is the client keys file a configuration names, as the front opens it: a relative path is
// resolved against the state directory, where the supervisor runs the front (runner.start: Dir), so the
// commands and the front read one file (HBEP-10).
func ResolveKeysFile(stateDir, clientKeysFile string) string {
	if clientKeysFile == "" || filepath.IsAbs(clientKeysFile) {
		return clientKeysFile
	}
	return filepath.Join(stateDir, clientKeysFile)
}

// FrontKeys is the front's /healthz keys member (HBEP-8, Usage records): never a key or an ID.
type FrontKeys struct {
	Generation        uint64 `json:"generation"`
	LoadedAt          string `json:"loadedAt"`
	Count             int    `json:"count"`
	SHA256            string `json:"sha256"`
	Attempts          uint64 `json:"attempts"`
	LastAttemptAt     string `json:"lastAttemptAt"`
	LastAttemptSHA256 string `json:"lastAttemptSha256"`
	LastError         string `json:"lastError"`
}

// frontKeysOf reads the keys member from a /healthz body: nil when the body has none.
func frontKeysOf(body []byte) *FrontKeys {
	var b struct {
		Keys *FrontKeys `json:"keys"`
	}
	if json.Unmarshal(body, &b) != nil {
		return nil
	}
	return b.Keys
}

// readFrontKeys asks the front's /healthz once and returns its keys member, whatever the status (a front
// whose watches have not synced answers 503 with the member). An answer without the member is an error:
// a front that states no keys has not read them, or is a front built before the reload, which a SIGHUP
// would end.
func readFrontKeys(addr string) (*FrontKeys, error) {
	_, body, err := probeEndpoint(addr, "/healthz", healthzTimeout)
	if err != nil {
		return nil, err
	}
	k := frontKeysOf(body)
	if k == nil {
		return nil, errors.New("its /healthz answered without a keys member")
	}
	return k, nil
}

// supervisedFront is the front the supervisor runs, held through a pidfd that was checked to be the
// process the supervisor recorded (its boot and start time), alive, and the supervisor's child.
type supervisedFront struct {
	h      *procHandle
	entry  EntryRecord
	health string
}

// errNoFront is openSupervisedFront's error when no supervised front process runs.
var errNoFront = errors.New("no front is running")

// openSupervisedFront reads the state directory's record and the supervisor's, and takes a checked pidfd
// for the supervised front. The error wraps errNoFront when no front process runs: no record, no front in
// it, no supervisor, or a front entry with no process (its backoff) or whose process is gone.
func openSupervisedFront(l layout) (*supervisedFront, *State, error) {
	st, err := l.loadState()
	if err != nil {
		return nil, nil, err
	}
	if st == nil {
		return nil, nil, fmt.Errorf("%w: no host is recorded in %s", errNoFront, l.dir)
	}
	if st.FrontRun == nil {
		return nil, st, fmt.Errorf("%w: the host in %s was started with no front", errNoFront, l.dir)
	}
	var supRec *ProcRec
	for i := range st.Procs {
		if st.Procs[i].Name == supervisorName {
			supRec = &st.Procs[i]
		}
	}
	if supRec == nil {
		return nil, st, fmt.Errorf("%w: no supervisor is recorded in %s", errNoFront, l.dir)
	}
	if v, d := identify(*supRec); v != Ours {
		return nil, st, fmt.Errorf("%w: the supervisor (pid %d) is not running: %s", errNoFront, supRec.PID, d)
	}
	f, err := readSupervisorFile(l)
	if err != nil {
		return nil, st, fmt.Errorf("the supervisor's record of its processes: %w", err)
	}
	if f.Supervisor != *supRec {
		return nil, st, fmt.Errorf("%s was written by another supervisor (pid %d), not the recorded one (pid %d)", l.supervisorFile(), f.Supervisor.PID, supRec.PID)
	}
	for _, e := range f.Entries {
		if e.Name != frontEntryName {
			continue
		}
		if e.Proc == nil {
			why := "never started"
			if e.LastExit != nil {
				why = fmt.Sprintf("last exit %q at %s", e.LastExit.Detail, e.LastExit.At.Format(time.RFC3339))
			}
			return nil, st, fmt.Errorf("%w: the supervisor holds the front in its %s state with no process (%s)", errNoFront, e.State, why)
		}
		h, v, d := openRec(*e.Proc)
		if v != Ours {
			return nil, st, fmt.Errorf("%w: the recorded front (pid %d) is not running: %s", errNoFront, e.Proc.PID, d)
		}
		ps, v, d := h.check()
		if v != Ours {
			h.Close()
			return nil, st, fmt.Errorf("%w: the recorded front (pid %d) is not running: %s", errNoFront, e.Proc.PID, d)
		}
		if ps.PPID != supRec.PID {
			h.Close()
			return nil, st, fmt.Errorf("the recorded front (pid %d) is not a child of the supervisor (pid %d): its parent is pid %d", e.Proc.PID, supRec.PID, ps.PPID)
		}
		return &supervisedFront{h: h, entry: e, health: e.Health}, st, nil
	}
	return nil, st, fmt.Errorf("%w: the supervisor's record has no front", errNoFront)
}

// signal sends sig through the held pidfd, after checking once more that it is the recorded process.
func (f *supervisedFront) signal(sig syscall.Signal) error {
	sent, err := signalHandle(f.h, sig)
	switch {
	case err != nil:
		return err
	case !sent:
		return fmt.Errorf("%w: the front (pid %d) exited before the signal", errNoFront, f.h.rec.PID)
	}
	return nil
}

// ReloadOutcome is how a reload ended: hpcburst keys exits 0, 1 and 3 for them (HBEP-10).
type ReloadOutcome string

const (
	ReloadLoaded  ReloadOutcome = "loaded"
	ReloadRefused ReloadOutcome = "refused"
	ReloadUnknown ReloadOutcome = "unknown"
)

// DefaultReloadWait is the reload's wait, for /healthz's keys and for its own attempt (HBEP-10: "within
// its 30 s").
const DefaultReloadWait = 30 * time.Second

// ReloadOptions are the inputs of ReloadFrontKeys.
type ReloadOptions struct {
	StateDir string
	// SHA256 is the sha256 (hex) of the keys file as the caller holds it under its lock: the reload waits
	// for an attempt that read exactly these bytes.
	SHA256 string
	// Wait bounds the whole reload; 0 is DefaultReloadWait. Poll is how often /healthz is asked; 0 is
	// 100 ms.
	Wait, Poll time.Duration
}

// ReloadResult is a reload's outcome, with the keys member it was judged by.
type ReloadResult struct {
	Outcome ReloadOutcome `json:"outcome"`
	// NotRunning is true when the outcome is unknown because no front runs at all: the edit then takes
	// effect at the front's next start.
	NotRunning bool `json:"not_running,omitempty"`
	// OtherConfig is true when nothing was signalled because the host's record names another front
	// configuration than the one the command found.
	OtherConfig bool       `json:"other_config,omitempty"`
	PID         int        `json:"pid,omitempty"`
	Before      *FrontKeys `json:"before,omitempty"`
	After       *FrontKeys `json:"after,omitempty"`
	// Detail says why the outcome is unknown, or what the front refused (its lastError, fixed words).
	Detail string `json:"detail,omitempty"`
}

// ReloadFrontKeys is the reload of HBEP-10: it waits, within its wait, until the front's /healthz answers
// with keys, so the front has read its keys and catches the signal; reads keys.attempts; takes a pidfd for
// the supervised front, checked to be the recorded process and alive; sends SIGHUP through it; and waits
// for an attempt past the count it read whose lastAttemptSha256 is o.SHA256. An attempt that read other
// bytes is not its own, and it waits on. Loaded when that attempt took (generation advanced, sha256 the
// file's), refused when the front refused it, unknown otherwise. It never signals a front that has not
// answered with keys: a front built before the reload would end on a SIGHUP. The caller decides first
// whether the running front reads its configuration at all.
func ReloadFrontKeys(ctx context.Context, o ReloadOptions) ReloadResult {
	if o.Wait <= 0 {
		o.Wait = DefaultReloadWait
	}
	if o.Poll <= 0 {
		o.Poll = 100 * time.Millisecond
	}
	unknown := func(format string, a ...any) ReloadResult {
		return ReloadResult{Outcome: ReloadUnknown, Detail: fmt.Sprintf(format, a...)}
	}
	if o.SHA256 == "" {
		return unknown("no sha256 of the keys file was given, so no attempt can be matched to it")
	}
	l, err := newLayout(o.StateDir)
	if err != nil {
		return unknown("%v", err)
	}
	st, err := l.loadState()
	switch {
	case err != nil:
		return unknown("the host's record: %v", err)
	case st == nil || st.FrontRun == nil:
		r := unknown("no front is running from %s", l.dir)
		r.NotRunning = true
		return r
	}
	// The front is opened, and its handle held, before anything is read of it: every /healthz answer the command
	// trusts is one its process gives while it holds the address, so a front that exits or is replaced meanwhile is
	// never signalled on another's answer, nor judged by another's counter. A front that is not running (its
	// supervisor gone, held in its backoff with no process, or its process gone) reads the file at its next start:
	// the command says so at once, never after the wait (HBEP-10).
	f, _, err := openSupervisedFront(l)
	if err != nil {
		r := unknown("%v: nothing was signalled", err)
		r.NotRunning = errors.Is(err, errNoFront)
		return r
	}
	defer f.h.Close()
	addr := st.Ports.FrontHealthAddr()
	// gone says the held front exited or was replaced: one that starts again reads the file at its start.
	gone := func(when string) ReloadResult {
		r := unknown("the front (pid %d) exited %s: one that starts again reads the file at its start", f.h.rec.PID, when)
		r.NotRunning, r.PID = true, f.h.rec.PID
		return r
	}
	// ownKeys reads /healthz's keys and keeps them only while the held front runs and holds the address.
	// The address is checked before the read and after it, as status checks its reads: a listener that answered
	// and let go of the address before the held front took it is never taken for the front.
	ownKeys := func() (*FrontKeys, bool, error) {
		owned := func() error {
			if own, oerr := addrOwned(f.h, addr); oerr != nil || !own {
				return fmt.Errorf("pid %d did not hold %s", f.h.rec.PID, addr)
			}
			return nil
		}
		if exited, _ := f.h.exited(); exited {
			return nil, true, nil
		}
		if err := owned(); err != nil {
			return nil, false, err
		}
		k, err := readFrontKeys(addr)
		if exited, _ := f.h.exited(); exited {
			return nil, true, nil
		}
		if err != nil {
			return nil, false, err
		}
		if err := owned(); err != nil {
			return nil, false, err
		}
		return k, false, nil
	}
	deadline := time.Now().Add(o.Wait)
	sleep := func() bool {
		if time.Now().Add(o.Poll).After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(o.Poll):
			return true
		}
	}
	var before *FrontKeys
	var lastErr error
	for {
		k, exited, err := ownKeys()
		if exited {
			return gone("before its /healthz answered with its keys, and nothing was signalled")
		}
		if before, lastErr = k, err; lastErr == nil {
			break
		}
		if !sleep() {
			return unknown("the front's /healthz on %s did not answer with its keys within %s (%v): nothing was signalled", addr, o.Wait, lastErr)
		}
	}
	if err := f.signal(syscall.SIGHUP); err != nil {
		r := unknown("SIGHUP to the front (pid %d): %v", f.h.rec.PID, err)
		r.Before, r.PID = before, f.h.rec.PID
		return r
	}
	res := ReloadResult{PID: f.h.rec.PID, Before: before}
	for {
		k, exited, err := ownKeys()
		if exited {
			r := gone("after the signal")
			r.Before, r.After = before, res.After
			return r
		}
		if err == nil {
			res.After = k
			if k.Attempts > before.Attempts && k.LastAttemptSHA256 == o.SHA256 {
				switch {
				case k.LastError != "":
					res.Outcome, res.Detail = ReloadRefused, k.LastError
					return res
				case k.Generation > before.Generation && k.SHA256 == o.SHA256:
					res.Outcome = ReloadLoaded
					return res
				}
			}
		} else {
			lastErr = err
		}
		if !sleep() {
			res.Outcome = ReloadUnknown
			res.Detail = fmt.Sprintf("no reload attempt that read the file came within %s (the front may never have had the signal, or reads another file)", o.Wait)
			if err != nil {
				res.Detail += fmt.Sprintf("; its /healthz last answered: %v", lastErr)
			}
			return res
		}
	}
}

// FrontStart is what the front would start with, for its start-time checks: its configuration, the state
// directory and the port base of the host, the dial-home mode and the bulk path choice, from the record.
type FrontStart struct {
	Config   string
	StateDir string
	PortBase int
	Mode     string
	BulkPath bool
}

// RestartOutcome is how hpcburst restart front ended (HBEP-10): exit 0 restarted; 1 refused or failed; 2
// not configured; 3 unknown.
type RestartOutcome string

const (
	RestartDone          RestartOutcome = "restarted"
	RestartRefused       RestartOutcome = "refused"
	RestartFailed        RestartOutcome = "failed"
	RestartUnknown       RestartOutcome = "unknown"
	RestartNotConfigured RestartOutcome = "not_configured"
)

// DefaultRestartWait is how long restart front waits for the front to come back (HBEP-10: 2 minutes).
const DefaultRestartWait = 2 * time.Minute

// RestartFrontOptions are the inputs of RestartFront.
type RestartFrontOptions struct {
	StateDir string
	// Check runs the front's own start-time checks of its configuration, short of binding its ports, and
	// the keys file's loader (cmd/hpcburst fills it from internal/front). An error refuses the restart.
	Check func(FrontStart) error
	// ClientAddr is the front's client address from its configuration, by the front's own loader; the
	// keyless probe dials it (unspecified hosts on loopback).
	ClientAddr func(config string) (string, error)
	// Grace is how long the stopped front may take to exit before SIGKILL; 0 is FrontTermGrace, the
	// supervisor's own grace on down. Wait bounds the wait for it to come back; 0 is DefaultRestartWait.
	Grace, Wait time.Duration
	Log         io.Writer
}

// defaults sets the grace to FrontTermGrace and the wait to DefaultRestartWait where they are unset.
func (o *RestartFrontOptions) defaults() {
	if o.Grace <= 0 {
		o.Grace = FrontTermGrace
	}
	if o.Wait <= 0 {
		o.Wait = DefaultRestartWait
	}
}

// RestartFrontReport is restart front's outcome.
type RestartFrontReport struct {
	Outcome RestartOutcome `json:"outcome"`
	Detail  string         `json:"detail,omitempty"`
	OldPID  int            `json:"old_pid,omitempty"`
	NewPID  int            `json:"new_pid,omitempty"`
	// Killed is true when the front outlived its grace and was sent SIGKILL.
	Killed   bool        `json:"killed,omitempty"`
	Restarts int         `json:"restarts"`
	LastExit *ExitRecord `json:"last_exit,omitempty"`
	// Probe is the keyless probe's status on the new front, 0 when none was made.
	Probe int `json:"keyless_probe,omitempty"`
}

// RestartFront restarts the supervised front alone (HBEP-10; HBEP-11): it runs the front's own start-time
// checks and the keys file's loader first and refuses to stop the front when one fails; reads the
// supervisor's record of the front; sends SIGTERM through a pidfd checked as the launcher's handles are,
// and SIGKILL through the same pidfd if the front has not exited within the grace, since the supervisor
// kills only on its own stop; then waits for a new process, /healthz healthy and the keyless probe's 401.
// It cuts the clients' streams and drops every Instance's frpc tunnel until each registers again.
func RestartFront(ctx context.Context, o RestartFrontOptions) RestartFrontReport {
	o.defaults()
	rep := RestartFrontReport{}
	end := func(out RestartOutcome, format string, a ...any) RestartFrontReport {
		rep.Outcome, rep.Detail = out, fmt.Sprintf(format, a...)
		return rep
	}
	l, err := newLayout(o.StateDir)
	if err != nil {
		return end(RestartUnknown, "%v", err)
	}
	st, err := l.loadState()
	switch {
	case err != nil:
		return end(RestartUnknown, "the host's record: %v", err)
	case st == nil:
		return end(RestartUnknown, "no host runs from %s", l.dir)
	case st.FrontRun == nil:
		return end(RestartNotConfigured, "the host in %s runs no front: it was started without --front-config", l.dir)
	}
	if o.Check != nil {
		if err := o.Check(FrontStart{Config: st.FrontRun.Config, StateDir: l.dir, PortBase: st.Ports.Base(), Mode: st.Front.Mode, BulkPath: st.BulkPath}); err != nil {
			return end(RestartRefused, "the front was not stopped, since it would not start again: %v", err)
		}
	}
	f, _, err := openSupervisedFront(l)
	if err != nil {
		return end(RestartUnknown, "%v: nothing was stopped", err)
	}
	defer f.h.Close()
	old := f.h.rec
	rep.OldPID, rep.Restarts, rep.LastExit = old.PID, f.entry.Restarts, f.entry.LastExit
	restarts0 := f.entry.Restarts
	signalled := time.Now()
	if err := f.signal(syscall.SIGTERM); err != nil {
		return end(RestartUnknown, "SIGTERM to the front (pid %d): %v", old.PID, err)
	}
	logf(o.Log, "front (pid %d): SIGTERM sent; waiting up to %s for it to exit", old.PID, o.Grace)
	if !waitExited(ctx, []*procHandle{f.h}, o.Grace) {
		if ctx.Err() != nil {
			// Interrupted within the grace: the front is stopping as on down, cutting its requests and closing its usage
			// sink, and is never killed before its grace (HBEP-10); the supervisor starts it again.
			return end(RestartUnknown, "interrupted while the front (pid %d) stops after SIGTERM: it was not killed, it stops as on down, and the supervisor starts it again", old.PID)
		}
		logf(o.Log, "front (pid %d) is still running %s after SIGTERM: sending SIGKILL", old.PID, o.Grace)
		if _, err := signalHandle(f.h, syscall.SIGKILL); err != nil {
			return end(RestartUnknown, "SIGKILL to the front (pid %d): %v", old.PID, err)
		}
		rep.Killed = true
		if !waitExited(ctx, []*procHandle{f.h}, killWait) {
			return end(RestartUnknown, "the front (pid %d) is still alive %s after SIGKILL", old.PID, killWait)
		}
	}
	logf(o.Log, "front (pid %d) has exited; waiting up to %s for the supervisor to start it again", old.PID, o.Wait)
	deadline := time.Now().Add(o.Wait)
	var cameBack bool
	var why string
	for {
		sf, err := readSupervisorFile(l)
		if err == nil {
			for _, e := range sf.Entries {
				if e.Name != frontEntryName {
					continue
				}
				rep.Restarts, rep.LastExit = e.Restarts, e.LastExit
				// More restarts than one since the signal, and its last exit after it: the new front exited
				// again, so it crashes at start.
				if e.Restarts-restarts0 > 1 && e.LastExit != nil && e.LastExit.At.After(signalled) {
					return end(RestartFailed, "the restarted front exited again (%d restarts since the signal; last exit %q, code %d, at %s): it crashes at start; its log is %s",
						e.Restarts-restarts0, e.LastExit.Detail, e.LastExit.Code, e.LastExit.At.Format(time.RFC3339), l.childLog(frontEntryName))
				}
				if e.Proc == nil || (e.Proc.PID == old.PID && e.Proc.StartTicks == old.StartTicks) {
					continue
				}
				nh, v, _ := openRec(*e.Proc)
				if v != Ours || nh == nil {
					if nh != nil {
						nh.Close()
					}
					continue
				}
				cameBack, rep.NewPID = true, e.Proc.PID
				// Every answer is the new front's: it holds its /healthz address before and after that answer, and
				// its client port before and after the keyless probe, and still runs after both, so another process
				// on those ports, or one that let go of them, is never taken for it.
				w := newFrontAnswers(nh, e.Proc.PID, e.Health, o.ClientAddr, st.FrontRun.Config)
				nh.Close()
				if w.why != "" {
					why = w.why
					continue
				}
				code, perr := w.code, w.err
				switch {
				case perr != nil:
					why = perr.Error()
				case code == http.StatusUnauthorized:
					rep.Probe = code
					return end(RestartDone, "the front is back as pid %d: /healthz healthy, and a request with no key answered 401", e.Proc.PID)
				default:
					rep.Probe = code
					return end(RestartFailed, "the front came back as pid %d, but a request with no key answered %d, not 401%s", e.Proc.PID, code, notEnforced(code))
				}
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cameBack {
		return end(RestartFailed, "the front came back as pid %d, but within %s it did not become healthy: %s", rep.NewPID, o.Wait, why)
	}
	return end(RestartUnknown, "the front did not come back as a new process within %s; nothing more is known (supervisor record: %d restarts)", o.Wait, rep.Restarts)
}

// frontHealthy is restart front's reading of the new front's /healthz: 200, and keys with at least one key
// in force (HBEP-11: keys missing, or a count below 1, is unhealthy).
func frontHealthy(addr string) (bool, string) {
	body, err := healthz(addr, healthzTimeout)
	if err != nil {
		return false, fmt.Sprintf("GET /healthz on %s: %v", addr, err)
	}
	k := frontKeysOf(body)
	switch {
	case k == nil:
		return false, fmt.Sprintf("/healthz on %s has no keys member", addr)
	case k.Count < 1:
		return false, fmt.Sprintf("/healthz on %s says %d keys are in force", addr, k.Count)
	}
	return true, ""
}

func notEnforced(code int) string {
	if code == http.StatusOK {
		return ": client keys are not enforced"
	}
	return ""
}

// KeylessProbeTimeout bounds the keyless probe: one GET, no retry (HBEP-11).
const KeylessProbeTimeout = 5 * time.Second

// keylessProbe resolves the front's client address and probes it once.
func keylessProbe(clientAddr func(string) (string, error), config string) (int, error) {
	if clientAddr == nil {
		return 0, errors.New("no reader of the front's configuration was given, so its client address is unknown")
	}
	addr, err := clientAddr(config)
	if err != nil {
		return 0, fmt.Errorf("the front's client address, from %s: %w", config, err)
	}
	return KeylessProbe(addr)
}

// ProbeAddr is the address the keyless probe dials for a client address as configured: an unspecified host
// (0.0.0.0, ::, or none) is dialled on the matching loopback address, 127.0.0.1 for 0.0.0.0 and for none,
// ::1 for ::.
func ProbeAddr(clientListen string) (string, error) {
	host, port, err := net.SplitHostPort(clientListen)
	if err != nil {
		return "", fmt.Errorf("client address %q: %w", clientListen, err)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return "", fmt.Errorf("client address %q: port %q", clientListen, port)
	}
	if host == "" {
		return net.JoinHostPort("127.0.0.1", port), nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		if ip.To4() != nil {
			return net.JoinHostPort("127.0.0.1", port), nil
		}
		return net.JoinHostPort("::1", port), nil
	}
	return clientListen, nil
}

// KeylessProbe sends GET /v1/models with no key to the front's client address (as configured; ProbeAddr
// picks the address dialled), once, within KeylessProbeTimeout, with no proxy and no redirect followed,
// and returns the status. 401 means client keys are enforced (HBEP-11). The answer may write an
// unauthenticated usage record.
func KeylessProbe(clientListen string) (int, error) {
	addr, err := ProbeAddr(clientListen)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), KeylessProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/models", nil)
	if err != nil {
		return 0, err
	}
	c := &http.Client{
		Timeout:       KeylessProbeTimeout,
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, healthzBodyLimit))
	resp.Body.Close()
	return resp.StatusCode, nil
}

// FrontRunning says whether the state directory's supervised front runs now, checked as a reload checks it (its
// supervisor running, its process the recorded one). known is false when that could not be told, and why says
// what was found either way.
func FrontRunning(stateDir string) (running, known bool, why string) {
	l, err := newLayout(stateDir)
	if err != nil {
		return false, false, err.Error()
	}
	f, _, err := openSupervisedFront(l)
	if err != nil {
		return false, errors.Is(err, errNoFront), err.Error()
	}
	f.h.Close()
	return true, true, ""
}

// frontAnswers is what restart front read of the new front: the keyless probe's answer, or why the new front's
// answers could not yet be taken as its own.
type frontAnswers struct {
	code int
	err  error
	why  string
}

// newFrontAnswers reads the new front's /healthz and makes the keyless probe, each only while the held process runs
// and holds the address it is read on, checked before and after the read.
func newFrontAnswers(nh *procHandle, pid int, health string, clientAddr func(string) (string, error), config string) frontAnswers {
	holds := func() string {
		if exited, _ := nh.exited(); exited {
			return fmt.Sprintf("the new front (pid %d) exited", pid)
		}
		if own, err := addrOwned(nh, health); err != nil || !own {
			return fmt.Sprintf("pid %d did not hold %s", pid, health)
		}
		return ""
	}
	if w := holds(); w != "" {
		return frontAnswers{why: w}
	}
	if ok, w := frontHealthy(health); !ok {
		return frontAnswers{why: w}
	}
	if w := holds(); w != "" {
		return frontAnswers{why: w}
	}
	if clientAddr == nil {
		return frontAnswers{err: errors.New("no reader of the front's configuration was given, so its client address is unknown")}
	}
	addr, err := clientAddr(config)
	if err != nil {
		return frontAnswers{err: fmt.Errorf("the front's client address, from %s: %w", config, err)}
	}
	port := 0
	if _, p, perr := net.SplitHostPort(addr); perr == nil {
		port, _ = strconv.Atoi(p)
	}
	clientHeld := func() string {
		if own, oerr := portOwned(nh, port); oerr != nil || !own {
			return fmt.Sprintf("pid %d did not hold the client port %d", pid, port)
		}
		return ""
	}
	if w := clientHeld(); w != "" {
		return frontAnswers{why: w}
	}
	code, perr := KeylessProbe(addr)
	if w := holds(); w != "" {
		return frontAnswers{why: w}
	}
	if w := clientHeld(); w != "" {
		return frontAnswers{why: w}
	}
	return frontAnswers{code: code, err: perr}
}
