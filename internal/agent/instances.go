package agent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The Instances the agent holds, and each one's own places.
//
// In single mode (a desired state with Instance, today's form) the agent holds at most one, a.inst, whose files are
// flat in the agent's run, log and home directories and whose serving path is the agent's own forwarder, exactly as
// before.
//
// In list mode (a desired state with Instances; HBEP-259, phase 1) it holds a.listed, one Instance per listed UID,
// each in a namespace of its own (ownSpace), with its own forwarder, readiness endpoint and tunnel. The code that runs
// an Instance asks the accessors below for its places, and never names an agent-wide directory, forwarder or readiness
// endpoint itself. The two modes never hold Instances at once: a switch replaces the other mode's Instances once
// their processes are gone, as a new UID replaces the Instance in single mode.

// ownSpace is a list-mode Instance's own namespace (HBEP-259, phase 1: its run directory, sockets, logs, chat
// template, router and home under <runDir>/<instance UID>/), so two Instances' worker-0 never meet.
type ownSpace struct {
	// dir is <runDir>/<UID>, the agent's own and bound into no container: the Instance's serving socket and its
	// tunnel's files are in it.
	dir string
	// run is <dir>/run, the Instance's run directory, bound at agentapi.ContainerRunDir into its workers: its engines'
	// sockets, its chat template and its router's files.
	run string
	// home is <dir>/home, the Instance's engine home: a sibling of run, so inside no directory bound into a
	// container, and the engine cannot replace it with a symlink a later launch would bind (#828's review).
	home string
	// logs is <logDir>/<UID>, where the Instance's engine logs go: the log directory is the Allocation's directory in
	// production, which outlives the job's run directory, as the flat layout's logs do.
	logs string
	// fwd serves the Instance's path on <dir>/serve.sock; nil for an Instance refused at its start.
	fwd *Forwarder
	// ready is the Instance's readiness endpoint, bound at its first router start (router.go).
	ready *Readiness
}

// listRunDirName and listHomeDirName are the run directory and the engine home in a list-mode Instance's own
// directory.
const (
	listRunDirName  = "run"
	listHomeDirName = "home"
)

// holds reports whether the agent still holds in, an Instance it runs or last ran: an event of an Instance it no
// longer holds is stale.
func (a *Agent) holds(in *instance) bool {
	return in != nil && (a.inst == in || slices.Contains(a.listed, in))
}

// instances returns every Instance the agent holds, in the order of its reports.
func (a *Agent) instances() []*instance {
	if a.inst == nil {
		return a.listed
	}
	return append([]*instance{a.inst}, a.listed...)
}

// anyLive reports whether a process of any Instance the agent holds may still run.
func (a *Agent) anyLive() bool { return anyLive(a.instances()) }

func anyLive(ins []*instance) bool {
	for _, in := range ins {
		if in.anyLive() {
			return true
		}
	}
	return false
}

// instanceOf returns the Instance whose worker w is, or nil when no Instance the agent holds has it.
func (a *Agent) instanceOf(w *worker) *instance {
	for _, in := range a.instances() {
		for _, x := range in.workers {
			if x == w {
				return in
			}
		}
	}
	return nil
}

// listedByUID returns the list-mode Instance with uid, or nil.
func (a *Agent) listedByUID(uid string) *instance {
	for _, in := range a.listed {
		if in.uid == uid {
			return in
		}
	}
	return nil
}

// runDir is the Instance's run directory: its engines' sockets, its chat template and its router's files. It is
// bound into the Instance's workers at agentapi.ContainerRunDir.
func (a *Agent) runDir(in *instance) string {
	if in != nil && in.own != nil {
		return in.own.run
	}
	return a.o.RunDir
}

// logDir is where the Instance's engine logs are written.
func (a *Agent) logDir(in *instance) string {
	if in != nil && in.own != nil {
		return in.own.logs
	}
	return a.o.LogDir
}

// homeDir is the Instance's engine home (ensureEngineHome; WorkerExec.HomeDir).
func (a *Agent) homeDir(in *instance) string {
	if in != nil && in.own != nil {
		return in.own.home
	}
	return a.o.HomeDir
}

// fwdOf is the forwarder that serves the Instance's path: nil for a list-mode Instance refused at its start.
func (a *Agent) fwdOf(in *instance) *Forwarder {
	if in != nil && in.own != nil {
		return in.own.fwd
	}
	return a.fwd
}

// readiness is the readiness endpoint the Instance's router health-checks its workers on, nil until the first
// router start binds it (router.go). The single-mode Instances share the agent's, kept for the Allocation's life.
func (a *Agent) readiness(in *instance) *Readiness {
	if in != nil && in.own != nil {
		return in.own.ready
	}
	return a.ready
}

// setReadiness keeps r as the Instance's readiness endpoint.
func (a *Agent) setReadiness(in *instance, r *Readiness) {
	if in != nil && in.own != nil {
		in.own.ready = r
		return
	}
	a.ready = r
}

// applyList converges on a list-mode desired state (HBEP-259, phase 1) and returns the Instances the tunnel serves.
// Each listed Instance runs in its own namespace as the one Instance runs in single mode, and the reports list them
// in the desired order, then those no longer desired that are still stopping. A UID added starts; a UID that stays is
// converged; a UID removed is stopped and stays held, and reported, until its processes are gone. A single-mode
// Instance still held is replaced once its processes are gone, before any listed one starts.
func (a *Agent) applyList(is []agentapi.DesiredInstance) []TunnelInstance {
	if in := a.inst; in != nil {
		a.idleInstance(in)
		if in.anyLive() {
			return nil
		}
		a.fwdOf(in).SetTarget("")
		a.inst = nil
	}
	desired := make(map[string]bool, len(is))
	gens := make(map[string]int64, len(is))
	order := make([]*instance, 0, len(a.listed)+len(is))
	runs := make([]agentapi.DesiredInstance, 0, len(is))
	for _, i := range is {
		desired[i.UID] = true
		gens[i.UID] = i.Generation
		in := a.listedByUID(i.UID)
		if in == nil {
			if in = a.newListedInstance(i); in == nil {
				continue
			}
			a.listed = append(a.listed, in)
		}
		order = append(order, in)
		runs = append(runs, i)
	}
	// Every listed Instance is held, and marked desired or not, with the Instance generation it is desired at, before
	// any of them runs: an engine's start waits on the images of all the desired ones (shared.go), a new one's and a
	// restaged one's included, from the start of the pass.
	for _, in := range a.listed {
		in.desiredNow = desired[in.uid]
		in.desiredGen = gens[in.uid]
	}
	// Every stop of this pass comes before any start (shared.go): an Instance no longer listed is told to stop, and so
	// is every process of a listed one that this desired state replaces, before any listed Instance runs, so no engine
	// starts in the pass in which another engine on its device begins to end; engineWait sees that one ending.
	for _, in := range a.listed {
		if !desired[in.uid] {
			a.idleInstance(in)
		}
	}
	for n, i := range runs {
		if in := order[n]; !in.refused {
			a.stopReplaced(in, i)
		}
	}
	var serve []TunnelInstance
	for n, i := range runs {
		in := order[n]
		if in.refused {
			in.keyStored = i.KeyStored
			continue
		}
		a.runInstance(in, i)
		a.convergeRouter(in, i)
		serve = append(serve, TunnelInstance{UID: in.uid, Socket: in.own.fwd.Path(), Dir: in.own.dir})
	}
	a.restateWaits()
	for _, in := range a.listed {
		if desired[in.uid] {
			continue
		}
		if in.anyLive() {
			order = append(order, in)
			continue
		}
		a.log.Info("Instance no longer listed and stopped", "uid", in.uid)
		closeOwn(in)
	}
	a.listed = order
	return serve
}

// dropListed lets go of every list-mode Instance once none of their processes is left, for a single-mode desired
// state, and says whether none is held any more.
func (a *Agent) dropListed() bool {
	if len(a.listed) == 0 {
		return true
	}
	for _, in := range a.listed {
		a.idleInstance(in)
	}
	if anyLive(a.listed) {
		return false
	}
	for _, in := range a.listed {
		closeOwn(in)
	}
	a.listed = nil
	return true
}

// newListedInstance returns a new list-mode Instance in its own namespace, or nil when no key can be drawn. One whose
// namespace cannot be made, its socket paths too long among them, is refused: it is held and reported with its
// staging failed and why, and nothing of it runs.
func (a *Agent) newListedInstance(i agentapi.DesiredInstance) *instance {
	in := a.newInstance(i)
	if in == nil {
		return nil
	}
	sp, err := a.makeOwnSpace(i.UID)
	in.own = sp
	if err != nil {
		a.log.Error("Instance refused: its namespace cannot be made", "uid", i.UID, "err", err)
		in.refused = true
		in.staging = agentapi.Staging{Phase: agentapi.StagingFailed, Message: agentapi.TruncateUTF8("refused: "+publicText(err), agentapi.MaxMessageBytes)}
	}
	return in
}

// pathError is a namespace error with a text for the report (public) that names no path: the run directory can be
// on a RAM disk whose path holds the job's ID (buildMessage), and the log directory is account data (#757).
type pathError struct {
	public string
	err    error
}

func (e *pathError) Error() string { return e.err.Error() }
func (e *pathError) Unwrap() error { return e.err }

// nsError is err as a pathError: what failed, and the operating system's own words for it (an errno's text), never
// err's text, which names the path.
func nsError(what string, err error) error {
	var en syscall.Errno
	if errors.As(err, &en) {
		return &pathError{public: what + ": " + en.Error(), err: err}
	}
	return &pathError{public: what, err: err}
}

// publicText is err's text for the report: a pathError's public text, else a fixed one.
func publicText(err error) string {
	var pe *pathError
	if errors.As(err, &pe) {
		return pe.public
	}
	return "its namespace cannot be made"
}

// makeOwnSpace makes a list-mode Instance's namespace under the run directory and its log directory, and listens on
// its serving socket. It checks first that each socket path in it fits a Unix socket address (maxSocketPath), as
// MakeRunDir does for the flat layout. The Instance's directory and its run directory are made fresh by this agent
// and never taken over: in single mode the flat run directory is bound read-write into an engine, which could have
// left a directory or a symlink at <runDir>/<UID> for a later listed Instance to bind (#828). One the agent made
// itself, for a UID listed again, is used again. The engine home is made and checked before every launch
// (ensureEngineHome), as the flat layout's is. On an error the returned space has its paths and no forwarder.
func (a *Agent) makeOwnSpace(uid string) (*ownSpace, error) {
	dir := filepath.Join(a.o.RunDir, uid)
	sp := &ownSpace{
		dir:  dir,
		run:  filepath.Join(dir, listRunDirName),
		home: filepath.Join(dir, listHomeDirName),
		logs: filepath.Join(a.o.LogDir, uid),
	}
	// worker-<n>.sock with up to three digits, and the router's two, in the run directory; the serving socket in the
	// Instance's own.
	for _, p := range []string{
		filepath.Join(sp.run, "worker-999.sock"),
		filepath.Join(sp.run, EnvoyListenerSocket),
		filepath.Join(sp.run, EnvoyAdminSocket),
		ServingSocket(dir),
	} {
		if len(p) > maxSocketPath {
			name, _ := filepath.Rel(a.o.RunDir, p)
			return sp, &pathError{
				public: fmt.Sprintf("its socket path <run directory>/%s is %d bytes, more than a Unix socket address holds (%d): a shorter TMPDIR fits", name, len(p), maxSocketPath),
				err:    fmt.Errorf("socket path %q is %d bytes, at most %d: set TMPDIR to a shorter directory", p, len(p), maxSocketPath),
			}
		}
	}
	if !a.madeSpaces[dir] {
		for _, d := range []string{dir, sp.run} {
			if err := os.Mkdir(d, 0o700); err != nil {
				return sp, nsError("its directories cannot be made", err)
			}
		}
		if a.madeSpaces == nil {
			a.madeSpaces = map[string]bool{}
		}
		a.madeSpaces[dir] = true
	}
	if err := os.MkdirAll(sp.logs, 0o700); err != nil {
		return sp, nsError("its log directory cannot be made", err)
	}
	fwd, err := NewForwarder(ServingSocket(dir))
	if err != nil {
		return sp, nsError("its serving socket cannot listen", fmt.Errorf("serving socket: %w", err))
	}
	sp.fwd = fwd
	return sp, nil
}

// closeOwn closes a list-mode Instance's forwarder and readiness endpoint, once the agent lets go of it.
func closeOwn(in *instance) {
	sp := in.own
	if sp == nil {
		return
	}
	if sp.fwd != nil {
		_ = sp.fwd.Close()
	}
	if sp.ready != nil {
		_ = sp.ready.Close()
	}
}

// closeListed closes every list-mode Instance's forwarder and readiness endpoint at the agent's end.
func (a *Agent) closeListed() {
	for _, in := range a.listed {
		closeOwn(in)
	}
}

// serveListed tells the tunnel which list-mode Instances to serve, when that changed: each listed Instance from its
// first run instruction, none once the desired state idles or stops them, or the agent ends (HBEP-259, phase 1;
// HBEP-6, Paths). A tunnel that serves one Instance only (no InstanceTunnel) is told nothing, and the agent says once
// that the listed Instances cannot be reached.
func (a *Agent) serveListed(ts []TunnelInstance) {
	if a.o.Tunnel == nil || slices.Equal(ts, a.tunnelListed) {
		return
	}
	it, ok := a.o.Tunnel.(InstanceTunnel)
	if !ok {
		if len(ts) > 0 && !a.tunnelListWarned {
			a.tunnelListWarned = true
			a.log.Warn("the tunnel serves one Instance: the listed Instances cannot be reached")
		}
		return
	}
	a.tunnelListed = slices.Clone(ts)
	uids := make([]string, len(ts))
	for n, t := range ts {
		uids[n] = t.UID
	}
	a.log.Info("tunnel serves the listed Instances", "uids", uids)
	it.ServeInstances(slices.Clone(ts))
}
