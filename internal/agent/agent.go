package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// Defaults of Options.
const (
	// DefaultProbeInterval applies when a desired state carries no
	// Settings.ProbeInterval.
	DefaultProbeInterval = 10 * time.Second
	// DefaultStopGrace applies when a desired state carries no
	// Settings.StopGrace, and to the stop at the agent's own exit.
	DefaultStopGrace = 30 * time.Second
	// DefaultStartupProbeInterval is how often a starting worker is probed
	// until its engine answers.
	DefaultStartupProbeInterval = 2 * time.Second
	// finalReportTimeout bounds the tries of the last report after a stop, and
	// the wait before them for a periodic send in flight (awaitPeriodicSend).
	finalReportTimeout = 30 * time.Second
	// jobEndReportBudget is what the agent, ended with its job, has for that
	// wait and the last report together.
	jobEndReportBudget = 5 * time.Second
	// DefaultBuildReportTimeout applies when Options.BuildReportTimeout is 0.
	DefaultBuildReportTimeout = 30 * time.Second
)

// Options configure an Agent.
type Options struct {
	// API is the agent endpoint.
	API API
	// Engines gives the Engine behind a worker's socket.
	Engines EngineFactory
	// Stager stages images and checkpoints.
	Stager Stager
	// Apptainer is the apptainer binary.
	Apptainer string
	// RunDir is the job's private run directory (MakeRunDir).
	RunDir string
	// LogDir receives one log file per worker, the engine's output.
	LogDir string
	// CacheDir is the engines' cache directory, in the Allocation's directory
	// (agentapi.AllocationCacheDirName); the agent creates it and binds it
	// into every worker (WorkerExec).
	CacheDir string
	// HomeDir is the engines' home directory, in the Allocation's directory
	// (agentapi.AllocationEngineHomeDirName), a sibling of CacheDir and never
	// inside a directory bound into the container; the agent creates and checks
	// it before every launch (ensureEngineHome) and binds it as the worker's HOME.
	HomeDir string
	// Registration is what the agent registers with.
	Registration agentapi.RegisterRequest
	// BaseEnv is the environment apptainer runs with, before the launch's
	// variables (os.Environ() in production).
	BaseEnv []string
	// Logger receives the agent's log; it never gets a secret.
	Logger *slog.Logger
	// Tunnel, when set, is told which Instance the agent serves, so that frpc
	// serves that Instance's proxy (HBEP-6, frpc in the job): its UID while
	// the desired state runs it, and "" once it ends. *Frpc is one.
	Tunnel Tunnel
	// EnvoyBinary is the staged Envoy that an Instance with a router runs (StagedEnvoyPath in
	// production; router.go). "" refuses every router start.
	EnvoyBinary string

	// ReportInterval: a report at least this often (agentapi.ReportInterval
	// when 0).
	ReportInterval time.Duration
	// StartupProbeInterval: how often a starting worker is probed
	// (DefaultStartupProbeInterval when 0).
	StartupProbeInterval time.Duration
	// MinBackoff and MaxBackoff bound the retries of a failed call (1 s and
	// 30 s when 0).
	MinBackoff, MaxBackoff time.Duration
	// BuildReportTimeout bounds how long an image build waits for the report
	// that announces it to be delivered before Apptainer starts
	// (DefaultBuildReportTimeout when 0): with the endpoint unreachable, the
	// build then starts anyway.
	BuildReportTimeout time.Duration
	// Now is the clock (time.Now when nil).
	Now func() time.Time
}

// Tunnel is the agent's dial-home tunnel, as the convergence loop sees it.
type Tunnel interface {
	// Serve sets the Instance whose proxy the tunnel serves; "" serves none.
	// It never blocks.
	Serve(uid string)
}

// InstanceTunnel is a Tunnel that also serves the list mode's Instances (HBEP-259, phase 1), several at once, each
// by tunnel processes of its own (HBEP-6 counts them per Instance), from its own serving socket. A Tunnel without it
// serves one Instance: the agent then tells it none of the listed ones, which cannot be reached. *Frpc is one.
type InstanceTunnel interface {
	Tunnel
	// ServeInstances sets the listed Instances the tunnel serves, apart from the one Serve names, replacing the last
	// set; nil serves none. It never blocks.
	ServeInstances([]TunnelInstance)
}

// TunnelInstance is one list-mode Instance a tunnel serves.
type TunnelInstance struct {
	// UID is the Instance's UID, which names its proxy.
	UID string
	// Socket is the Instance's own serving socket, its forwarder's.
	Socket string
	// Dir is the Instance's own directory, where its tunnel keeps its files; it is bound into no container.
	Dir string
}

// ServingSocket is the agent's serving socket in the run directory: the
// Forwarder listens on it, and frpc's proxy serves it.
func ServingSocket(runDir string) string { return filepath.Join(runDir, "serve.sock") }

// Agent is the allocation agent (HBEP-7, The allocation agent): it registers,
// long-polls its Allocation's desired state, converges on it and reports full
// snapshots. The controller decides and the agent carries out: it never
// restarts a part by itself (agentapi's documentation, Who decides).
type Agent struct {
	o   Options
	log *slog.Logger

	// events carries work for the loop goroutine, which alone touches the
	// state below.
	events chan func()
	// desiredCh carries the newest desired state from the poller.
	desiredCh chan agentapi.DesiredState

	// regMu guards registered, which the poller and the reporter share.
	regMu      sync.Mutex
	registered bool

	rep *reporter

	// ---- loop state ----
	ctx         context.Context
	haveDesired bool
	desired     agentapi.DesiredState
	stopping    bool
	inst        *instance
	// keys holds every Instance key drawn in this job, oldest first: an
	// engine log is appended to across Instances, so a LogTail is cleared of
	// them all (readLogTail).
	keys []string
	// listed holds the list mode's Instances (instances.go), in the order of the reports: the last desired order,
	// then those no longer desired that are still stopping. Never at once with inst.
	listed []*instance
	// madeSpaces holds every list-mode Instance directory this agent made (makeOwnSpace).
	madeSpaces map[string]bool
	// building holds the UID of the Instance of each staging whose image step (Stager.Image) has not returned, a
	// cancelled one's too, in the order they started: a listed Instance starts its staging only while it is empty, so
	// image builds run one at a time, and one that waits names the first as the Instance it waits on (shared.go).
	building []string
	// malformedLogged is the Version of the last malformed desired state
	// logged, so one is logged once, not at every converge.
	malformedLogged string
	fwd             *Forwarder
	lastOffered     []byte
	// ready is the per-worker readiness endpoint the router health-checks: bound at the first Instance
	// with a router and kept for the Allocation's life; nil for alpha (router.go).
	ready *Readiness
	// routerHold hands started routers from their start goroutines to the loop (router.go).
	routerHold routerHold
	// tunnelUID is the Instance the tunnel was last told to serve.
	tunnelUID string
	// tunnelListed is the list-mode Instances the tunnel was last told to serve (serveListed); tunnelListWarned: the
	// agent has said that its tunnel cannot serve them.
	tunnelListed     []TunnelInstance
	tunnelListWarned bool
	// settings from the newest desired state with an Action the agent knows.
	stopGrace     time.Duration
	probeInterval time.Duration
	imageFormat   agentapi.ImageFormat
	// probeEvery mirrors probeInterval for the probe goroutines.
	probeEvery atomic.Int64
	wg         sync.WaitGroup
}

// New returns an Agent.
func New(o Options) (*Agent, error) {
	var errs []error
	if o.API == nil {
		errs = append(errs, errors.New("agent: no API"))
	}
	if o.Engines == nil {
		errs = append(errs, errors.New("agent: no engine factory"))
	}
	if o.Stager == nil {
		errs = append(errs, errors.New("agent: no stager"))
	}
	if o.RunDir == "" {
		errs = append(errs, errors.New("agent: no run directory"))
	}
	if o.Apptainer == "" {
		errs = append(errs, errors.New("agent: no apptainer binary"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.ReportInterval <= 0 {
		o.ReportInterval = agentapi.ReportInterval
	}
	if o.StartupProbeInterval <= 0 {
		o.StartupProbeInterval = DefaultStartupProbeInterval
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = time.Second
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = max(30*time.Second, o.MinBackoff)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.BuildReportTimeout <= 0 {
		o.BuildReportTimeout = DefaultBuildReportTimeout
	}
	if o.LogDir == "" {
		o.LogDir = o.RunDir
	}
	a := &Agent{
		o:             o,
		log:           o.Logger,
		events:        make(chan func(), 256),
		desiredCh:     make(chan agentapi.DesiredState, 1),
		stopGrace:     DefaultStopGrace,
		probeInterval: DefaultProbeInterval,
		imageFormat:   agentapi.ImageFormatSIF,
	}
	a.probeEvery.Store(int64(DefaultProbeInterval))
	a.rep = newReporter(a)
	return a, nil
}

// Run runs the agent until it is told to stop (ActionStop), which returns nil
// once every part has stopped and the last report is sent, or until ctx ends,
// which stops every part, sends a last report if it can and returns ctx's
// error. Losing the endpoint changes nothing the agent runs: it keeps its
// parts and its last desired state, and retries (HBEP-7, Unreachable).
func (a *Agent) Run(ctx context.Context) error {
	// No process the agent starts inherits a descriptor it was started with.
	if err := CloseInheritedFDs(); err != nil {
		a.log.Warn("cannot mark inherited file descriptors close-on-exec", "err", err)
	}
	fwd, err := NewForwarder(ServingSocket(a.o.RunDir))
	if err != nil {
		return fmt.Errorf("agent: serving socket: %w", err)
	}
	a.fwd = fwd
	defer fwd.Close()
	defer a.closeReadiness()
	defer a.serveTunnel("")
	defer a.closeListed()
	defer a.serveListed(nil)

	loopCtx, cancelLoop := context.WithCancel(ctx)
	defer cancelLoop()
	a.ctx = loopCtx
	repCtx, cancelRep := context.WithCancel(context.Background())
	defer cancelRep()

	go a.poll(loopCtx)
	go a.rep.run(repCtx)

	report := time.NewTicker(a.o.ReportInterval)
	defer report.Stop()
	a.offer(true)
	for {
		select {
		case <-ctx.Done():
			// No periodic send starts from here, not even while the workers
			// use their stop grace; the one in flight is waited for after.
			a.rep.closePeriodic()
			cancelLoop()
			a.shutdown()
			// The job has little time left: the wait for a periodic send in
			// flight and the last report share the 5 s this path always had.
			if err := a.sendLastReportAtJobEnd(cancelRep); err != nil {
				a.log.Warn("last report not sent", "err", err)
			}
			a.wg.Wait()
			return ctx.Err()
		case d := <-a.desiredCh:
			a.receive(d)
		case ev := <-a.events:
			ev()
		case <-report.C:
			a.offer(true)
			continue
		}
		a.converge()
		a.offer(false)
		if a.stopping && !a.anyLive() {
			a.log.Info("stopped on instruction; sending the last report")
			cancelLoop()
			err := a.sendLastReport(ctx, cancelRep)
			a.wg.Wait()
			if err != nil {
				a.log.Warn("last report not sent", "err", err)
			}
			return nil
		}
	}
}

// post queues work for the loop goroutine. It never blocks the caller past
// the loop's end.
func (a *Agent) post(f func()) {
	select {
	case a.events <- f:
	case <-a.ctx.Done():
	}
}

// receive takes a desired state the poller fetched.
func (a *Agent) receive(d agentapi.DesiredState) {
	if !a.haveDesired || d.Version != a.desired.Version {
		a.log.Info("desired state", "version", d.Version, "action", d.Action)
	}
	a.haveDesired = true
	a.desired = d
}

// offer hands the reporter a snapshot when it differs from the last one
// offered, or always when force is set (the report interval).
func (a *Agent) offer(force bool) {
	r := a.snapshot()
	key := snapshotKey(r)
	if !force && string(key) == string(a.lastOffered) {
		return
	}
	a.lastOffered = key
	a.rep.offer(r)
}

// offerNow hands the reporter the current snapshot and returns its sequence
// number, for reporter.waitSent.
func (a *Agent) offerNow() uint64 {
	r := a.snapshot()
	a.lastOffered = snapshotKey(r)
	return a.rep.offer(r)
}

// snapshotKey is the snapshot without its time and its count, to tell a change:
// the count rises with every report, so it would make every snapshot look new.
func snapshotKey(r agentapi.Report) []byte {
	r.Time, r.Seq = time.Time{}, 0
	b, _ := json.Marshal(r)
	return b
}

// ---- registration and polling ----

// ensureRegistered registers unless the endpoint already knows this agent
// instance ID.
func (a *Agent) ensureRegistered(ctx context.Context) error {
	_, err := a.register(ctx)
	return err
}

// register registers unless the endpoint already knows this agent instance
// ID, and says whether this call registered.
func (a *Agent) register(ctx context.Context) (bool, error) {
	a.regMu.Lock()
	defer a.regMu.Unlock()
	if a.registered {
		return false, nil
	}
	resp, err := a.o.API.Register(ctx, a.o.Registration)
	if err != nil {
		return false, fmt.Errorf("register: %w", err)
	}
	if resp.ProtocolVersion != agentapi.ProtocolVersion {
		return false, fmt.Errorf("register: the endpoint speaks protocol %q, the agent %q", resp.ProtocolVersion, agentapi.ProtocolVersion)
	}
	a.registered = true
	a.log.Info("registered", "restartCount", a.o.Registration.RestartCount)
	return true, nil
}

// forget marks the registration lost, after CodeNotRegistered: the next call
// registers again at once, with the same agent instance ID.
func (a *Agent) forget() {
	a.regMu.Lock()
	a.registered = false
	a.regMu.Unlock()
}

// poll long-polls the desired state until ctx ends. A CodeNotRegistered answer
// registers again at once; any other failure retries with backoff, keeping the
// last desired state in force.
func (a *Agent) poll(ctx context.Context) {
	since := ""
	b := newBackoff(a.o.MinBackoff, a.o.MaxBackoff)
	warnedNotRegistered := false
	for ctx.Err() == nil {
		fresh, err := a.register(ctx)
		if err != nil {
			a.log.Warn("registration failed; retrying", "code", codeOf(err), "err", err)
			b.wait(ctx)
			continue
		}
		d, err := a.o.API.Desired(ctx, since)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if codeOf(err) == agentapi.CodeNotRegistered {
				a.forget()
				if fresh {
					// Not registered right after registering: the endpoint
					// will not keep this agent. Register again with backoff,
					// not in a loop, and say so once (PR #87 review, Opus B6).
					if !warnedNotRegistered {
						warnedNotRegistered = true
						a.log.Warn("the endpoint answered not registered right after a registration; retrying with backoff")
					}
					b.wait(ctx)
				}
				continue
			}
			a.log.Warn("desired state poll failed; retrying", "code", codeOf(err), "err", err)
			b.wait(ctx)
			continue
		}
		b.reset()
		warnedNotRegistered = false
		since = d.Version
		select {
		case <-a.desiredCh: // drop a state the loop has not taken: the newest wins
		default:
		}
		select {
		case a.desiredCh <- d:
		case <-ctx.Done():
			return
		}
	}
}

// backoff doubles a wait from min to max.
type backoff struct{ min, max, cur time.Duration }

func newBackoff(minD, maxD time.Duration) *backoff { return &backoff{min: minD, max: maxD, cur: minD} }

func (b *backoff) wait(ctx context.Context) { b.waitOrStop(ctx, nil) }

// waitOrStop is wait that also ends when stop is closed (a nil stop never is).
func (b *backoff) waitOrStop(ctx context.Context, stop <-chan struct{}) {
	t := time.NewTimer(b.cur)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-stop:
	case <-t.C:
	}
	b.cur = min(2*b.cur, b.max)
}

func (b *backoff) reset() { b.cur = b.min }

// ---- reporting ----

// reporter sends the newest snapshot it was offered, retrying failures with
// backoff. It runs on its own goroutine, so a slow or lost endpoint never
// holds up the loop.
//
// Each offer gets the next sequence number, and the reporter keeps the
// highest one it has sent: a newer snapshot supersedes an older one not yet
// sent, and carries everything the older one did that still holds, so a sent
// number at or above an offer's means that offer's state reached the endpoint
// (waitSent).
//
// The number is also the report's Seq (agentapi.Report.Seq): the agent
// instance's own count of the reports it builds, which the last report takes
// from the same counter (stamp). A report that is tried again keeps its
// number, so the endpoint keeps only the newest it has seen, whatever order
// the reports reach it in (issue #221).
//
// When the stop begins the periodic reports close (closePeriodic), and the
// last one goes once the workers have stopped (final). A periodic send in
// flight is let finish, never cancelled: cancelling it ends the call on the
// agent's side only, and a request that has left can still reach the endpoint
// after the last report, which would leave the endpoint holding an older state
// (issue #220).
//
// The wait is bounded, so a send that hangs past the bound can still reach the
// endpoint after the last report, and so can a request already sent that
// returned a client timeout or a reset before the bound. The endpoint drops
// either, since its Seq is older than the last report's (issue #221); the wait
// only keeps the common case from reaching that rule.
type reporter struct {
	a         *Agent
	mu        sync.Mutex
	next      *agentapi.Report
	queuedSeq uint64
	seq       uint64        // the last number given to an offer
	sent      uint64        // the highest number sent
	sentCh    chan struct{} // closed, and replaced, when sent rises
	kick      chan struct{}
	done      chan struct{} // closed when run returns
	// stopped is set by closePeriodic, and stop is closed with it; inflight
	// says run has taken a report and its send has not returned. Both are
	// guarded by mu, so that a report is taken either before the stop, and then
	// seen as in flight, or not at all.
	stopped  bool
	stop     chan struct{}
	inflight bool
}

func newReporter(a *Agent) *reporter {
	return &reporter{a: a, kick: make(chan struct{}, 1), done: make(chan struct{}), sentCh: make(chan struct{}), stop: make(chan struct{})}
}

// offer queues rep, superseding any snapshot not yet sent, and returns its
// sequence number.
func (r *reporter) offer(rep agentapi.Report) uint64 {
	r.mu.Lock()
	r.seq++
	n := r.seq
	rep.Seq = n
	r.next, r.queuedSeq = &rep, n
	r.mu.Unlock()
	select {
	case r.kick <- struct{}{}:
	default:
	}
	return n
}

// take hands run the next report to send, or nil: none is queued, or the
// periodic reports have stopped.
func (r *reporter) take() (*agentapi.Report, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, 0
	}
	n, seq := r.next, r.queuedSeq
	r.next = nil
	r.inflight = n != nil
	return n, seq
}

// markSent records that the snapshot offered as seq reached the endpoint.
func (r *reporter) markSent(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inflight = false
	if seq > r.sent {
		r.sent = seq
		close(r.sentCh)
		r.sentCh = make(chan struct{})
	}
}

// waitSent waits until a snapshot offered as seq or later has been sent, and
// says whether one was; it gives up when ctx ends or timeout passes.
func (r *reporter) waitSent(ctx context.Context, seq uint64, timeout time.Duration) bool {
	t := time.NewTimer(timeout)
	defer t.Stop()
	for {
		r.mu.Lock()
		sent, ch := r.sent, r.sentCh
		r.mu.Unlock()
		if sent >= seq {
			return true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		case <-t.C:
			return false
		}
	}
}

func (r *reporter) run(ctx context.Context) {
	defer close(r.done)
	b := newBackoff(r.a.o.MinBackoff, r.a.o.MaxBackoff)
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stop:
			return
		case <-r.kick:
		}
		for {
			rep, seq := r.take()
			if rep == nil {
				break
			}
			if err := r.send(ctx, *rep, true); err != nil {
				r.mu.Lock()
				r.inflight = false
				if ctx.Err() != nil {
					r.mu.Unlock()
					return
				}
				if r.stopped {
					// The last report supersedes it: no retry.
					r.mu.Unlock()
					r.a.log.Warn("report failed during the stop; not retried, the last report supersedes it", "code", codeOf(err), "err", err)
					return
				}
				if r.next == nil { // keep the failed one unless a newer came
					r.next, r.queuedSeq = rep, seq
				}
				r.mu.Unlock()
				r.a.log.Warn("report failed; retrying", "code", codeOf(err), "err", err)
				b.waitOrStop(ctx, r.stop)
				continue
			}
			r.markSent(seq)
			b.reset()
		}
	}
}

// send sends one report, registering again at once after CodeNotRegistered. A
// periodic report that gets that answer once the periodic reports have closed
// is not sent again: the last report supersedes it.
func (r *reporter) send(ctx context.Context, rep agentapi.Report, periodic bool) error {
	if err := r.a.ensureRegistered(ctx); err != nil {
		return err
	}
	err := r.a.o.API.Report(ctx, rep)
	if codeOf(err) == agentapi.CodeNotRegistered {
		r.a.forget()
		if periodic && r.closed() {
			return err
		}
		if err := r.a.ensureRegistered(ctx); err != nil {
			return err
		}
		err = r.a.o.API.Report(ctx, rep)
	}
	return err
}

// stamp numbers rep as the next report of this agent instance, from the counter
// the offers use, so the last report is newer than every report offered before
// it. The caller sends the stamped report as it is, and again if it must: a
// report tried again keeps its number.
func (r *reporter) stamp(rep agentapi.Report) agentapi.Report {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	rep.Seq = r.seq
	return rep
}

// closePeriodic closes the periodic reports, when the stop begins: no
// periodic send starts after it, a queued report is dropped, and one that
// fails now is not retried. It does not wait for the send in flight and does
// not cancel it (see reporter); the last report supersedes them all.
func (r *reporter) closePeriodic() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.stopped {
		r.stopped = true
		close(r.stop)
	}
}

// closed says whether the periodic reports have closed.
func (r *reporter) closed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopped
}

// sendOpen says whether run has a send in flight.
func (r *reporter) sendOpen() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inflight
}

// final sends the last report, retrying until it is sent or ctx ends. The
// periodic reports must have closed and the wait for the send in flight have
// ended (awaitPeriodicSend): no periodic report starts after it, and the one
// still open at the bound is the known limit (see reporter).
func (r *reporter) final(ctx context.Context, rep agentapi.Report) error {
	b := newBackoff(r.a.o.MinBackoff, r.a.o.MaxBackoff)
	for {
		err := r.send(ctx, rep, false)
		if err == nil || ctx.Err() != nil {
			return err
		}
		b.wait(ctx)
	}
}
