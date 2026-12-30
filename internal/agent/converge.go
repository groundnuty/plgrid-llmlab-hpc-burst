package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/procgroup"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// instance is the Instance the agent runs or last ran.
type instance struct {
	uid string
	// launch is the Instance's launch as first applied. Every start and
	// restart runs exactly it (HBEP-7: the launch is fixed when the Instance
	// is created and every restart reuses it); a later desired state that
	// carries another launch for the same UID is logged and not run.
	launch       agentapi.Launch
	launchWarned bool
	key          string
	keyStored    bool
	hubToken     string
	// generation is the whole-Instance restart generation last applied: every
	// desired worker runs a process started for it.
	generation int64

	// Staging, for the Instance generation stageGen. firstGen is the
	// generation the Instance was created at: a staging for a later one is a
	// whole-Instance restart (rung 2), which repairs what fails its rehash.
	firstGen int64
	stageGen int64
	// files is the identity record's file list, from the first desired state
	// of the Instance generation filesGen whose Checks.Verify carried one.
	// Staging for a generation waits for it (PR #87 review, Opus B3;
	// `@hpc-burst-science-agent`, 31 Oct 2026).
	files         []agentapi.FileDigest
	filesGen      int64
	haveFiles     bool
	awaitWarned   int64 // the generation whose wait for files was logged, +1
	imageVerified bool  // the staged image passed its integrity check
	staging       agentapi.Staging
	// buildPeak is the peak TMPDIR use of the last image build run for the
	// Instance, 0 before one has ended with a sample. Every later staging
	// report of the Instance carries it, a failed one too, so a failure after
	// the build, or a restage that finds the image cached, does not lose the
	// one measurement of the RAM-disk budget (PR #138 review, Astra B4, Opus
	// 6).
	buildPeak    int64
	stageRunning bool
	stageCancel  context.CancelFunc
	staged       bool // staging for stageGen succeeded
	imagePath    string
	ckptDir      string
	// fileResults are the rehash results of the last staging, number
	// stagingSeq, for the file list whose hash is filesKey. They serve only
	// each checker's first verification after that staging
	// (checker.usedStaging); a later one rehashes (PR #87 review, Astra B2,
	// Opus B1).
	fileResults []agentapi.FileResult
	filesKey    [32]byte
	stagingSeq  int

	workers []*worker
	// routerDesired is the desired state's router (beta, opt-in; router.go), nil for alpha's shape;
	// router is the router part, once started.
	routerDesired *agentapi.DesiredRouter
	router        *routerPart

	// ck is the Instance's own checks (DesiredInstance.Checks, one worker),
	// and wck each worker's (DesiredWorker.Checks, several workers), by name
	// (checks.go).
	ck  checker
	wck map[string]*checker
	// workerCount is the number of the desired workers: above 1, each worker runs on its own socket and
	// its own slice of the job's devices (workerLaunch, workerDevices).
	workerCount int

	// own is the Instance's own namespace in list mode (instances.go), nil in single mode, whose Instance keeps the
	// flat layout. refused: a list-mode Instance whose namespace could not be made; it is reported and never runs.
	own     *ownSpace
	refused bool

	// A shared device (shared.go; HBEP-259, phase 1). gpuIndex is the Instance's device as its first desired state
	// named it (DesiredInstance.GPUIndex), nil when it named none; like the launch, a later desired state cannot
	// change it, and deviceWarned says that one tried. imageDone: the image step of the staging for stageGen is
	// over, built or failed. desiredNow: a list-mode Instance the newest desired state lists, so its build holds
	// back the engines (buildPending). engineWaitWhy is why its worker's start last waited, "" when it did not.
	// wait is what this loop pass holds it back for, which its report says (InstanceReport.Waiting): cleared at
	// every pass of the list mode and set only where a wait holds it, so it never outlives the wait. buildRefused
	// is why its current staging's image build was refused (refuseBuild), "" when it was not.
	gpuIndex      *int32
	deviceWarned  bool
	imageDone     bool
	desiredNow    bool
	engineWaitWhy string
	wait          agentapi.Wait
	buildRefused  string

	// desiredGen is the Instance generation the newest desired state gives a list-mode Instance it lists, recorded
	// before any listed Instance runs (applyList): above stageGen, a whole-Instance restart (rung 2) is pending whose
	// image is still to be staged, from the start of the pass, before runInstance has reset its staging.
	desiredGen int64
}

// worker is one engine process of the Instance.
type worker struct {
	name          string
	phase         agentapi.PartPhase
	proc          *procgroup.Group
	exitCode      *int
	generation    int64 // the worker's restart generation the process was started for
	instGen       int64 // the Instance's restart generation it was started for
	socket        string
	health        *agentapi.Health
	failures      int32
	metricsReadAt *time.Time // the last successful metrics read
	// kvCacheTokens is the engine's KV cache size, the first one a metrics read gave this process: it is
	// fixed for the process's life, so recordHealth keeps it and reports it in every sample, past a failed
	// read. nil until a read gives one. A restart replaces the whole worker (convergeWorkers), so a new
	// process starts without it.
	kvCacheTokens *int64
	stopProbe     context.CancelFunc
	// cleaning: the leader exited without being told to, and the rest of its
	// process group is being stopped.
	cleaning bool
	// logTail is the end of the engine's output once the worker exited
	// without being told to, or why it could not start (WorkerReport.LogTail).
	logTail string
	// downAt is when the worker stopped being one its router may route to: its unexpected exit, or the
	// first sight of a raised generation. Zero while it serves. waitArmed: the wake-up for its restart's
	// wait is armed (restartReleased).
	downAt    time.Time
	waitArmed bool
	// exitedAt is when the worker exited without being told to, or its start failed
	// (WorkerReport.ExitedAt); zero otherwise.
	exitedAt time.Time
}

func (w *worker) alive() bool {
	return w.phase == agentapi.PartStarting || w.phase == agentapi.PartRunning
}

// live reports whether any process of the worker's group may still run: a
// stopping worker, or an exited one whose group is being cleaned up.
func (w *worker) live() bool { return w.alive() || w.phase == agentapi.PartStopping || w.cleaning }

func (in *instance) anyLive() bool {
	if in.router != nil && in.router.live() {
		return true
	}
	for _, w := range in.workers {
		if w.live() {
			return true
		}
	}
	return false
}

func (in *instance) find(name string) *worker {
	for _, w := range in.workers {
		if w.name == name {
			return w
		}
	}
	return nil
}

// knownAction reports whether this agent's protocol version has the Action.
func knownAction(act agentapi.Action) bool {
	switch act {
	case agentapi.ActionIdle, agentapi.ActionRun, agentapi.ActionStop:
		return true
	}
	return false
}

// converge carries out the newest desired state, as far as the processes
// allow now. It is level-triggered: it runs after every event and re-reads
// the whole state, so a missed desired state is corrected by the next one
// (HBEP-7, Desired state, pulled).
func (a *Agent) converge() {
	if !a.haveDesired {
		return
	}
	d := a.desired
	if !knownAction(d.Action) {
		// An Action this agent does not know changes nothing (agentapi's
		// documentation, Versioning): parts keep running, a pending stop stays
		// pending, its settings are not taken and no check advances.
		return
	}
	if err := checkDesired(d); err != nil {
		if a.malformedLogged != d.Version {
			a.malformedLogged = d.Version
			a.log.Warn("malformed desired state ignored", "version", d.Version, "err", err)
		}
		return
	}
	// What each listed Instance waits for is found again in every pass that acts on a desired state, and set only where
	// a wait holds it back (shared.go), so a report never carries a wait that ended, or one of an Instance no longer
	// run. A desired state the agent does not act on (above) changes nothing, the waits included: what was held back
	// stays held back and says so, as of the last pass that acted.
	for _, in := range a.listed {
		in.wait = agentapi.Wait{}
	}
	a.takeSettings(d.Settings)
	serve := ""
	var listed []TunnelInstance
	switch d.Action {
	case agentapi.ActionRun:
		if d.Instance == nil {
			// The list mode (HBEP-259, phase 1): checkDesired has passed, so the desired state lists Instances.
			listed = a.applyList(d.Instances)
			break
		}
		a.applyRun(*d.Instance)
		if a.inst != nil && a.inst.uid == d.Instance.UID {
			a.convergeRouter(a.inst, *d.Instance)
		}
		if a.inst != nil && a.inst.uid == d.Instance.UID {
			serve = a.inst.uid
		}
	case agentapi.ActionIdle:
		a.idle()
	case agentapi.ActionStop:
		a.stopping = true
		// The stop has begun: no periodic report starts from here, even while
		// the workers use their stop grace (issue #220).
		a.rep.closePeriodic()
		a.idle()
	}
	a.serveTunnel(serve)
	a.serveListed(listed)
}

// serveTunnel tells the tunnel which Instance to serve, when that changed:
// the desired Instance from its first run instruction, none once the desired
// state idles or stops it, or the agent ends (HBEP-6, Paths: frpc stops when
// the Instance ends).
func (a *Agent) serveTunnel(uid string) {
	if a.o.Tunnel == nil || uid == a.tunnelUID {
		return
	}
	a.tunnelUID = uid
	a.log.Info("tunnel serves", "uid", uid)
	a.o.Tunnel.Serve(uid)
}

// checkDesired refuses a desired state the agent cannot act on.
func checkDesired(d agentapi.DesiredState) error {
	if len(d.Instances) > 0 {
		return checkList(d)
	}
	if d.Action != agentapi.ActionRun {
		return nil
	}
	if d.Instance == nil {
		return fmt.Errorf("it runs an Instance but carries none")
	}
	return checkInstance(*d.Instance, 1)
}

// uuidForm is a Kubernetes UID as the API server draws it, a lowercase RFC 4122 UUID. A listed Instance's UID names
// its directories under the run and log directories (instances.go), so nothing else is accepted there: not a path,
// and not the name of another entry of the Allocation's directory (agentapi.AllocationCacheDirName, say).
var uuidForm = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// checkList refuses a list-mode desired state the agent cannot act on (HBEP-259, phase 1): one that also sets the
// single form, or lists Instances with an Action other than run; a listed UID that is not a Kubernetes UID (uuidForm)
// or that is listed twice; a listed Instance with more than one worker, which phase 1
// excludes (each worker's device slice is the job's, by its index, so two Instances' workers would meet on one); and
// any listed Instance that checkInstance refuses, with the warm-up bounds divided among the Instances, so that a
// report of them all stays within agentapi.MaxBodyBytes.
func checkList(d agentapi.DesiredState) error {
	if d.Instance != nil {
		return fmt.Errorf("it sets both instance and instances")
	}
	if d.Action != agentapi.ActionRun {
		return fmt.Errorf("it lists Instances with action %q; only %q carries them", d.Action, agentapi.ActionRun)
	}
	seen := map[string]bool{}
	for _, i := range d.Instances {
		if !uuidForm.MatchString(i.UID) {
			return fmt.Errorf("a listed Instance's UID %q is not a Kubernetes UID", i.UID)
		}
		if seen[i.UID] {
			return fmt.Errorf("Instance %s is listed twice", i.UID)
		}
		seen[i.UID] = true
		if len(i.Workers) > 1 {
			return fmt.Errorf("listed Instance %s has %d workers; a listed Instance runs one", i.UID, len(i.Workers))
		}
		if err := checkInstance(i, len(d.Instances)); err != nil {
			return fmt.Errorf("listed Instance %s: %w", i.UID, err)
		}
	}
	return nil
}

// checkInstance refuses a desired Instance the agent cannot run, one of instances in its desired state: the warm-up
// bounds are that many Instances' share of agentapi.MaxTargetSessions (with one, all of it).
func checkInstance(in agentapi.DesiredInstance, instances int) error {
	if len(in.Workers) == 0 {
		return fmt.Errorf("its Instance has no worker")
	}
	n := len(in.Workers)
	seen := map[string]bool{}
	for _, w := range in.Workers {
		if w.EngineSocket != agentapi.ContainerEngineSocket(w.Name) {
			return fmt.Errorf("worker %q's engine socket %q is not %q", w.Name, w.EngineSocket, agentapi.ContainerEngineSocket(w.Name))
		}
		// Each worker is worker-<i> with i below the number of workers, named once: worker i's devices
		// are the job's i-th slice (workerDevices; #495's review).
		if i, err := workerIndex(w.Name); err != nil || i >= n || seen[w.Name] {
			return fmt.Errorf("worker %q is not one of worker-0 to worker-%d, named once", w.Name, n-1)
		}
		seen[w.Name] = true
		if c := w.Checks; c != nil && c.WarmUp != nil {
			if t, most := c.WarmUp.TargetSessions, agentapi.MaxWorkerTargetSessions(n*instances); t < 1 || t > most {
				if instances > 1 {
					return fmt.Errorf("worker %q's warm-up targetSessions %d is outside 1..%d, its share of %d among %d workers of %d Instances", w.Name, t, most, agentapi.MaxTargetSessions, n, instances)
				}
				return fmt.Errorf("worker %q's warm-up targetSessions %d is outside 1..%d, its share of %d among %d workers", w.Name, t, most, agentapi.MaxTargetSessions, n)
			}
		}
	}
	// A named device and a share (HBEP-259, phase 1, The agent: Two kinds of failure): a device is one worker's one GPU,
	// a share needs one and a device needs a share, and a launch with a share does not cap its engine itself, since the
	// agent sets the cap. Any of these malformed refuses the whole desired state.
	if in.GPUIndex != nil {
		if *in.GPUIndex < 0 {
			return fmt.Errorf("its device index %d is negative", *in.GPUIndex)
		}
		if n != 1 || in.Launch.GPUs != 1 {
			return fmt.Errorf("it names device %d with %d workers of %d GPUs; a named device is one worker's one GPU", *in.GPUIndex, n, in.Launch.GPUs)
		}
	}
	if sh := in.Launch.ShareBytes; sh < 0 {
		return fmt.Errorf("its share %d bytes is negative", sh)
	} else if sh > 0 {
		if in.GPUIndex == nil {
			return fmt.Errorf("it has a share of %d bytes and names no device", sh)
		}
		if a := setsOwnCap(in.Launch.Command); a != "" {
			return fmt.Errorf("it has a share and its launch caps its engine itself (%q); the agent sets the cap", a)
		}
	} else if in.GPUIndex != nil {
		// shareBytes 0, absent: a named device is a shared Instance's, so a device with no share is malformed, not an
		// uncapped engine on one GPU (amended 2026-12-30).
		return fmt.Errorf("it names device %d and has no share", *in.GPUIndex)
	}
	if c := in.Checks; c != nil && c.WarmUp != nil {
		if t, most := c.WarmUp.TargetSessions, agentapi.MaxWorkerTargetSessions(instances); t < 1 || t > most {
			if instances > 1 {
				return fmt.Errorf("warm-up targetSessions %d is outside 1..%d, its share of %d among %d Instances", t, most, agentapi.MaxTargetSessions, instances)
			}
			return fmt.Errorf("warm-up targetSessions %d is outside 1..%d", t, agentapi.MaxTargetSessions)
		}
	}
	return nil
}

func (a *Agent) takeSettings(s agentapi.AgentSettings) {
	a.stopGrace = DefaultStopGrace
	if s.StopGrace > 0 {
		a.stopGrace = time.Duration(s.StopGrace)
	}
	a.probeInterval = DefaultProbeInterval
	if s.ProbeInterval > 0 {
		a.probeInterval = time.Duration(s.ProbeInterval)
	}
	a.probeEvery.Store(int64(a.probeInterval))
	a.imageFormat = agentapi.ImageFormatSIF
	if s.ImageFormat != "" {
		a.imageFormat = s.ImageFormat
	}
}

// idle stops every part and every task of every Instance the agent holds; each
// stays as one last run, for the reports (HBEP-7, After the Instance).
func (a *Agent) idle() {
	for _, in := range a.instances() {
		a.idleInstance(in)
	}
}

// idleInstance stops every part and every task of one Instance.
func (a *Agent) idleInstance(in *instance) {
	a.stopWorkers(in)
	a.idleRouter(in)
	a.cancelStaging(in)
	a.cancelUnit(in)
	a.finishWarmUp(in)
}

// applyRun converges on the desired Instance.
func (a *Agent) applyRun(i agentapi.DesiredInstance) {
	// The list mode's Instances are replaced as an Instance of another UID is, once their processes are gone.
	if !a.dropListed() {
		return
	}
	if a.inst != nil && a.inst.uid != i.UID {
		// A new Instance replaces the old one once the old one's processes are
		// gone; until then the reports keep showing the old one.
		a.idle()
		if a.inst.anyLive() {
			return
		}
		a.fwdOf(a.inst).SetTarget("")
		a.inst = nil
	}
	if a.inst == nil {
		in := a.newInstance(i)
		if in == nil {
			return
		}
		a.inst = in
	}
	a.runInstance(a.inst, i)
}

// newInstance draws a new Instance's key and returns its state, or nil when no key can be drawn.
func (a *Agent) newInstance(i agentapi.DesiredInstance) *instance {
	key, err := agentapi.NewKey()
	if err != nil {
		a.log.Error("cannot draw the Instance's key", "err", err)
		return nil
	}
	a.keys = append(a.keys, key)
	a.log.Info("new Instance", "instance", i.Name, "uid", i.UID, "generation", i.Generation)
	in := &instance{uid: i.UID, launch: i.Launch, key: key, generation: i.Generation, firstGen: i.Generation, stageGen: i.Generation}
	if i.GPUIndex != nil {
		idx := *i.GPUIndex
		in.gpuIndex = &idx
	}
	return in
}

// runInstance converges one Instance the agent holds on its desired state.
func (a *Agent) runInstance(in *instance, i agentapi.DesiredInstance) {
	if !in.launchWarned && !reflect.DeepEqual(in.launch, i.Launch) {
		in.launchWarned = true
		a.log.Warn("the desired state carries another launch for the same Instance; the original launch keeps running", "uid", in.uid)
	}
	if !in.deviceWarned && !sameDevice(in.gpuIndex, i.GPUIndex) {
		in.deviceWarned = true
		a.log.Warn("the desired state names another device for the same Instance; the original device is kept", "uid", in.uid)
	}
	in.keyStored = i.KeyStored
	in.hubToken = i.HubToken
	in.routerDesired = i.Router
	if files := verifyFiles(i); len(files) > 0 && (!in.haveFiles || in.filesGen != i.Generation) {
		in.files = append([]agentapi.FileDigest(nil), files...)
		in.filesGen = i.Generation
		in.haveFiles = true
	}

	// A raised Instance generation (rung 2): stop every part, then stage again,
	// which rehashes the staged files and re-stages those that fail, then
	// start.
	if i.Generation > in.stageGen {
		a.cancelUnit(in)
		for _, w := range in.workers {
			if w.instGen < i.Generation {
				a.terminate(w)
			}
		}
		if in.anyLive() {
			return
		}
		a.cancelStaging(in)
		in.stageGen = i.Generation
		in.staged = false
		in.imageDone = false
		in.staging = agentapi.Staging{}
	}
	if !in.staged {
		if !in.haveFiles || in.filesGen != in.stageGen {
			// A first start and a rung-2 restage need the identity record's
			// file list for this generation: without it the checkpoint cannot
			// be staged or rehashed, so no worker starts.
			in.staging = agentapi.Staging{Phase: agentapi.StagingInProgress, Message: msgFilesAwaited, BuildPeakTmpBytes: in.buildPeak}
			if in.awaitWarned != in.stageGen+1 {
				in.awaitWarned = in.stageGen + 1
				a.log.Warn("not starting: the desired state for this Instance generation carries no checks.verify.files", "uid", in.uid, "generation", in.stageGen)
			}
			return
		}
		if !in.stageRunning && in.staging.Phase != agentapi.StagingFailed {
			// Image builds run one at a time (shared.go): a listed Instance waits while any build runs. A single-mode
			// Instance, the only one, never waits.
			if in.own != nil && len(a.building) > 0 {
				in.staging = agentapi.Staging{Phase: agentapi.StagingInProgress, Message: msgBuildQueued, BuildPeakTmpBytes: in.buildPeak}
				// Its wait names another Instance's image step only: its own cancelled one, still unwinding, is no
				// co-tenant's.
				if uid := a.otherBuilder(in.uid); uid != "" {
					in.wait = buildWait(uid)
				}
			} else {
				a.startStaging(in)
			}
		}
		a.runChecks(in, i)
		return
	}
	a.convergeWorkers(in, i)
	a.runChecks(in, i)
}

// convergeWorkers starts, restarts and stops workers to match the desired
// Instance. A restart stops the old process first and starts the new one
// once the old one is gone. A worker that exited or was stopped does not start
// again until a generation rises: the agent never restarts a part by itself.
func (a *Agent) convergeWorkers(in *instance, i agentapi.DesiredInstance) {
	in.workerCount = len(i.Workers)
	for _, dw := range i.Workers {
		w := in.find(dw.Name)
		switch {
		case w == nil:
			// A listed Instance's engine starts after every image, and alone on its device (shared.go).
			if a.mayStartEngine(in) {
				in.workers = append(in.workers, a.startWorker(in, dw, i.Generation))
			}
		case i.Generation > w.instGen || dw.Generation > w.generation:
			if w.downAt.IsZero() {
				w.downAt = a.clock()
			}
			a.terminate(w)
			if !w.live() && a.restartReleased(in, w) && a.mayStartEngine(in) {
				if f := restartStartHook; f != nil {
					f(w.name)
				}
				*w = *a.startWorker(in, dw, i.Generation)
			}
		}
	}
	for _, w := range in.workers {
		if !desires(i.Workers, w.name) {
			a.terminate(w)
		}
	}
	started := true
	for _, dw := range i.Workers {
		if w := in.find(dw.Name); w == nil || w.instGen < i.Generation {
			started = false
		}
	}
	if started {
		in.generation = i.Generation
	}
}

// restartReleased reports whether a restarted worker's new process may start (HBEP-7, Several workers;
// the science agent's ruling on #439, PR 4's finding): at once without a running router; behind one, once
// the router's read of its workers, taken after the worker went down, holds it failing its active check,
// or at the latest
// one active-check interval plus its timeout after it went down, by when Envoy has checked it. From the
// worker's going down the readiness endpoint answers 503 for it, so Envoy's active check fails it at its
// next check, and keeps failing it until its new generation is verified: no request reaches the new
// process before then. Until released, it arms one wake-up of the loop for the deadline.
func (a *Agent) restartReleased(in *instance, w *worker) bool {
	r := in.router
	if r == nil || r.phase != agentapi.PartRunning {
		return true
	}
	deadline := w.downAt.Add(envoyHCInterval + envoyHCTimeout)
	if !a.clock().Before(deadline) {
		return true
	}
	// The active check failing is what holds the worker out until its verification; an outlier ejection
	// alone can end first (#507's review).
	if r.clustersReadAt != nil && r.clustersReadAt.After(w.downAt) {
		for _, rw := range r.workers {
			if rw.Name == w.name && rw.FailedActiveCheck {
				return true
			}
		}
	}
	if !w.waitArmed {
		w.waitArmed = true
		a.wakeAt(deadline)
	}
	return false
}

// wakeAt runs the loop once at t, so a wait that ends then is seen: a no-op event, after which the loop
// converges. It ends with the loop.
func (a *Agent) wakeAt(t time.Time) {
	d := t.Sub(a.clock())
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		c, stop := startTimer(d)
		defer stop()
		select {
		case <-c:
			a.post(func() {})
		case <-a.ctx.Done():
		}
	}()
}

// clock is the agent's time, Options.Now, which New always sets; an Agent built by hand in a test may
// leave it unset, which reads the system clock.
func (a *Agent) clock() time.Time {
	if a.o.Now == nil {
		return time.Now()
	}
	return a.o.Now()
}

// restartStartHook, when set by a test, runs just before a restarted worker's new process starts.
var restartStartHook func(worker string)

// sameDevice reports whether two named devices are the same, or both unnamed.
func sameDevice(a, b *int32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func desires(ws []agentapi.DesiredWorker, name string) bool {
	for _, w := range ws {
		if w.Name == name {
			return true
		}
	}
	return false
}

// runsFor reports whether every desired worker runs a process started for its
// desired generation and the desired Instance generation: only then may checks
// run, so a result never comes from a process the desired state replaces.
func (in *instance) runsFor(i agentapi.DesiredInstance) bool {
	if len(i.Workers) == 0 {
		return false
	}
	for _, dw := range i.Workers {
		w := in.find(dw.Name)
		if w == nil || w.phase != agentapi.PartRunning || w.instGen < i.Generation || w.generation < dw.Generation {
			return false
		}
	}
	return true
}

// ---- staging ----

// msgFilesAwaited is the staging message while a start waits for the
// identity record's file list.
const msgFilesAwaited = "file list awaited: the start instruction for this Instance generation must carry checks.verify.files"

// buildMessage is the staging message while an image is built. It names the
// job's temporary directory by its variable, not by its resolved path, which
// on Helios's $MEMFS holds the job's ID (PR #138 review, Opus 9).
func buildMessage(l agentapi.Launch) string {
	return agentapi.TruncateUTF8(fmt.Sprintf("building image %s@%s in the job's temporary directory ($TMPDIR)", l.Image, l.ImageDigest), agentapi.MaxMessageBytes)
}

func (a *Agent) startStaging(in *instance) {
	ctx, cancel := context.WithCancel(a.ctx)
	in.stageCancel = cancel
	in.stageRunning = true
	in.imageDone = false
	in.buildRefused = ""
	// The image build runs from here until Stager.Image returns, whatever becomes of the staging meanwhile: a cancelled
	// one's build still runs until Image sees the cancel (shared.go: builds one at a time).
	a.building = append(a.building, in.uid)
	in.staging = agentapi.Staging{Phase: agentapi.StagingInProgress, BuildPeakTmpBytes: in.buildPeak}
	gen := in.stageGen
	restage := gen > in.firstGen // a whole-Instance restart: rung 2
	files := append([]agentapi.FileDigest(nil), in.files...)
	launch, token, format := in.launch, in.hubToken, a.imageFormat
	loadFormat := LoadFormat(launch.Command)
	msg := buildMessage(launch)
	current := func() bool { return a.holds(in) && in.stageGen == gen && in.stageRunning }
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		buildCtx := WithImageBuild(ctx, func(tmpDir string) {
			a.announceBuild(ctx, in, current, restage, msg, tmpDir)
		})
		imgRes, err := a.o.Stager.Image(buildCtx, launch.Image, launch.ImageDigest, format)
		// The build is over, written or failed: its message goes, and its
		// peak is reported at once, before the checkpoint is staged (PR #138
		// review, Opus 3; Astra B4).
		peak := imgRes.BuildPeakTmpBytes
		a.post(func() {
			a.buildEnded(in.uid)
			if !current() {
				return
			}
			in.imageDone = true
			if in.staging.Message == msg {
				in.staging.Message = ""
			}
			if peak > 0 {
				in.buildPeak = peak
				in.staging.BuildPeakTmpBytes = peak
			}
		})
		var ck CheckpointResult
		if err == nil {
			ck, err = a.o.Stager.Checkpoint(ctx, CheckpointRequest{
				Repository: launch.Checkpoint.Repository,
				Revision:   launch.Checkpoint.Revision,
				Files:      files,
				HubToken:   token,
				Restage:    restage,
				LoadFormat: loadFormat,
				Progress: func(done, total int64) {
					a.post(func() {
						if a.holds(in) && in.stageGen == gen && in.stageRunning {
							in.staging.BytesDone, in.staging.BytesTotal = done, total
						}
					})
				},
			})
		}
		a.post(func() { a.stagingDone(in, gen, imgRes, ck, files, err) })
	}()
}

// announceBuild reports an image build before Apptainer starts it (HBEP-7,
// Staging: the last report before a build that runs out of the job's memory
// names the build). It runs on the staging goroutine, inside Stager.Image:
// it has the loop set the staging message and hand the snapshot to the
// reporter, then waits until that snapshot, or a newer one, has reached the
// endpoint, so a build that fails at once or is killed with the job still
// leaves its announcement delivered (PR #138 review, Astra B3). With the
// endpoint unreachable it waits at most BuildReportTimeout, then lets the
// build start.
//
// A whole-Instance restart's build (restage) beside a loaded co-tenant is
// refused here, on the loop, before anything is announced (refuseBuild): the
// staging's context is cancelled, so Image starts no build, and the staging
// fails with the refusal's reason.
func (a *Agent) announceBuild(ctx context.Context, in *instance, current func() bool, restage bool, msg, tmpDir string) {
	seqc := make(chan uint64, 1)
	a.post(func() {
		if !current() {
			close(seqc)
			return
		}
		if why := a.refuseBuild(in, restage); why != "" {
			a.log.Warn("image build refused", "uid", in.uid, "generation", in.stageGen, "why", why)
			in.buildRefused = why
			if in.stageCancel != nil {
				in.stageCancel()
			}
			close(seqc)
			return
		}
		in.staging.Message = msg
		seqc <- a.offerNow()
	})
	var seq uint64
	var ok bool
	select {
	case seq, ok = <-seqc:
	case <-ctx.Done():
		return
	}
	if !ok {
		return
	}
	a.log.Info("building image", "tmpDir", tmpDir)
	if !a.rep.waitSent(ctx, seq, a.o.BuildReportTimeout) && ctx.Err() == nil {
		a.log.Warn("the report announcing the image build was not delivered in time; building anyway", "timeout", a.o.BuildReportTimeout)
	}
}

func (a *Agent) stagingDone(in *instance, gen int64, img ImageResult, ck CheckpointResult, files []agentapi.FileDigest, err error) {
	if !a.holds(in) || in.stageGen != gen || !in.stageRunning {
		return
	}
	in.stageRunning = false
	in.stageCancel = nil
	if err != nil {
		if a.ctx.Err() != nil {
			return
		}
		a.log.Warn("staging failed", "uid", in.uid, "generation", gen, "err", err)
		if img.BuildPeakTmpBytes > 0 {
			in.buildPeak = img.BuildPeakTmpBytes
		}
		msg, reason := err.Error(), ""
		if in.buildRefused != "" {
			// The image build was refused (refuseBuild), and the cancel that stopped it is not the reason.
			msg, reason = in.buildRefused, agentapi.StagingReasonBuildBesideLoadedCoTenant
		}
		in.staging = agentapi.Staging{Phase: agentapi.StagingFailed, Message: agentapi.TruncateUTF8(msg, agentapi.MaxMessageBytes), Reason: reason, BuildPeakTmpBytes: in.buildPeak}
		return
	}
	if img.BuildPeakTmpBytes > 0 {
		in.buildPeak = img.BuildPeakTmpBytes
	}
	in.staging.Phase = agentapi.StagingDone
	in.staging.Message = ""
	in.staging.BuildPeakTmpBytes = in.buildPeak
	in.staged = true
	in.imagePath = img.Path
	in.imageVerified = img.Verified
	in.ckptDir = ck.Dir
	in.ck.sampling = nil // a staging may bring a new file
	for _, c := range in.wck {
		c.sampling = nil
	}
	in.fileResults = ck.Files
	in.filesKey = filesKey(files)
	in.stagingSeq++
	// The rehash of the files staging found present, numbers only (issue #575: the alpha rows read it from this log for
	// HBEP-9's open rehash time); files 0 is a cold start, nothing present to rehash.
	r := ck.Rehash
	// The alpha rows read it by this msg and these keys (internal/alpha, AgentRehashMsg and RehashOf; warmpin_test.go pins them).
	a.log.Info("checkpoint rehashed", "uid", in.uid, "generation", gen, "files", r.Files, "listed", r.Listed, "bytes", r.Bytes, "ms", r.Duration.Milliseconds())
}

// LoadFormat returns the --load-format a launch's command passes, "" when it
// passes none (vLLM's default, auto). The controller renders every flag as one
// "--name=value" argument; the underscore spelling is read too.
func LoadFormat(command []string) string {
	for _, a := range command {
		for _, p := range []string{"--load-format=", "--load_format="} {
			if v, ok := strings.CutPrefix(a, p); ok {
				return v
			}
		}
	}
	return ""
}

func (a *Agent) cancelStaging(in *instance) {
	if in.stageCancel != nil {
		in.stageCancel()
		in.stageCancel = nil
	}
	if in.stageRunning || (in.staging.Phase == agentapi.StagingInProgress && in.staging.Message == msgBuildQueued) {
		in.stageRunning = false
		in.staging = agentapi.Staging{}
	}
}

// filesKey identifies a file list, so a rehash is reused only for the list it
// was made for.
func filesKey(files []agentapi.FileDigest) [32]byte {
	b, _ := json.Marshal(files)
	return sha256.Sum256(b)
}

// verifyFiles is the identity record's file list a desired Instance's verification carries, which staging
// needs: the Instance's own checks', with one worker, else the first worker's whose checks carry one, with
// several (the science agent's ruling on #439, Q6: the checks are per worker then).
func verifyFiles(i agentapi.DesiredInstance) []agentapi.FileDigest {
	if c := i.Checks; c != nil && c.Verify != nil && len(c.Verify.Files) > 0 {
		return c.Verify.Files
	}
	for _, dw := range i.Workers {
		if c := dw.Checks; c != nil && c.Verify != nil && len(c.Verify.Files) > 0 {
			return c.Verify.Files
		}
	}
	return nil
}
