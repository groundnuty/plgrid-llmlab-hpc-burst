package agent_test

// A shared device (HBEP-259, phase 1, The cap; Start order and builds; The agent: Devices): each listed Instance
// on the device its desired state names, its engine capped at its share, every image built first and one at a time,
// then the engines of one device started one at a time, each after the one before answers its health check. Every
// wait is asserted on observable state, never on a timer: a report from the very loop pass in which a wrong
// implementation would have started the waiting part, shown with that part not started, and the part started once
// what it waits for has happened. Every expected cap is written out, never computed by the agent's code.

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

const (
	shGiB = int64(1) << 30
	// Two image digests, so two Instances make two builds (the harness's launch has one digest for all).
	shDigestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	shDigestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func shDev(i int32) *int32 { return &i }

// shEntry is one Instance of a shared-device fixture: a listed entry, its device, its share and its image digest.
type shEntry struct {
	listEntry
	device *int32
	share  int64
	digest string
}

// sharedState is listState with each entry's device, share and image digest.
func (h *harness) sharedState(es ...shEntry) agentapi.DesiredState {
	les := make([]listEntry, len(es))
	for n, e := range es {
		les[n] = e.listEntry
	}
	d := h.listState(les...)
	for n, e := range es {
		d.Instances[n].GPUIndex = e.device
		d.Instances[n].Launch.ShareBytes = e.share
		if e.digest != "" {
			d.Instances[n].Launch.ImageDigest = e.digest
		}
	}
	return d
}

// heldBuilds is a Stager whose image step, for a digest it holds, waits until the test releases that digest (or the
// call's context ends) before it stages the image. It records each image step's start and end, in order.
type heldBuilds struct {
	agent.Stager
	mu     sync.Mutex
	held   map[string]chan struct{}
	events []string
	// fail, set for a digest (failAt) before its release, makes that image step fail once released.
	fail map[string]error
}

func newHeldBuilds(digests ...string) *heldBuilds {
	s := &heldBuilds{held: map[string]chan struct{}{}, fail: map[string]error{}}
	for _, d := range digests {
		s.held[d] = make(chan struct{})
	}
	return s
}

func (s *heldBuilds) record(ev string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
}

func (s *heldBuilds) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *heldBuilds) release(digest string) { close(s.held[digest]) }

// failAt makes digest's image step fail once it is released.
func (s *heldBuilds) failAt(digest string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[digest] = err
}

func (s *heldBuilds) failOf(digest string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fail[digest]
}

func (s *heldBuilds) Image(ctx context.Context, image, digest string, format agentapi.ImageFormat) (agent.ImageResult, error) {
	s.record("start " + digest)
	defer s.record("end " + digest)
	if c := s.held[digest]; c != nil {
		select {
		case <-c:
		case <-ctx.Done():
			return agent.ImageResult{}, ctx.Err()
		}
	}
	if err := s.failOf(digest); err != nil {
		return agent.ImageResult{}, err
	}
	return s.Stager.Image(ctx, image, digest, format)
}

// heldProbes holds the health probe of each listed Instance's engine, by UID, until the test releases it: until
// then the probe fails, so the engine stays starting.
type heldProbes struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

func newHeldProbes(uids ...string) *heldProbes {
	p := &heldProbes{held: map[string]chan struct{}{}}
	for _, u := range uids {
		p.held[u] = make(chan struct{})
	}
	return p
}

func (p *heldProbes) release(uid string) { close(p.held[uid]) }

func (p *heldProbes) wrap(socket string, e agent.Engine) agent.Engine {
	for uid, c := range p.held {
		if strings.Contains(socket, "/"+uid+"/") {
			return heldProbe{Engine: e, release: c}
		}
	}
	return e
}

type heldProbe struct {
	agent.Engine
	release chan struct{}
}

func (e heldProbe) Probe(ctx context.Context) error {
	select {
	case <-e.release:
		return e.Engine.Probe(ctx)
	default:
		return errors.New("the test holds this engine's health probe")
	}
}

// listStaging returns the listed Instance uid's staging in r, or the zero one.
func listStaging(r agentapi.Report, uid string) agentapi.Staging {
	if in := listInst(r, uid); in != nil && in.Staging != nil {
		return *in.Staging
	}
	return agentapi.Staging{}
}

func stagedDone(r agentapi.Report, uids ...string) bool {
	for _, u := range uids {
		if listStaging(r, u).Phase != agentapi.StagingDone {
			return false
		}
	}
	return true
}

// appStep is one fake Apptainer invocation: its subcommand, and for a pull the digest, for an exec the run directory
// it binds.
type appStep struct{ cmd, what string }

func (h *harness) appSteps() []appStep {
	var out []appStep
	for _, line := range readLines(h.t, h.appLog) {
		var inv appInvocation
		if err := json.Unmarshal([]byte(line), &inv); err != nil || len(inv.Argv) == 0 {
			continue
		}
		st := appStep{cmd: inv.Argv[0]}
		switch st.cmd {
		case "pull", "build":
			ref := inv.Argv[len(inv.Argv)-1]
			st.what = ref[strings.LastIndex(ref, "@")+1:]
		case "exec":
			for _, b := range execBinds(inv) {
				if b.dst == agentapi.ContainerRunDir {
					st.what = b.src
				}
			}
		}
		out = append(out, st)
	}
	return out
}

// cudaDevices returns every CUDA_VISIBLE_DEVICES value of an exec's container environment.
func cudaDevices(ex appInvocation) []string {
	var out []string
	for _, kv := range ex.Env {
		if v, ok := strings.CutPrefix(kv, "CUDA_VISIBLE_DEVICES="); ok {
			out = append(out, v)
		}
	}
	return out
}

// capArgs returns every argument of an exec's argv that names vLLM's cap.
func capArgs(ex appInvocation) []string {
	var out []string
	for _, a := range ex.Argv {
		if strings.HasPrefix(a, "--gpu-memory-utilization") || strings.HasPrefix(a, "--gpu_memory_utilization") {
			out = append(out, a)
		}
	}
	return out
}

// Image builds run one at a time (HBEP-259, phase 1, Start order and builds; the science agent's ruling 10 on the
// review round: cold builds in a shared job are serialised). Two Instances on one device, each with its own image:
// in the loop pass that starts A's build, B, which a wrong implementation would start in the same pass, reports
// itself queued, and stays queued while A's build is held; B's build starts only after A's has ended, and both
// images are pulled before any engine runs. Fails builds started together.
func TestSharedImagesAreBuiltOneAtATime(t *testing.T) {
	st := newHeldBuilds(shDigestA, shDigestB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A's image build started", 30*time.Second, func(r agentapi.Report) bool {
		s := listStaging(r, lUIDA)
		return s.Phase == agentapi.StagingInProgress && !strings.HasPrefix(s.Message, "image build queued")
	})
	if s := listStaging(r, lUIDB); s.Phase != agentapi.StagingInProgress || !strings.HasPrefix(s.Message, "image build queued") {
		t.Fatalf("in the pass that started A's build, B's staging is %+v: want queued behind A's build", s)
	}
	eventually(t, 30*time.Second, "A's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestA) })
	// While A's build is held, B stays queued in every report, and its image step never starts.
	for _, r := range reportsFrom(h, func(r agentapi.Report) bool { return listInst(r, lUIDB) != nil }) {
		if s := listStaging(r, lUIDB); s.Phase != "" && (s.Phase != agentapi.StagingInProgress || !strings.HasPrefix(s.Message, "image build queued")) {
			t.Fatalf("while A's build is held, B's staging is %+v", s)
		}
	}
	if slices.Contains(st.seen(), "start "+shDigestB) {
		t.Fatalf("B's image step started while A's was held: %v", st.seen())
	}
	st.release(shDigestA)
	eventually(t, 30*time.Second, "B's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestB) })
	if ev := st.seen(); slices.Index(ev, "end "+shDigestA) < 0 || slices.Index(ev, "end "+shDigestA) > slices.Index(ev, "start "+shDigestB) {
		t.Fatalf("the image steps ran %v: want A's to end before B's starts", ev)
	}
	st.release(shDigestB)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	steps := h.appSteps()
	var pulls []string
	firstExec := -1
	for n, s := range steps {
		if s.cmd == "pull" {
			pulls = append(pulls, s.what)
			if firstExec >= 0 {
				t.Errorf("a pull after an engine's exec: %+v", steps)
			}
		}
		if s.cmd == "exec" && firstExec < 0 {
			firstExec = n
		}
	}
	if !slices.Equal(pulls, []string{shDigestA, shDigestB}) {
		t.Errorf("the pulls were %v, want A's then B's", pulls)
	}
}

// No engine starts while another listed Instance's image is still to be built (HBEP-259, phase 1: every image is
// staged before any engine starts, so a build's peak in the RAM-disk TMPDIR never meets a loaded engine). A's image
// builds at once and B's is held: in the loop pass that finds A staged, where a wrong implementation would start
// A's engine, A has no worker, and none in any report while B's build is held; once B's image is built, A's engine
// and then B's run. Fails an engine started before every image is built.
func TestSharedEnginesStartAfterEveryImage(t *testing.T) {
	st := newHeldBuilds(shDigestB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA) })
	if w := listWorker0(listInst(r, lUIDA)); w != nil {
		t.Fatalf("in the pass that found A staged, with B's image still to build, A's engine started: %+v", w)
	}
	if s := listStaging(r, lUIDB); s.Phase == agentapi.StagingDone {
		t.Fatalf("B is staged although its build is held: %+v", s)
	}
	eventually(t, 30*time.Second, "B's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestB) })
	for _, r := range h.backend.Reports(hAllocUID) {
		for _, u := range []string{lUIDA, lUIDB} {
			if w := listWorker0(listInst(r, u)); w != nil {
				t.Fatalf("while B's build is held, %s's engine started: %+v", u, w)
			}
		}
	}
	if steps := h.appSteps(); slices.ContainsFunc(steps, func(s appStep) bool { return s.cmd == "exec" }) {
		t.Fatalf("an engine ran while B's build was held: %+v", steps)
	}
	st.release(shDigestB)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	eventually(t, 30*time.Second, "the execs recorded", func() bool { return len(h.execs()) == 2 })
	var order []string
	for _, s := range h.appSteps() {
		order = append(order, s.cmd)
	}
	if !slices.Equal(order, []string{"pull", "pull", "exec", "exec"}) {
		t.Errorf("the fake Apptainer ran %v: want both pulls, then the two engines", order)
	}
}

// Two engines on one device start one at a time, each after the one before answers its health check (HBEP-259, open
// question 5 as decided; spike 0's case (b): started together, the second engine's KV sizing was corrupted). Both
// engines' health probes are held. In the loop pass that finds both Instances staged, where a wrong implementation
// would start both engines, exactly one has started; the other has no worker in any report until the first is
// released and answers, and starts in the pass that sees it answer. Each engine carries its own cap. Fails engines
// started together on one device, and a second engine started before the first answers.
func TestTwoEnginesOnOneDeviceStartOneAtATime(t *testing.T) {
	probes := newHeldProbes(lUIDA, lUIDB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		engineWrapAt: probes.wrap})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("both Instances staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA, lUIDB) })
	wa, wb := listWorker0(listInst(r, lUIDA)), listWorker0(listInst(r, lUIDB))
	if (wa == nil) == (wb == nil) {
		t.Fatalf("in the pass that found both staged, A's worker is %+v and B's %+v: want exactly one started", wa, wb)
	}
	first, second := lUIDA, lUIDB
	if wa == nil {
		first, second = lUIDB, lUIDA
	}
	if w := listWorker0(listInst(r, first)); w.Phase != agentapi.PartStarting {
		t.Fatalf("the first engine is %s, want starting while its probe is held", w.Phase)
	}
	for _, r := range h.backend.Reports(hAllocUID) {
		if w := listWorker0(listInst(r, second)); w != nil {
			t.Fatalf("the second engine (%s) started while the first had not answered: %+v", second, w)
		}
	}
	probes.release(first)
	r = h.waitReport("the second engine started", 30*time.Second, func(r agentapi.Report) bool {
		return listWorker0(listInst(r, second)) != nil
	})
	// The first report with the second engine is the pass that saw the first answer: it shows the first running.
	if w := listWorker0(listInst(r, first)); w == nil || w.Phase != agentapi.PartRunning {
		t.Fatalf("the second engine started beside a first that is %+v: want it after the first answered", w)
	}
	for _, r := range reportsFrom(h, func(r agentapi.Report) bool { return listWorker0(listInst(r, second)) != nil }) {
		if w := listWorker0(listInst(r, first)); w == nil || w.Phase != agentapi.PartRunning {
			t.Fatalf("a report shows the second engine beside a first that is %+v", w)
		}
	}
	probes.release(second)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	eventually(t, 30*time.Second, "the execs recorded", func() bool { return len(h.execs()) == 2 })
	execs := h.execs()
	for _, c := range []struct{ uid, cap string }{{lUIDA, "--gpu-memory-utilization=0.5"}, {lUIDB, "--gpu-memory-utilization=0.375"}} {
		ex := execOf(t, execs, filepath.Join(h.runDir, c.uid, "run"))
		if got := capArgs(ex); !slices.Equal(got, []string{c.cap}) || ex.Argv[len(ex.Argv)-1] != c.cap {
			t.Errorf("%s's engine has the caps %v, last argument %q: want %q, once, at the end", c.uid, got, ex.Argv[len(ex.Argv)-1], c.cap)
		}
		if got := cudaDevices(ex); !slices.Equal(got, []string{"0"}) {
			t.Errorf("%s's engine sees the devices %v, want device 0 alone", c.uid, got)
		}
	}
}

// Engines on different devices do not wait on each other: both engines' health probes are held throughout, and in
// the loop pass that finds both Instances staged both engines have started, each starting on its own device, which
// each engine alone sees. Fails a one-at-a-time rule applied across devices (a wait on any other engine), the
// positive control of the test above; and the fixture's two devices are asserted apart, not only declared so.
func TestEnginesOnTwoDevicesStartWithoutWaitingOnEachOther(t *testing.T) {
	probes := newHeldProbes(lUIDA, lUIDB)
	h := newHarness(t, harnessOptions{hub: listHub(), engineWrapAt: probes.wrap, gpus: []agentapi.GPU{
		{Index: 0, Name: "A100", MemoryMiB: 81920}, {Index: 1, Name: "A100", MemoryMiB: 81920},
	}})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(1), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("both Instances staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA, lUIDB) })
	for _, u := range []string{lUIDA, lUIDB} {
		if w := listWorker0(listInst(r, u)); w == nil || w.Phase != agentapi.PartStarting {
			t.Fatalf("in the pass that found both staged, with both probes held, %s's engine is %+v: want started, starting", u, w)
		}
	}
	// A started worker's exec is recorded by the fake Apptainer's own process, which may not have written it yet.
	eventually(t, 30*time.Second, "both engines' execs recorded", func() bool { return len(h.execs()) == 2 })
	execs := h.execs()
	devs := map[string][]string{}
	for _, u := range []string{lUIDA, lUIDB} {
		devs[u] = cudaDevices(execOf(t, execs, filepath.Join(h.runDir, u, "run")))
	}
	if !slices.Equal(devs[lUIDA], []string{"0"}) || !slices.Equal(devs[lUIDB], []string{"1"}) {
		t.Fatalf("the engines see the devices %v: want A device 0 alone and B device 1 alone", devs)
	}
	probes.release(lUIDA)
	probes.release(lUIDB)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
}

// Each engine sees only its named device, whatever the launch and the job set: the job's CUDA_VISIBLE_DEVICES names
// devices 4 and 6, both launches set 0, and A names device 6, B device 4. The engine's one CUDA_VISIBLE_DEVICES is
// its device's registered index (nvidia-smi's, which the share record names), never the launch's value, the job's
// list or a position in it. Its cap is its share of that device as registered: device 6 registered 81559 MiB, so A's
// 48 GiB is 0.6026 (0.602655... rounded down), not the 0.6 of a nominal 80 GiB or of device 4's 81920 MiB; B's 30 GiB
// of device 4 is 0.375. The cap comes last, after the launch's command, unchanged. Fails the launch's or the job's
// devices winning, a device by position in the job's list, and a cap divided by another figure than the named
// device's registered total.
func TestEachEngineSeesOnlyItsDeviceCappedAtItsShareOfIt(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub(), baseEnv: []string{"CUDA_VISIBLE_DEVICES=4,6"}, gpus: []agentapi.GPU{
		{Index: 4, Name: "A100", MemoryMiB: 81920}, {Index: 6, Name: "H100", MemoryMiB: 81559},
	}})
	ea, eb := entryA(""), entryB("")
	eb.devices = "0" // both launches set device 0
	a := shEntry{ea, shDev(6), 48 * shGiB, shDigestA}
	b := shEntry{eb, shDev(4), 30 * shGiB, shDigestB}
	d := h.sharedState(a, b)
	h.set(d)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	eventually(t, 30*time.Second, "the execs recorded", func() bool { return len(h.execs()) == 2 })
	execs := h.execs()
	for n, c := range []struct{ uid, dev, cap string }{
		{lUIDA, "6", "--gpu-memory-utilization=0.6026"},
		{lUIDB, "4", "--gpu-memory-utilization=0.375"},
	} {
		ex := execOf(t, execs, filepath.Join(h.runDir, c.uid, "run"))
		if got := cudaDevices(ex); !slices.Equal(got, []string{c.dev}) {
			t.Errorf("%s's engine sees the devices %v, want %s alone", c.uid, got, c.dev)
		}
		want := append(slices.Clone(d.Instances[n].Launch.Command), c.cap)
		if got := ex.Argv[len(ex.Argv)-len(want):]; !slices.Equal(got, want) {
			t.Errorf("%s's engine runs %q, want its launch's command and then its cap: %q", c.uid, got, want)
		}
		if got := capArgs(ex); len(got) != 1 {
			t.Errorf("%s's engine has the caps %v, want one", c.uid, got)
		}
	}
}

// An Instance without a share or a device runs exactly as before, though the agent registered GPUs: its engine runs
// its launch's command as it is, with no cap, and sees the job's CUDA_VISIBLE_DEVICES as the job gives it. Fails a
// cap or a device given to an unshared engine.
func TestAnUnsharedInstanceRunsItsCommandAsItIs(t *testing.T) {
	h := newHarness(t, harnessOptions{baseEnv: []string{"CUDA_VISIBLE_DEVICES=3,5"}, gpus: []agentapi.GPU{
		{Index: 3, Name: "A100", MemoryMiB: 81920}, {Index: 5, Name: "A100", MemoryMiB: 81920},
	}})
	d := h.runState("", 1, 0, nil)
	h.set(d)
	h.waitReport("the Instance running", 30*time.Second, running)
	eventually(t, 30*time.Second, "the execs recorded", func() bool { return len(h.execs()) == 1 })
	execs := h.execs()
	if len(execs) != 1 {
		t.Fatalf("%d execs, want 1", len(execs))
	}
	ex := execs[0]
	last := -1
	for n, a := range ex.Argv {
		if a == "--bind" {
			last = n
		}
	}
	// After the last --bind and its value comes the image, then the command.
	if last < 0 || len(ex.Argv) < last+3 {
		t.Fatalf("the exec %q has no image after its binds", ex.Argv)
	}
	want := launch("", h.engLog).Command
	if got := ex.Argv[last+3:]; !slices.Equal(got, want) {
		t.Errorf("the unshared engine runs %q, want its launch's command as it is: %q", got, want)
	}
	if got := cudaDevices(ex); !slices.Equal(got, []string{"3,5"}) {
		t.Errorf("the unshared engine sees the devices %v, want the job's 3,5", got)
	}
}

// A lone Instance with a share is capped in the single form too (HBEP-259, phase 1: a member that finds its group's
// job running runs alone, capped): device 0 of 81920 MiB, 40 GiB, 0.5. And an Instance whose device the agent did
// not register never starts, neither uncapped nor on another device: its worker fails its start and says why. Fails
// a cap applied in list mode only, and a share run uncapped when its device is unknown.
func TestALoneSharedInstanceIsCappedAndAnUnregisteredDeviceNeverStarts(t *testing.T) {
	h := newHarness(t, harnessOptions{gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}}})
	d := h.runState("", 1, 0, nil)
	d.Instance.GPUIndex = shDev(0)
	d.Instance.Launch.ShareBytes = 40 * shGiB
	h.set(d)
	h.waitReport("the Instance running", 30*time.Second, running)
	eventually(t, 30*time.Second, "the execs recorded", func() bool { return len(h.execs()) == 1 })
	execs := h.execs()
	if len(execs) != 1 {
		t.Fatalf("%d execs, want 1", len(execs))
	}
	if got := execs[0].Argv[len(execs[0].Argv)-1]; got != "--gpu-memory-utilization=0.5" {
		t.Errorf("the lone shared engine's last argument is %q, want its cap --gpu-memory-utilization=0.5", got)
	}
	if got := cudaDevices(execs[0]); !slices.Equal(got, []string{"0"}) {
		t.Errorf("the lone shared engine sees %v, want device 0", got)
	}
	// A new Instance on device 2, which the agent did not register.
	d = h.runState("", 1, 0, nil)
	d.Instance.UID = "cccccccc-dddd-4eee-8fff-000000000002"
	d.Instance.GPUIndex = shDev(2)
	d.Instance.Launch.ShareBytes = 40 * shGiB
	h.set(d)
	r := h.waitReport("the new Instance's worker failed its start", 30*time.Second, func(r agentapi.Report) bool {
		w := worker0(r)
		return r.Instance != nil && r.Instance.UID == d.Instance.UID && w != nil && w.Phase == agentapi.PartExited
	})
	w := worker0(r)
	if w.ExitCode == nil || *w.ExitCode != 127 || !strings.Contains(w.LogTail, "device 2 is not a GPU this agent registered") {
		t.Errorf("the worker on an unregistered device: exit %v, log tail %q; want 127 and the reason", w.ExitCode, w.LogTail)
	}
	if n := len(h.execs()); n != 1 {
		t.Errorf("%d execs, want only the first Instance's: an engine ran on an unregistered device", n)
	}
}

// A shared Instance's device and share are fixed by its first desired state, as its launch is, and so is its one
// worker: a later desired state for the same Instance that drops the device and the share and asks for two workers
// (a contradiction no controller should send) starts no engine of it uncapped. The first worker keeps its process,
// and the second fails its start and says why, though the job's CUDA_VISIBLE_DEVICES has a device for it. Fails a
// later desired state's workers run from the shared launch on the job's devices, without the cap (Carbon's round).
func TestASharedInstanceNeverStartsMoreWorkersUncapped(t *testing.T) {
	h := newHarness(t, harnessOptions{baseEnv: []string{"CUDA_VISIBLE_DEVICES=0,1"}, gpus: []agentapi.GPU{
		{Index: 0, Name: "A100", MemoryMiB: 81920}, {Index: 1, Name: "A100", MemoryMiB: 81920},
	}})
	d := h.runState("", 1, 0, nil)
	d.Instance.GPUIndex = shDev(0)
	d.Instance.Launch.ShareBytes = 40 * shGiB
	h.set(d)
	r := h.waitReport("the shared Instance running", 30*time.Second, running)
	eventually(t, 30*time.Second, "the first worker's exec recorded", func() bool { return len(h.execs()) == 1 })
	pid := worker0(r).PID
	d = h.runState("", 1, 0, nil)
	d.Instance.Workers = append(d.Instance.Workers, agentapi.DesiredWorker{
		Name: agentapi.WorkerName(1), EngineSocket: agentapi.ContainerEngineSocket(agentapi.WorkerName(1)),
	})
	h.set(d)
	// The first report with worker-1 is from the pass that tried to start it: there it has failed its start, where a
	// wrong implementation would show it started.
	r = h.waitReport("worker-1 in a report", 30*time.Second, func(r agentapi.Report) bool {
		if r.Instance == nil {
			return false
		}
		for _, w := range r.Instance.Workers {
			if w.Name == agentapi.WorkerName(1) {
				return true
			}
		}
		return false
	})
	for _, w := range r.Instance.Workers {
		switch w.Name {
		case agentapi.WorkerName(0):
			if w.Phase != agentapi.PartRunning || w.PID != pid {
				t.Errorf("worker-0 is %s with PID %d, want still running as %d", w.Phase, w.PID, pid)
			}
		case agentapi.WorkerName(1):
			if w.Phase != agentapi.PartExited || w.ExitCode == nil || *w.ExitCode != 127 || !strings.Contains(w.LogTail, "is one worker's") {
				t.Errorf("worker-1 is %s, exit %v, log tail %q; want its start failed, 127 and the reason", w.Phase, w.ExitCode, w.LogTail)
			}
		}
	}
	if n := len(h.execs()); n != 1 {
		t.Errorf("%d execs, want the first worker's only: a second engine ran uncapped", n)
	}
}
