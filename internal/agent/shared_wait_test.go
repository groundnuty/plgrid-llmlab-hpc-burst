package agent_test

// A listed Instance held back by a co-tenant says so in its report (HBEP-259, phase 1, Start order and builds: A
// waiting Instance says why; amended 2026-12-30): what it waits for and on which Instance, so a wait is never a silent
// "staging done, no worker", and nothing once the wait ends. And an engine on a device waits for any other engine
// there that is ending, after a crash or a stop, until that engine's process group has ended. Every wait is asserted
// on a report from the loop pass in which a wrong implementation would have started the waiting part, or would have
// said another reason, never on a timer; every expected reason and UID is written out.

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// listWait is the listed Instance uid's reported wait in r, or nil.
func listWait(r agentapi.Report, uid string) *agentapi.Wait {
	if in := listInst(r, uid); in != nil {
		return in.Waiting
	}
	return nil
}

// wantWait fails unless the listed Instance uid's reported wait in r has the reason, names the Instance on, and
// carries a message.
func wantWait(t *testing.T, when string, r agentapi.Report, uid, reason, on string) {
	t.Helper()
	w := listWait(r, uid)
	if w == nil || w.Reason != reason || w.Instance != on || w.Message == "" {
		t.Fatalf("%s, %s reports the wait %+v: want reason %q on Instance %s, with a message", when, uid, w, reason, on)
	}
}

// wantNoWait fails if the listed Instance uid reports a wait in r.
func wantNoWait(t *testing.T, when string, r agentapi.Report, uid string) {
	t.Helper()
	if w := listWait(r, uid); w != nil {
		t.Fatalf("%s, %s reports the wait %+v: want none", when, uid, *w)
	}
}

// Each wait of a shared job's start says what it waits for and on which Instance, and goes once the wait ends. A and B
// share device 0, each with its own image; both builds and both health probes are held:
//   - in the pass that starts A's build, B's staging is queued and says it waits for A's image build (ImageBuild, A),
//     while A, building, waits on nothing;
//   - once A's build has ended and B's runs, B waits on nothing, and A, staged, says its engine waits for B's image
//     (Image, B);
//   - once B's image is staged, one engine starts and the other says it waits for that engine's health check
//     (EngineStarting);
//   - once that engine answers, the other starts and says nothing, and with both running neither says anything.
//
// Fails a wait that is not reported, one reported with the wrong reason or Instance, and one still reported after it
// has ended (B's queue while its own build runs, a start wait once the engine runs).
func TestAWaitingInstanceSaysWhatItWaitsForAndOnWhich(t *testing.T) {
	st := newHeldBuilds(shDigestA, shDigestB)
	probes := newHeldProbes(lUIDA, lUIDB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }, engineWrapAt: probes.wrap})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A's image build started", 30*time.Second, func(r agentapi.Report) bool {
		s := listStaging(r, lUIDA)
		return s.Phase == agentapi.StagingInProgress && !strings.HasPrefix(s.Message, "image build queued")
	})
	wantWait(t, "in the pass that started A's build", r, lUIDB, "ImageBuild", lUIDA)
	wantNoWait(t, "in the pass that started A's build", r, lUIDA)
	eventually(t, 30*time.Second, "A's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestA) })

	st.release(shDigestA)
	r = h.waitReport("A staged, B's image still held", 30*time.Second, func(r agentapi.Report) bool {
		return stagedDone(r, lUIDA) && slices.Contains(st.seen(), "start "+shDigestB)
	})
	if s := listStaging(r, lUIDB); s.Phase != agentapi.StagingInProgress || strings.HasPrefix(s.Message, "image build queued") {
		t.Fatalf("with A staged and B's build started, B's staging is %+v: want its build in progress", s)
	}
	if w := listWorker0(listInst(r, lUIDA)); w != nil {
		t.Fatalf("A's engine started while B's image is held: %+v", w)
	}
	wantWait(t, "with A staged and B's image held", r, lUIDA, "Image", lUIDB)
	wantNoWait(t, "with B's own build running", r, lUIDB)

	st.release(shDigestB)
	r = h.waitReport("both Instances staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA, lUIDB) })
	wa, wb := listWorker0(listInst(r, lUIDA)), listWorker0(listInst(r, lUIDB))
	if (wa == nil) == (wb == nil) {
		t.Fatalf("with both staged, A's worker is %+v and B's %+v: want exactly one started", wa, wb)
	}
	first, second := lUIDA, lUIDB
	if wa == nil {
		first, second = lUIDB, lUIDA
	}
	wantWait(t, "with the first engine starting", r, second, "EngineStarting", first)
	wantNoWait(t, "with its engine starting", r, first)

	probes.release(first)
	r = h.waitReport("the second engine started", 30*time.Second, func(r agentapi.Report) bool {
		return listWorker0(listInst(r, second)) != nil
	})
	wantNoWait(t, "in the pass that started the second engine", r, second)
	wantNoWait(t, "with the first engine running", r, first)

	probes.release(second)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	for _, r := range reportsFrom(h, listRunning(lUIDA, lUIDB)) {
		wantNoWait(t, "with both engines running", r, lUIDA)
		wantNoWait(t, "with both engines running", r, lUIDB)
	}
}

// An engine held back by a co-tenant whose image waits in turn for its file list says so (FileList): A on device 0
// is staged while B, on device 1, has no checks.verify.files in its desired state yet, so B's staging waits for them
// and A's engine waits for B's image. B's own wait is for its desired state, not on another Instance, so B reports
// none. Once B's desired state carries its files and B's (held) build runs, A says it waits for B's image (Image);
// once B's image is staged both engines run and neither says anything. Fails a wait on a co-tenant's file list
// reported as a wait for its image, or not at all.
func TestAWaitOnACoTenantsFileListSaysSo(t *testing.T) {
	st := newHeldBuilds(shDigestB)
	h := newHarness(t, harnessOptions{hub: listHub(), stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st },
		gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}, {Index: 1, Name: "A100", MemoryMiB: 81920}}})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(1), 30 * shGiB, shDigestB}
	d := h.sharedState(a, b)
	d.Instances[1].Checks = nil
	h.set(d)
	r := h.waitReport("A staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA) })
	if s := listStaging(r, lUIDB); !strings.HasPrefix(s.Message, "file list awaited") {
		t.Fatalf("B's staging is %+v: want it waiting for its file list", s)
	}
	if w := listWorker0(listInst(r, lUIDA)); w != nil {
		t.Fatalf("A's engine started while B's image waits for its file list: %+v", w)
	}
	wantWait(t, "with B's file list awaited", r, lUIDA, "FileList", lUIDB)
	wantNoWait(t, "with its own file list awaited", r, lUIDB)

	h.set(h.sharedState(a, b))
	eventually(t, 30*time.Second, "B's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestB) })
	r = h.waitReport("B's build in progress", 30*time.Second, func(r agentapi.Report) bool {
		s := listStaging(r, lUIDB)
		return s.Phase == agentapi.StagingInProgress && !strings.HasPrefix(s.Message, "file list awaited")
	})
	wantWait(t, "with B's build in progress", r, lUIDA, "Image", lUIDB)

	st.release(shDigestB)
	h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	for _, r := range reportsFrom(h, listRunning(lUIDA, lUIDB)) {
		wantNoWait(t, "with both engines running", r, lUIDA)
		wantNoWait(t, "with both engines running", r, lUIDB)
	}
}

// listEnginePIDs returns the PIDs the engine double of the listed Instance uid wrote to its own log: with ignore-term,
// the engine and its child.
func listEnginePIDs(t *testing.T, h *harness, uid string) []int {
	t.Helper()
	var pids []int
	for _, line := range readLines(t, h.engLogOf(uid)) {
		var rec struct {
			PIDs []int `json:"pids"`
		}
		if json.Unmarshal([]byte(line), &rec) == nil {
			pids = append(pids, rec.PIDs...)
		}
	}
	if len(pids) != 2 {
		t.Fatalf("%s's engine double logged the PIDs %v: want its engine and its child", uid, pids)
	}
	return pids
}

// dyingCoTenant starts A alone on device 0, its engine ignoring TERM and its health probe held, so it stays starting;
// then lists B on the same device beside it, and returns once B is staged and waits on A's engine start. The stop
// grace is far longer than the test, so nothing but the test kills what is left of A's process group; a clean-up kills
// it, registered after the harness's, so it runs first. It returns A's leader PID (the group's ID), the engine's and
// its child's PIDs, and the desired state of B alone.
func dyingCoTenant(t *testing.T) (h *harness, pgid int, rest []int, bAlone agentapi.DesiredState) {
	t.Helper()
	probes := newHeldProbes(lUIDA)
	h = newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		engineWrapAt: probes.wrap})
	a := shEntry{entryA("ignore-term"), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	long := func(d agentapi.DesiredState) agentapi.DesiredState {
		d.Settings.StopGrace = agentapi.Duration(10 * time.Minute)
		return d
	}
	h.set(long(h.sharedState(a)))
	r := h.waitReport("A's engine starting", 30*time.Second, func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Phase == agentapi.PartStarting && w.PID > 0
	})
	pgid = listWorker0(listInst(r, lUIDA)).PID
	t.Cleanup(func() { _ = syscall.Kill(-pgid, syscall.SIGKILL) })
	eventually(t, 30*time.Second, "A's engine and its child logged", func() bool {
		return strings.Contains(strings.Join(readLines(t, h.engLogOf(lUIDA)), "\n"), `"pids"`)
	})
	rest = listEnginePIDs(t, h, lUIDA)
	h.set(long(h.sharedState(a, b)))
	r = h.waitReport("B staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDB) })
	if w := listWorker0(listInst(r, lUIDB)); w != nil {
		t.Fatalf("B's engine started beside A's starting one: %+v", w)
	}
	wantWait(t, "with A's engine starting", r, lUIDB, "EngineStarting", lUIDA)
	return h, pgid, rest, long(h.sharedState(b))
}

// stillRuns fails unless every one of pids is a live process: the rest of the dying co-tenant's group, so the report
// before it shows a group that has not ended.
func stillRuns(t *testing.T, pids []int) {
	t.Helper()
	for _, p := range pids {
		if !processLives(p) {
			t.Fatalf("process %d of A's group is gone already: the test cannot show the group still ending", p)
		}
	}
}

// A co-tenant that crashes on the device still holds the next engine's start until its whole process group has ended
// (HBEP-259, phase 1, Start order and builds; amended 2026-12-30). A's leader is killed while its engine starts; the
// engine, which ignores TERM, and its child live on in A's group. In the pass that finds A exited, where a start wait
// that ends at the exit would start B's engine, B has no worker and says it waits for A's engine to end
// (EngineEnding, A), with the rest of A's group shown still running after that report. The test then kills the rest
// of A's group, and B's engine starts in the pass that sees the group end, saying nothing. Fails a wait that ends when
// the crashed engine's leader exits, before its group has.
func TestACrashedCoTenantHoldsTheDeviceUntilItsProcessGroupEnds(t *testing.T) {
	h, pgid, rest, _ := dyingCoTenant(t)
	if err := syscall.Kill(pgid, syscall.SIGKILL); err != nil {
		t.Fatalf("killing A's leader %d: %v", pgid, err)
	}
	r := h.waitReport("A's engine exited", 30*time.Second, func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Phase == agentapi.PartExited
	})
	stillRuns(t, rest)
	if w := listWorker0(listInst(r, lUIDB)); w != nil {
		t.Fatalf("in the pass that found A exited, with the rest of its group still running, B's engine started: %+v", w)
	}
	wantWait(t, "with A exited and its group still running", r, lUIDB, "EngineEnding", lUIDA)

	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil {
		t.Fatalf("killing the rest of A's group %d: %v", pgid, err)
	}
	r = h.waitReport("B's engine started", 30*time.Second, func(r agentapi.Report) bool { return listWorker0(listInst(r, lUIDB)) != nil })
	wantNoWait(t, "in the pass that started B's engine", r, lUIDB)
	for _, p := range rest {
		if processLives(p) {
			t.Fatalf("B's engine started while process %d of A's group still runs", p)
		}
	}
	h.waitReport("B's engine running", 30*time.Second, listRunning(lUIDB))
}

// A co-tenant told to stop holds the next engine's start until its whole process group has ended (amended 2026-12-30).
// A, starting on the device, is removed from the desired state; its engine ignores TERM, so A is stopping, and its
// group lives on. In the pass that finds A stopping, where a start wait on a starting engine alone would start B's,
// B has no worker and says it waits for A's engine to end (EngineEnding, A), with A's group shown still running after
// that report. Once the test kills A's group, B's engine starts, saying nothing. Fails a wait that does not count an
// engine being stopped.
func TestAStoppingCoTenantHoldsTheDeviceUntilItsProcessGroupEnds(t *testing.T) {
	h, pgid, rest, bAlone := dyingCoTenant(t)
	h.set(bAlone)
	r := h.waitReport("A stopping", 30*time.Second, func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Phase == agentapi.PartStopping
	})
	stillRuns(t, append([]int{pgid}, rest...))
	if w := listWorker0(listInst(r, lUIDB)); w != nil {
		t.Fatalf("in the pass that found A stopping, with its group still running, B's engine started: %+v", w)
	}
	wantWait(t, "with A stopping and its group still running", r, lUIDB, "EngineEnding", lUIDA)

	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil {
		t.Fatalf("killing A's group %d: %v", pgid, err)
	}
	r = h.waitReport("B's engine started", 30*time.Second, func(r agentapi.Report) bool { return listWorker0(listInst(r, lUIDB)) != nil })
	wantNoWait(t, "in the pass that started B's engine", r, lUIDB)
	if w := listWorker0(listInst(r, lUIDA)); w != nil && w.Phase == agentapi.PartStopping {
		t.Fatalf("B's engine started beside A still stopping: %+v", w)
	}
	h.waitReport("B's engine running", 30*time.Second, listRunning(lUIDB))
}

// A start and a stop in one desired state: every stop of a loop pass comes before any start (amended 2026-12-30: no
// engine starts on a device while another engine there is ending). B, listed first, and A share device 0, both running;
// A's engine ignores TERM and the stop grace is far longer than the test. B's engine is killed, whole group, so it has
// exited and nothing of it is left. Then one desired state restarts B (its worker generation 1) and stops A's engine:
// A no longer listed, or A's worker generation raised (rung 1; a rung-2 raise holds B for A's image from the pass's
// start, which shared_restage_test.go pins). In the pass that applies it, where an agent that ran B's restart before
// A's stop would start B beside an A being stopped, B has not restarted and says it waits for A's engine to end
// (EngineEnding, A), with A's group shown still running. Once the test kills A's group, B restarts. Fails a pass that
// starts an engine and only then begins to stop another on its device.
func TestAStartAndAStopInOnePassStopFirst(t *testing.T) {
	for _, c := range []struct {
		name string
		next func(h *harness, a, b shEntry) agentapi.DesiredState
		// restarted: A runs a new engine after the stop, which ignores TERM too.
		restarted bool
	}{
		{"A no longer listed", func(h *harness, a, b shEntry) agentapi.DesiredState { return h.sharedState(b) }, false},
		{"A's worker generation raised", func(h *harness, a, b shEntry) agentapi.DesiredState {
			a.workerGen = 1
			return h.sharedState(b, a)
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}}})
			groupsEnded := watchGroupEnds(t)
			a := shEntry{entryA("ignore-term"), shDev(0), 40 * shGiB, shDigestA}
			b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
			long := func(d agentapi.DesiredState) agentapi.DesiredState {
				d.Settings.StopGrace = agentapi.Duration(10 * time.Minute)
				return d
			}
			h.set(long(h.sharedState(b, a)))
			r := h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
			pgidA, pgidB := listWorker0(listInst(r, lUIDA)).PID, listWorker0(listInst(r, lUIDB)).PID
			t.Cleanup(func() { _ = syscall.Kill(-pgidA, syscall.SIGKILL) })
			eventually(t, 30*time.Second, "A's engine and its child logged", func() bool {
				return strings.Contains(strings.Join(readLines(t, h.engLogOf(lUIDA)), "\n"), `"pids"`)
			})
			rest := listEnginePIDs(t, h, lUIDA)
			if err := syscall.Kill(-pgidB, syscall.SIGKILL); err != nil {
				t.Fatalf("killing B's group %d: %v", pgidB, err)
			}
			h.waitReport("B's engine exited", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDB))
				return w != nil && w.Phase == agentapi.PartExited
			})
			groupsEnded(pgidB)
			b.workerGen = 1
			h.set(long(c.next(h, a, b)))
			r = h.waitReport("A stopping", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDA))
				return w != nil && w.Phase == agentapi.PartStopping
			})
			stillRuns(t, append([]int{pgidA}, rest...))
			if w := listWorker0(listInst(r, lUIDB)); w == nil || w.Phase != agentapi.PartExited || w.Generation != 0 {
				t.Fatalf("in the pass that began A's stop, with A's group still running, B's worker is %+v: want its first process still exited, not restarted", w)
			}
			wantWait(t, "with A stopping and its group still running", r, lUIDB, "EngineEnding", lUIDA)
			if err := syscall.Kill(-pgidA, syscall.SIGKILL); err != nil {
				t.Fatalf("killing A's group %d: %v", pgidA, err)
			}
			h.waitReport("B restarted", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDB))
				return w != nil && w.Generation == 1 && w.Phase == agentapi.PartRunning
			})
			if !c.restarted {
				return
			}
			// A's restarted engine ignores TERM too: the test kills it, so the agent's own end does not wait out the
			// stop grace.
			r = h.waitReport("A's new engine running", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDA))
				return w != nil && w.Generation == 1 && w.Phase == agentapi.PartRunning
			})
			pg := listWorker0(listInst(r, lUIDA)).PID
			if err := syscall.Kill(-pg, syscall.SIGKILL); err != nil {
				t.Fatalf("killing A's new group %d: %v", pg, err)
			}
			h.waitReport("A's new engine gone", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDA))
				return w != nil && w.Phase == agentapi.PartExited
			})
		})
	}
}

// A desired state the agent does not act on changes nothing, the reported waits included (HBEP-259, phase 1, The
// agent: Two kinds of failure: "what it already runs keeps running, and nothing of the refused state reaches its
// report"; Start order and builds: "a wait is never a silent 'staging Done, no worker'"). B waits on A's starting
// engine (EngineStarting, A); then the desired state turns malformed (a third Instance names device 0 with no share)
// or carries an Action this agent does not know. Once the agent has taken it (its log says so), every report, two at
// least, still shows B staged with no worker and saying it waits on A. Fails a wait cleared by a pass that then acts
// on nothing.
func TestAWaitOutlivesADesiredStateTheAgentDoesNotActOn(t *testing.T) {
	for _, c := range []struct {
		name string
		next func(h *harness) agentapi.DesiredState
		log  string // what the agent's log says once it has taken the desired state
	}{
		{"malformed: a named device with no share", func(h *harness) agentapi.DesiredState {
			a := shEntry{entryA("ignore-term"), shDev(0), 40 * shGiB, shDigestA}
			b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
			ce := entryA("")
			ce.uid = "c3c3c3c3-0000-4000-8000-00000000000c"
			d := h.sharedState(a, b, shEntry{ce, shDev(0), 0, ""})
			d.Settings.StopGrace = agentapi.Duration(10 * time.Minute)
			return d
		}, "it names device 0 and has no share"},
		{"an unknown Action", func(h *harness) agentapi.DesiredState {
			a := shEntry{entryA("ignore-term"), shDev(0), 40 * shGiB, shDigestA}
			b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
			d := h.sharedState(a, b)
			d.Action = "frobnicate"
			d.Settings.StopGrace = agentapi.Duration(10 * time.Minute)
			return d
		}, "action=frobnicate"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, _, _, _ := dyingCoTenant(t)
			h.set(c.next(h))
			eventually(t, 30*time.Second, "the agent to take the desired state", func() bool { return strings.Contains(h.logs.String(), c.log) })
			n := len(h.backend.Reports(hAllocUID))
			eventually(t, 30*time.Second, "two more reports", func() bool { return len(h.backend.Reports(hAllocUID)) >= n+2 })
			for _, r := range h.backend.Reports(hAllocUID)[n:] {
				if w := listWorker0(listInst(r, lUIDB)); w != nil {
					t.Fatalf("B's engine started under a desired state the agent does not act on: %+v", w)
				}
				wantWait(t, "under a desired state the agent does not act on", r, lUIDB, "EngineStarting", lUIDA)
			}
		})
	}
}

// watchGroupEnds installs the agent's exit-order seam and returns a function that waits until the agent's loop has
// handled the end of the process group of each of the leader PIDs given: a report shows a killed worker exited as soon
// as its leader has, but the worker counts as live (its group being cleaned up) until the agent has seen the whole
// group end, which no report field shows. A test that kills a group and then sends a desired state that restarts it
// waits for this first, so that state meets the worker gone. The seam is removed at the test's end, before the
// harness's agent stops.
func watchGroupEnds(t *testing.T) func(pids ...int) {
	var mu sync.Mutex
	ended := map[int]bool{}
	t.Cleanup(agent.SetExitOrderForTest(nil, func(pid int) {
		mu.Lock()
		defer mu.Unlock()
		ended[pid] = true
	}))
	return func(pids ...int) {
		t.Helper()
		eventually(t, 30*time.Second, "the agent to handle the end of the killed groups", func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, p := range pids {
				if !ended[p] {
					return false
				}
			}
			return true
		})
	}
}

// stubbornImage is a Stager whose image step for one digest, at its first call, holds until the test releases it,
// whatever becomes of the call's context: a cancelled staging's image step still unwinding.
type stubbornImage struct {
	agent.Stager
	digest           string
	started, release chan struct{}
	startOnce, once  sync.Once
}

func (s *stubbornImage) Image(ctx context.Context, image, digest string, format agentapi.ImageFormat) (agent.ImageResult, error) {
	if digest == s.digest {
		s.startOnce.Do(func() { close(s.started) })
		<-s.release
	}
	return s.Stager.Image(ctx, image, digest, format)
}

func (s *stubbornImage) free() { s.once.Do(func() { close(s.release) }) }

// An Instance's own cancelled image step is no co-tenant's: A, listed alone, starts staging, and its image step holds;
// its Instance generation then rises (rung 2), which cancels that staging, and the new staging is queued until the old
// image step returns, since image steps run one at a time. In that queue A reports no wait, where a wait naming the
// first running image step's Instance would name A itself. Once the old step returns, A restages and runs at
// generation 2. Fails a listed Instance reported waiting on itself.
func TestAnInstanceNeverWaitsOnItsOwnImageStep(t *testing.T) {
	st := &stubbornImage{digest: shDigestA, started: make(chan struct{}), release: make(chan struct{})}
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }})
	t.Cleanup(st.free) // registered after the harness's, so it runs first: the agent's end waits for the image step
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	h.set(h.sharedState(a))
	select {
	case <-st.started:
	case <-time.After(30 * time.Second):
		t.Fatal("A's image step did not start")
	}
	d := h.sharedState(a)
	d.Instances[0].Generation = 2
	h.set(d)
	r := h.waitReport("A's new staging queued behind its own old image step", 30*time.Second, func(r agentapi.Report) bool {
		return strings.HasPrefix(listStaging(r, lUIDA).Message, "image build queued")
	})
	wantNoWait(t, "with A's new staging queued behind its own old image step", r, lUIDA)
	st.free()
	h.waitReport("A running at generation 2", 30*time.Second, func(r agentapi.Report) bool {
		in, w := listInst(r, lUIDA), listWorker0(listInst(r, lUIDA))
		return in != nil && in.Generation == 2 && w != nil && w.Phase == agentapi.PartRunning
	})
	for _, r := range h.backend.Reports(hAllocUID) {
		if w := listWait(r, lUIDA); w != nil {
			t.Fatalf("A, listed alone, reported the wait %+v", *w)
		}
	}
}
