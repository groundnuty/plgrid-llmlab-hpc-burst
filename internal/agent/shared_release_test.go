package agent_test

// The waits of a shared device end when what they wait for will never come (HBEP-259, phase 1, Start order and
// builds): a co-tenant whose staging failed, whose engine failed its start, that was refused, or that the desired
// state no longer lists. If a wait held in any of these cases, one co-tenant's failure would hold the other's engine
// forever. Each test makes the waiting Instance wait first, shown on a report, then ends the co-tenant's part in one
// of these ways, and asserts on the report of the loop pass that sees the end (where a wait that does not release
// would still hold) that the waiting engine has started. Never a timer.

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A co-tenant's staging fails: the engine waiting on its image starts. A's image builds and B's is held, so A,
// staged, waits; B's build is then released to fail, and the pass that finds B's staging failed starts A's engine.
// Fails a wait that counts a failed staging as an image still to come.
func TestAWaitEndsWhenACoTenantsStagingFails(t *testing.T) {
	st := newHeldBuilds(shDigestB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA) })
	if w := listWorker0(listInst(r, lUIDA)); w != nil {
		t.Fatalf("A's engine started while B's image is still to build: %+v", w)
	}
	eventually(t, 30*time.Second, "B's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestB) })
	st.failAt(shDigestB, errors.New("the test fails this image build"))
	st.release(shDigestB)
	r = h.waitReport("B's staging failed", 30*time.Second, func(r agentapi.Report) bool {
		return listStaging(r, lUIDB).Phase == agentapi.StagingFailed
	})
	if w := listWorker0(listInst(r, lUIDA)); w == nil {
		t.Fatalf("in the pass that found B's staging failed, A's engine did not start: A is %+v", listInst(r, lUIDA))
	}
	h.waitReport("A's engine running", 30*time.Second, listRunning(lUIDA))
}

// A co-tenant's engine fails its start: the engine waiting on it, on the same device, starts once the failed engine's
// process group has ended. Both engines' health probes are held, so the first started stays starting and the second
// waits; the first's leader is then killed. The rest of its group, its engine, honours the TERM the agent then sends,
// so the group ends soon after (amended 2026-12-30: the wait holds until the group has ended, which
// shared_wait_test.go pins with a group that lives on). Every report that shows the first exited and the second not
// yet started says the second waits for the first's engine to end, and the second starts, beside the first exited.
// Fails a wait that counts an exited engine as one still starting (an exited engine stays so until the controller
// raises its generation, so such a wait would never end).
func TestAWaitEndsWhenACoTenantsEngineFailsItsStart(t *testing.T) {
	probes := newHeldProbes(lUIDA, lUIDB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		engineWrapAt: probes.wrap})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("both Instances staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA, lUIDB) })
	wa, wb := listWorker0(listInst(r, lUIDA)), listWorker0(listInst(r, lUIDB))
	if (wa == nil) == (wb == nil) {
		t.Fatalf("with both staged, A's worker is %+v and B's %+v: want exactly one started", wa, wb)
	}
	first, second, w := lUIDA, lUIDB, wa
	if wa == nil {
		first, second, w = lUIDB, lUIDA, wb
	}
	if w.Phase != agentapi.PartStarting || w.PID <= 0 {
		t.Fatalf("the first engine is %+v, want starting with a PID", w)
	}
	if err := syscall.Kill(w.PID, syscall.SIGKILL); err != nil {
		t.Fatalf("killing the first engine's process %d: %v", w.PID, err)
	}
	firstExited := func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, first))
		return w != nil && w.Phase == agentapi.PartExited
	}
	r = h.waitReport("the second engine started", 30*time.Second, func(r agentapi.Report) bool {
		return listWorker0(listInst(r, second)) != nil
	})
	if !firstExited(r) {
		t.Fatalf("the second engine started beside a first that is %+v: want it exited", listWorker0(listInst(r, first)))
	}
	for _, r := range reportsFrom(h, firstExited) {
		if listWorker0(listInst(r, second)) != nil {
			break
		}
		if w := listWait(r, second); w == nil || w.Reason != "EngineEnding" || w.Instance != first {
			t.Fatalf("with the first engine exited and the second not started, the second reports the wait %+v: want EngineEnding on %s", w, first)
		}
	}
	probes.release(second)
	h.waitReport("the second engine running", 30*time.Second, listRunning(second))
}

// A refused co-tenant (its namespace cannot be made: a file planted at its directory's path) never builds, and
// holds back no engine: in the pass that stages A, A's engine starts on the device both name. Fails a wait that
// counts a refused Instance's image as still to come.
func TestAWaitEndsWhenACoTenantIsRefused(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}}})
	if err := os.WriteFile(filepath.Join(h.runDir, lUIDB), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA) })
	if s := listStaging(r, lUIDB); s.Phase != agentapi.StagingFailed {
		t.Fatalf("B's staging is %+v, want refused", s)
	}
	if w := listWorker0(listInst(r, lUIDA)); w == nil {
		t.Fatalf("in the pass that staged A, beside a refused B, A's engine did not start: %+v", listInst(r, lUIDA))
	}
	h.waitReport("A's engine running", 30*time.Second, listRunning(lUIDA))
}

// A co-tenant the desired state no longer lists holds back no engine: A, staged, waits on B's held image build; the
// desired state then lists A alone, and in the pass that idles B (B dropped, as it has no process left, or still
// reported with its staging cancelled) A's engine has started. Fails a wait that keeps counting an Instance the
// desired state no longer lists, for as long as the agent holds it.
func TestAWaitEndsWhenACoTenantIsRemoved(t *testing.T) {
	st := newHeldBuilds(shDigestB)
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		stagerWrap: func(s agent.Stager) agent.Stager { st.Stager = s; return st }})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 30 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("A staged", 30*time.Second, func(r agentapi.Report) bool { return stagedDone(r, lUIDA) })
	if w := listWorker0(listInst(r, lUIDA)); w != nil {
		t.Fatalf("A's engine started while B's image is still to build: %+v", w)
	}
	eventually(t, 30*time.Second, "B's image step to start", func() bool { return slices.Contains(st.seen(), "start "+shDigestB) })
	h.set(h.sharedState(a))
	r = h.waitReport("B idled", 30*time.Second, func(r agentapi.Report) bool {
		return listInst(r, lUIDB) == nil || listStaging(r, lUIDB).Phase == ""
	})
	if w := listWorker0(listInst(r, lUIDA)); w == nil {
		t.Fatalf("in the pass that idled B, A's engine did not start: %+v; the report lists %v", listInst(r, lUIDA), listUIDs(r))
	}
	h.waitReport("A's engine running", 30*time.Second, listRunning(lUIDA))
}
