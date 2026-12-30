package agent_test

// A whole-Instance restart (HBEP-7's rung 2) of a listed Instance never builds its image beside a loaded co-tenant
// (HBEP-259, phase 1, Failures and release: A restage that needs a build; amended 2026-12-30): a build's peak in the
// RAM-disk TMPDIR counts against the job's memory, which the loaded engine shares. The agent refuses that build and
// reports why, for the controller to take the Instance to rung 3; a restage whose image is cached restages in place,
// and a rebuild with no engine loaded beside it still builds.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// pullsOf counts the fake Apptainer's pulls of digest: the image builds that ran for it.
func (h *harness) pullsOf(digest string) int {
	n := 0
	for _, s := range h.appSteps() {
		if s.cmd == "pull" && s.what == digest {
			n++
		}
	}
	return n
}

// A and B run on devices 0 and 1, each with its own image, so the rule is shown for any engine of the job, not only
// one on the restaged Instance's device.
//   - A's Instance generation rises to 2 with its image still staged: A restages in place, its staging done with no
//     reason, a new engine process at generation 2, and no second pull of its image. Fails a rung-2 restage refused,
//     or rebuilt, whatever the cache holds.
//   - A's image is then removed from the staging cache and its generation rises to 3, with B's engine running: A's
//     staging fails with the reason BuildBesideLoadedCoTenant and a message naming B, no pull of A's image runs, A
//     has no engine at generation 3, and B keeps its process. Fails a rebuild beside a loaded co-tenant.
//   - B is then removed and gone, and A's generation rises to 4 with its image still missing: with no engine loaded
//     beside it, A's image is pulled again and A runs. Fails a refusal of every rung-2 rebuild.
func TestARestageThatNeedsABuildBesideALoadedCoTenantIsRefused(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{
		{Index: 0, Name: "A100", MemoryMiB: 81920}, {Index: 1, Name: "A100", MemoryMiB: 81920},
	}})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(1), 30 * shGiB, shDigestB}
	at := func(gen int64, es ...shEntry) agentapi.DesiredState {
		d := h.sharedState(es...)
		d.Instances[0].Generation = gen // A is listed first
		return d
	}
	h.set(at(1, a, b))
	r := h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	pidA, pidB := listWorker0(listInst(r, lUIDA)).PID, listWorker0(listInst(r, lUIDB)).PID
	if n := h.pullsOf(shDigestA); n != 1 {
		t.Fatalf("A's image was pulled %d times at its first start, want 1", n)
	}
	bUntouched := func(when string, r agentapi.Report) {
		t.Helper()
		if w := listWorker0(listInst(r, lUIDB)); w == nil || w.Phase != agentapi.PartRunning || w.PID != pidB {
			t.Fatalf("%s, B's engine is %+v: want still running as process %d", when, w, pidB)
		}
	}

	// Rung 2 with the image cached: in place.
	h.set(at(2, a, b))
	r = h.waitReport("A running again at generation 2", 30*time.Second, func(r agentapi.Report) bool {
		in, w := listInst(r, lUIDA), listWorker0(listInst(r, lUIDA))
		return in != nil && in.Generation == 2 && w != nil && w.Phase == agentapi.PartRunning
	})
	if w := listWorker0(listInst(r, lUIDA)); w.PID == pidA {
		t.Fatalf("A's engine at generation 2 is the first process %d: want a new one", pidA)
	}
	if s := listStaging(r, lUIDA); s.Phase != agentapi.StagingDone || s.Reason != "" {
		t.Fatalf("A's cached restage's staging is %+v: want done, with no reason", s)
	}
	if n := h.pullsOf(shDigestA); n != 1 {
		t.Fatalf("A's image was pulled %d times by a restage that found it cached, want 1 in all", n)
	}
	bUntouched("after A's cached restage", r)

	// Rung 2 with the image gone, B's engine loaded: refused.
	img := filepath.Join(h.stagingDir, agentapi.StagedImagePath(shDigestA, agentapi.ImageFormatSIF))
	if err := os.Remove(img); err != nil {
		t.Fatalf("removing A's staged image: %v", err)
	}
	h.set(at(3, a, b))
	// The restage ends one of two ways: its staging fails, or A's image is pulled again (a build beside B's engine).
	r = h.waitReport("A's restage at generation 3 failed, or its image pulled again", 30*time.Second, func(r agentapi.Report) bool {
		return listStaging(r, lUIDA).Phase == agentapi.StagingFailed || h.pullsOf(shDigestA) > 1
	})
	s := listStaging(r, lUIDA)
	if s.Phase != agentapi.StagingFailed {
		t.Fatalf("A's restage at generation 3, beside B's loaded engine, pulled its image again (%d pulls); its staging is %+v: want it failed, with no build", h.pullsOf(shDigestA), s)
	}
	if s.Reason != "BuildBesideLoadedCoTenant" || !strings.Contains(s.Message, lUIDB) {
		t.Fatalf("A's refused restage's staging is %+v: want the reason BuildBesideLoadedCoTenant and a message naming B", s)
	}
	if w := listWorker0(listInst(r, lUIDA)); w != nil && w.Phase != agentapi.PartStopped {
		t.Fatalf("A's engine is %+v after its refused restage: want its old process stopped and no new one", w)
	}
	if n := h.pullsOf(shDigestA); n != 1 {
		t.Fatalf("A's image was pulled %d times: a build ran beside B's loaded engine", n)
	}
	if _, err := os.Stat(img); err == nil {
		t.Fatal("A's image is staged again: a build ran beside B's loaded engine")
	}
	bUntouched("after A's refused restage", r)

	// Control: with B gone, the same rebuild runs.
	h.set(at(3, a))
	h.waitReport("B gone", 30*time.Second, func(r agentapi.Report) bool { return listInst(r, lUIDB) == nil })
	refusals := func() int { return strings.Count(h.logs.String(), `msg="image build refused"`) }
	if n := refusals(); n != 1 {
		t.Fatalf("the agent logged %d build refusals by now, want the one of generation 3", n)
	}
	h.set(at(4, a))
	// The rebuild ends one of two ways: A runs at generation 4, or its build is refused a second time.
	r = h.waitReport("A running at generation 4, or a second refusal", 30*time.Second, func(r agentapi.Report) bool {
		in, w := listInst(r, lUIDA), listWorker0(listInst(r, lUIDA))
		return in != nil && in.Generation == 4 && w != nil && w.Phase == agentapi.PartRunning || refusals() > 1
	})
	if n := refusals(); n != 1 {
		t.Fatalf("A's rebuild at generation 4, with no co-tenant loaded, was refused (%d refusals logged): want it built", n)
	}
	if n := h.pullsOf(shDigestA); n != 2 {
		t.Fatalf("A's image was pulled %d times in all: want its rebuild with no co-tenant loaded to pull it again, 2", n)
	}
	if s := listStaging(r, lUIDA); s.Phase != agentapi.StagingDone || s.Reason != "" {
		t.Fatalf("A's rebuilt restage's staging is %+v: want done, with no reason", s)
	}
}
