package agent_test

// A whole-Instance restart (HBEP-7's rung 2) of a listed Instance never builds its image beside a loaded co-tenant
// (HBEP-259, phase 1, Failures and release: A restage that needs a build; amended 2026-12-30): a build's peak in the
// RAM-disk TMPDIR counts against the job's memory, which the loaded engine shares. The agent refuses that build and
// reports why, for the controller to take the Instance to rung 3; a restage whose image is cached restages in place,
// and a rebuild with no engine loaded beside it still builds.

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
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

// restageBesideARestart drives a rung-2 restage of B (device 1) beside a rung-1 restart of A (device 0), A listed
// first, so A's turn in the pass comes before B's (HBEP-259, phase 1, What the gates cover: "A listed Instance's engine
// waits for every listed Instance's image"; Failures and release: a restage whose image is cached, or that rebuilds
// with no co-tenant loaded, restages in place). Both run; A's engine is killed, whole group (it crashed), and so is
// B's unless oldStillStops, where B's engine ignores TERM and the stop grace is far longer than the test; when rebuild,
// B's image is removed from the staging cache. Then one desired state restarts A (its worker generation 1) and restages
// B (its Instance generation 2). Asserted, each on the report of the pass where a wrong gate shows:
//   - oldStillStops: in the pass that finds B's old engine stopping, with its group shown still running, A has not
//     restarted and says it waits for B's image (Image, B); the test then kills B's old group;
//   - B's restage is not refused (no BuildBesideLoadedCoTenant, no "image build refused" in the log): it stays in place;
//   - in the first report with B's new engine, A has restarted: A waited for B's image step only, not for longer;
//   - rebuild: B's image is pulled once more, and the report announcing that build shows A not restarted, waiting for
//     B's image; cached: no pull.
func restageBesideARestart(t *testing.T, rebuild, oldStillStops bool) {
	t.Helper()
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{
		{Index: 0, Name: "A100", MemoryMiB: 81920}, {Index: 1, Name: "A100", MemoryMiB: 81920},
	}})
	modesB := ""
	if oldStillStops {
		modesB = "ignore-term"
	}
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	b := shEntry{entryB(modesB), shDev(1), 30 * shGiB, shDigestB}
	state := func(aWorkerGen, bGen int64) agentapi.DesiredState {
		a := a
		a.workerGen = aWorkerGen
		d := h.sharedState(a, b)
		d.Instances[1].Generation = bGen
		d.Settings.StopGrace = agentapi.Duration(10 * time.Minute)
		return d
	}
	h.set(state(0, 1))
	r := h.waitReport("both engines running", 30*time.Second, listRunning(lUIDA, lUIDB))
	pgidA, pgidB := listWorker0(listInst(r, lUIDA)).PID, listWorker0(listInst(r, lUIDB)).PID
	t.Cleanup(func() { _ = syscall.Kill(-pgidB, syscall.SIGKILL) })
	var rest []int
	if oldStillStops {
		eventually(t, 30*time.Second, "B's engine and its child logged", func() bool {
			return strings.Contains(strings.Join(readLines(t, h.engLogOf(lUIDB)), "\n"), `"pids"`)
		})
		rest = listEnginePIDs(t, h, lUIDB)
	}
	if rebuild {
		if err := os.Remove(filepath.Join(h.stagingDir, agentapi.StagedImagePath(shDigestB, agentapi.ImageFormatSIF))); err != nil {
			t.Fatalf("removing B's staged image: %v", err)
		}
	}
	groupsEnded := watchGroupEnds(t)
	crashed, groups := []string{lUIDA}, []int{pgidA}
	if err := syscall.Kill(-pgidA, syscall.SIGKILL); err != nil {
		t.Fatalf("killing A's group: %v", err)
	}
	if !oldStillStops {
		crashed, groups = append(crashed, lUIDB), append(groups, pgidB)
		if err := syscall.Kill(-pgidB, syscall.SIGKILL); err != nil {
			t.Fatalf("killing B's group: %v", err)
		}
	}
	h.waitReport("the killed engines exited", 30*time.Second, func(r agentapi.Report) bool {
		for _, u := range crashed {
			if w := listWorker0(listInst(r, u)); w == nil || w.Phase != agentapi.PartExited {
				return false
			}
		}
		return true
	})
	groupsEnded(groups...)
	pulls := h.pullsOf(shDigestB)
	refusals := func() int { return strings.Count(h.logs.String(), `msg="image build refused"`) }

	before := len(h.backend.Reports(hAllocUID)) // the reports of B's first start, its first build's announcement among them
	h.set(state(1, 2))
	if oldStillStops {
		r = h.waitReport("B's old engine stopping", 30*time.Second, func(r agentapi.Report) bool {
			w := listWorker0(listInst(r, lUIDB))
			return w != nil && w.Phase == agentapi.PartStopping
		})
		stillRuns(t, append([]int{pgidB}, rest...))
		if w := listWorker0(listInst(r, lUIDA)); w == nil || w.Generation != 0 || w.Phase != agentapi.PartExited {
			t.Fatalf("with B's old engine still stopping, before B's restage has staged anything, A's worker is %+v: want its crashed process, not restarted", w)
		}
		wantWait(t, "with B's old engine still stopping", r, lUIDA, "Image", lUIDB)
		if err := syscall.Kill(-pgidB, syscall.SIGKILL); err != nil {
			t.Fatalf("killing B's old group: %v", err)
		}
	}
	// The restage ends one of two ways: refused, which sends B to rung 3, or in place, B's new engine started.
	r = h.waitReport("B's restage refused, or B's new engine started", 30*time.Second, func(r agentapi.Report) bool {
		in := listInst(r, lUIDB)
		return listStaging(r, lUIDB).Phase == agentapi.StagingFailed || in != nil && in.Generation == 2 && listWorker0(in) != nil
	})
	if s := listStaging(r, lUIDB); s.Phase == agentapi.StagingFailed {
		t.Fatalf("B's rung-2 restage failed beside A's restart (%s): staging %+v; A's worker %+v", s.Reason, s, listWorker0(listInst(r, lUIDA)))
	}
	if w := listWorker0(listInst(r, lUIDA)); w == nil || w.Generation != 1 {
		t.Fatalf("B's new engine started while A's worker is %+v: A, which waits for B's image step only, should have restarted first", w)
	}
	if n := refusals(); n != 0 {
		t.Fatalf("the agent logged %d image build refusals: want none", n)
	}
	want := pulls
	if rebuild {
		want++
	}
	if n := h.pullsOf(shDigestB); n != want {
		t.Fatalf("B's image was pulled %d times in all, want %d (rebuild %v)", n, want, rebuild)
	}
	if rebuild {
		since := h.backend.Reports(hAllocUID)[before:]
		n := slices.IndexFunc(since, func(r agentapi.Report) bool {
			return strings.HasPrefix(listStaging(r, lUIDB).Message, "building image")
		})
		if n < 0 {
			t.Fatal("no report announced B's rebuild")
		}
		if w := listWorker0(listInst(since[n], lUIDA)); w == nil || w.Generation != 0 || w.Phase != agentapi.PartExited {
			t.Fatalf("the report announcing B's rebuild shows A's worker %+v: want its crashed process, not restarted, beside no loaded engine", w)
		}
		wantWait(t, "in the report announcing B's rebuild", since[n], lUIDA, "Image", lUIDB)
	}
	r = h.waitReport("both running at their new generations", 30*time.Second, func(r agentapi.Report) bool {
		in, wa := listInst(r, lUIDB), listWorker0(listInst(r, lUIDA))
		return listRunning(lUIDA, lUIDB)(r) && in.Generation == 2 && wa.Generation == 1
	})
	if s := listStaging(r, lUIDB); s.Phase != agentapi.StagingDone || s.Reason != "" {
		t.Fatalf("B's restage's staging is %+v: want done, with no reason", s)
	}
	if oldStillStops {
		// B's new engine ignores TERM too: the test kills it, so the agent's own end does not wait out the stop grace.
		pg := listWorker0(listInst(r, lUIDB)).PID
		if err := syscall.Kill(-pg, syscall.SIGKILL); err != nil {
			t.Fatalf("killing B's new group: %v", err)
		}
		h.waitReport("B's new engine gone", 30*time.Second, func(r agentapi.Report) bool {
			w := listWorker0(listInst(r, lUIDB))
			return w != nil && w.Phase == agentapi.PartExited
		})
	}
}

// (i) A rung-2 restage that needs its image rebuilt, beside a co-tenant restarting earlier in the same pass: the
// co-tenant waits for the image, and the restage rebuilds in place. Fails an image gate that counts the restaged image
// as pending only from the restaged Instance's own turn in the pass (the co-tenant then starts, and the rebuild is
// refused beside it, sending B to rung 3).
func TestARestageRebuildsInPlaceBesideACoTenantRestartingEarlierInThePass(t *testing.T) {
	restageBesideARestart(t, true, false)
}

// (ii) The same while the restaged Instance's old engine is still stopping: the co-tenant waits for the image from
// the pass that raises B's generation, through B's old engine's stop, and the restage rebuilds in place. Fails an image
// gate that counts the restaged image as pending only once its old engine has ended.
func TestARestageRebuildsInPlaceWhileItsOldEngineStillStops(t *testing.T) {
	restageBesideARestart(t, true, true)
}

// (iii) A rung-2 restage of a cached image, under (i)'s and (ii)'s conditions, stays in place: no pull, no refusal,
// and the co-tenant restarts as soon as B's image step is over, before B's new engine starts. Fails a gate that keeps
// the co-tenant waiting past the restage's image step.
func TestACachedRestageStaysInPlaceBesideACoTenantsRestart(t *testing.T) {
	t.Run("a co-tenant restarting earlier in the pass", func(t *testing.T) { restageBesideARestart(t, false, false) })
	t.Run("its old engine still stopping", func(t *testing.T) { restageBesideARestart(t, false, true) })
}
