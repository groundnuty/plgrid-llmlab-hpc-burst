package lifecycle

import (
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// The rows of HBEP-7's Test plan, "The one-off serving window, once the field is built" (open question 16). Each
// names the wrong implementation it fails. Every row counts the Allocations created, never only the computed end
// (a forbidden verification), and the anchor's rows use a slow first start, so an apply- or start-relative end can't
// pass for a Ready-relative one.

// windowWatch steps the rig with tick until cond holds or limit passes, and records the name of every Allocation of
// "md" it has seen. It fails the test when limit passes first.
type windowWatch struct {
	rg     *rig
	allocs map[string]bool
	// before, when set, runs before every Step.
	before func()
}

func newWindowWatch(rg *rig) *windowWatch { return &windowWatch{rg: rg, allocs: map[string]bool{}} }

func (w *windowWatch) seen() {
	for _, a := range w.rg.allocations("md") {
		w.allocs[a.Name] = true
	}
}

func (w *windowWatch) until(limit, tick time.Duration, what string, cond func() bool) {
	w.rg.t.Helper()
	w.seen()
	for end := w.rg.clock.Now().Add(limit); !cond(); {
		if !w.rg.clock.Now().Before(end) {
			w.rg.t.Fatalf("%s: not reached within %s (now %s)", what, limit, w.rg.clock.Now().Format(time.RFC3339))
		}
		if w.before != nil {
			w.before()
		}
		startStep(w.rg, "md", tick)
		w.seen()
	}
}

func (w *windowWatch) run(d, tick time.Duration) {
	w.rg.t.Helper()
	end := w.rg.clock.Now().Add(d)
	w.until(d+tick, tick, "the run", func() bool { return !w.rg.clock.Now().Before(end) })
}

// windowRig makes a rig whose deployment "md" has servingWindow d, and creates it.
func windowRig(t *testing.T, d string, f func(*v1alpha1.ModelDeployment), opts ...rigOption) (*rig, *windowWatch) {
	t.Helper()
	rg := newRig(t, opts...)
	md := mdSpec("md")
	w := v1alpha1.Duration(d)
	md.Spec.ServingWindow = &w
	if f != nil {
		f(md)
	}
	rg.create(md)
	return rg, newWindowWatch(rg)
}

func windowEnded(rg *rig) *v1alpha1.EndRecord { return rg.md("md").Status.Ended }

func windowStartOf(t *testing.T, rg *rig) time.Time {
	t.Helper()
	s := rg.md("md").Status.ServingWindow
	if s == nil || s.Start == nil {
		t.Fatalf("status.servingWindow.start is not written: %+v", s)
	}
	return s.Start.Time
}

// No successor where the plan clamps at the job's start: with recorded waits over the lease a replacement would be
// planned at the job's start (plan.go), but from apply until the window's end exactly one Allocation is created. It fails an
// implementation that only sets an effective end: before the first ready there is no end, so step 8 would plan the
// replacement at the job's start.
func TestWindowNoSuccessorWithAShortLease(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(8*time.Hour))
	// Recorded waits longer than the lease (10 h against 8 h), so step 8 would plan a primary's replacement clamped at
	// its job's start (plan.go, replacementTime). Before 2026-12-29 a Provider with no recorded wait did this; now that
	// plans from the primary's own wait or the 1 h default (HBEP-7, Test plan, the serving window's row as amended).
	w.before = func() { hoSetWaits(rg, 10*time.Hour) }
	w.until(4*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	if rec := windowEnded(rg); rec.Reason != v1alpha1.EndRecordServingWindow {
		t.Fatalf("status.ended %+v, want reason ServingWindow", rec)
	}
	w.run(30*time.Minute, time.Minute)
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations seen (%v), %d jobs submitted; want exactly one of each", len(w.allocs), w.allocs, rg.submissions())
	}
}

// The end counts from Ready, with a slow start: the job starts 3 h after apply and the Instance is ready about 40 min
// later; with servingWindow 2h the end is recorded at that ready plus 2 h, not at apply + 2 h or the job's start + 2 h.
// It fails a window anchored at apply or at the job's start.
func TestWindowTheEndCountsFromReadyWithASlowStart(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	rg.batch.Enqueue(pfake.Script{QueueWait: 3 * time.Hour})
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 40 * time.Minute} }
	w.until(5*time.Hour, time.Minute, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	ready := rg.instances("md")[0].Status.ReadyTime.Time
	if ready.Before(rigStart.Add(3*time.Hour + 30*time.Minute)) {
		t.Fatalf("ready at %s, want a slow start (after apply + 3 h 30 min)", ready.Format(time.RFC3339))
	}
	w.until(3*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	start := windowStartOf(t, rg)
	if !start.Equal(ready) {
		t.Errorf("status.servingWindow.start %s, want the first ready %s", start.Format(time.RFC3339), ready.Format(time.RFC3339))
	}
	got := windowEnded(rg).Time.Time
	if want := ready.Add(2 * time.Hour); got.Before(want) || got.After(want.Add(time.Minute)) {
		t.Errorf("the end recorded at %s, want ready + 2 h, %s (apply + 2 h is %s)", got.Format(time.RFC3339), want.Format(time.RFC3339), rigStart.Add(2*time.Hour).Format(time.RFC3339))
	}
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs; want one of each", len(w.allocs), rg.submissions())
	}
}

// A restart between Ready and the end: on a 72 h partition the lease's drain start is days away; the controller
// restarts 1 h after the ready, and the end is still the ready plus 2 h, read from status. It fails an anchor kept in
// memory.
func TestWindowARestartBetweenReadyAndTheEnd(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	ready := rg.instances("md")[0].Status.ReadyTime.Time
	w.run(time.Hour, time.Minute)
	rg.restartController()
	w.until(2*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	got := windowEnded(rg).Time.Time
	if want := ready.Add(2 * time.Hour); got.Before(want) || got.After(want.Add(time.Minute)) {
		t.Errorf("the end recorded at %s, want the ready + 2 h, %s, not the restart + 2 h", got.Format(time.RFC3339), want.Format(time.RFC3339))
	}
	if len(w.allocs) != 1 {
		t.Errorf("%d Allocations, want one", len(w.allocs))
	}
}

// An Instance lost during the window: the job fails about 30 min after the ready, one replacement Allocation is
// created and serves, and the end is still the first ready plus 2 h. It fails a window that restarts at the
// replacement's ready, and one that creates no replacement.
func TestWindowAnInstanceLostDuringTheWindow(t *testing.T) {
	fail := 35 * time.Minute
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	rg.batch.Enqueue(pfake.Script{FailAfter: &fail})
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	first := rg.instances("md")[0].Status.ReadyTime.Time
	w.until(2*time.Hour, 30*time.Second, "a second ready", func() bool {
		for _, in := range rg.instances("md") {
			if in.Status.ReadyTime != nil && in.Status.ReadyTime.After(first) {
				return true
			}
		}
		return false
	})
	w.until(2*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	if start := windowStartOf(t, rg); !start.Equal(first) {
		t.Errorf("status.servingWindow.start %s, want the first ready %s", start.Format(time.RFC3339), first.Format(time.RFC3339))
	}
	got := windowEnded(rg).Time.Time
	if want := first.Add(2 * time.Hour); got.Before(want) || got.After(want.Add(time.Minute)) {
		t.Errorf("the end recorded at %s, want the first ready + 2 h, %s", got.Format(time.RFC3339), want.Format(time.RFC3339))
	}
	if len(w.allocs) != 2 || rg.submissions() != 2 {
		t.Errorf("%d Allocations, %d jobs; want two of each: the first and its one replacement", len(w.allocs), rg.submissions())
	}
}

// Nothing after the end: the window is raised to 10 h and spec.endTime moved a day later, and no Allocation is created;
// the record stays. And the Allocation is given back at the end: under Keep, with no spec.endTime, once the drain has
// finished the Allocation is released, not kept to its hard end. It fails an end recomputed from the spec with no
// record, and retention reading only spec.endTime.
func TestWindowNothingAfterTheEndAndTheAllocationIsGivenBack(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(3*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	rec := windowEnded(rg)
	endShown := rg.md("md").Status.ServingWindow.End
	w.until(time.Hour, 30*time.Second, "the Allocation released", func() bool { return len(rg.allocations("md")) == 0 })
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		ten := v1alpha1.Duration("10h")
		md.Spec.ServingWindow = &ten
		e := metav1.NewTime(rg.clock.Now().Add(24 * time.Hour))
		md.Spec.EndTime = &e
	})
	w.run(time.Hour, time.Minute)
	if got := windowEnded(rg); got == nil || !got.Time.Equal(&rec.Time) || got.Reason != v1alpha1.EndRecordServingWindow {
		t.Errorf("status.ended %+v, want the first record kept", got)
	}
	if got := rg.md("md").Status.ServingWindow.End; got == nil || endShown == nil || !got.Equal(endShown) {
		t.Errorf("status.servingWindow.end %v after the raise, want the end it showed when the window ended, %v", got, endShown)
	}
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs; want one of each", len(w.allocs), rg.submissions())
	}
	if c := rg.condition("md", v1alpha1.ConditionProgressing); c.Reason != v1alpha1.ReasonWindowEnded {
		t.Errorf("Progressing %s %s, want WindowEnded", c.Status, c.Reason)
	}
}

// Early release: spec.endTime set to now during the window ends it, with reason ServingWindow (a window's end is
// final, whatever brought it), and the Instance drains and the Allocation is released.
func TestWindowEarlyRelease(t *testing.T) {
	var busyFrom, busyTo time.Time
	rg, w := windowRig(t, "10h", nil, withMaxTime(72*time.Hour))
	rg.engine = func(string) afake.Engine {
		return afake.Engine{Health: func(now time.Time, proc afake.Process) agentapi.Health {
			h := afake.DefaultHealth(now, proc)
			if !busyFrom.IsZero() && !now.Before(busyFrom) && now.Before(busyTo) {
				h.RunningRequests, h.GeneratedTokens = agentapi.Int64(4), agentapi.Int64(now.Unix())
			}
			return h
		}}
	}
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	w.run(20*time.Minute, time.Minute)
	busyFrom, busyTo = rg.clock.Now(), rg.clock.Now().Add(10*time.Minute) // requests in flight at the early end
	setEndTime(rg, rg.clock.Now())
	w.until(time.Minute, 10*time.Second, "the end", func() bool { return windowEnded(rg) != nil })
	if rec := windowEnded(rg); rec.Reason != v1alpha1.EndRecordServingWindow {
		t.Errorf("status.ended %+v, want reason ServingWindow: an early end time ends a window for good", rec)
	}
	if s := rg.md("md").Status.ServingWindow; s == nil || s.End == nil || !s.End.Equal(rg.md("md").Spec.EndTime) {
		t.Errorf("status.servingWindow %+v, want end = the early end time: the pass that ended it writes the end it ended at", s)
	}
	name := rg.instances("md")[0].Name
	w.run(5*time.Minute, 10*time.Second)
	if in := rg.instance(name); in.Status.Phase != v1alpha1.InstanceDraining || len(rg.allocations("md")) != 1 {
		t.Fatalf("5 min into the requests: Instance %s, %d Allocations; want draining on its Allocation: the requests finish", in.Status.Phase, len(rg.allocations("md")))
	}
	w.until(15*time.Minute, 10*time.Second, "the drain finished", func() bool { return rg.instance(name).Status.Phase == v1alpha1.InstanceEnded })
	if in := rg.instance(name); in.Status.EndReason != v1alpha1.ReasonDrained || in.Status.EndTime.Time.Before(busyTo) {
		t.Errorf("the Instance ended %s at %s, want Drained once the requests finished at %s", in.Status.EndReason, in.Status.EndTime.Format(time.TimeOnly), busyTo.Format(time.TimeOnly))
	}
	w.until(time.Hour, 30*time.Second, "the Allocation released", func() bool { return len(rg.allocations("md")) == 0 })
	if len(w.allocs) != 1 {
		t.Errorf("%d Allocations, want one", len(w.allocs))
	}
}

// A raise past the wall: during the window servingWindow is raised past the serving Allocation's drain start;
// status.servingWindow.latestEnd shows that drain start, the end is recorded at it, and no Allocation is created to
// carry the window on, during the drain or after it. It fails an implementation that plans a replacement for the raise,
// and one whose status shows an end it can't reach.
func TestWindowARaisePastTheWall(t *testing.T) {
	rg, w := windowRig(t, "1h", nil, withMaxTime(6*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { d := v1alpha1.Duration("10h"); md.Spec.ServingWindow = &d })
	w.run(time.Minute, 10*time.Second)
	s := rg.md("md").Status.ServingWindow
	if s == nil || s.LatestEnd == nil || s.End == nil || !s.End.Equal(s.LatestEnd) {
		t.Fatalf("status.servingWindow %+v, want end = latestEnd, the serving Allocation's drain start", s)
	}
	latest := s.LatestEnd.Time
	w.until(7*time.Hour, 30*time.Second, "the end at the drain start", func() bool { return windowEnded(rg) != nil })
	if got := windowEnded(rg).Time.Time; got.Before(latest) || got.After(latest.Add(time.Minute)) {
		t.Errorf("the end recorded at %s, want the latest reachable end %s", got.Format(time.RFC3339), latest.Format(time.RFC3339))
	}
	w.run(2*time.Hour, time.Minute)
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs; want one of each: nothing carries the window on", len(w.allocs), rg.submissions())
	}
}

// Instances set to 0 ends the window for good, and a later 1 creates nothing; the defaults of hedgeWidth and
// overAllocation (2 and 1) make no hedge member or extra, and status.servingWindow.ignored lists them.
func TestWindowInstancesZeroAndTheIgnoredFields(t *testing.T) {
	rg, w := windowRig(t, "10h", func(md *v1alpha1.ModelDeployment) {
		md.Spec.HedgeWidth, md.Spec.OverAllocation = ptrTo(int32(2)), ptrTo(int32(1))
	}, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	w.run(10*time.Minute, time.Minute)
	if len(w.allocs) != 1 {
		t.Fatalf("%d Allocations with hedgeWidth 2 and overAllocation 1, want one: no hedge member, no extra", len(w.allocs))
	}
	s := rg.md("md").Status.ServingWindow
	if s == nil || len(s.Ignored) != 2 || s.Ignored[0] != (v1alpha1.IgnoredField{Field: "hedgeWidth", Value: 2}) || s.Ignored[1] != (v1alpha1.IgnoredField{Field: "overAllocation", Value: 1}) {
		t.Errorf("status.servingWindow.ignored %+v, want hedgeWidth 2 and overAllocation 1", s)
	}
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 0 })
	w.until(time.Minute, 10*time.Second, "the end at instances 0", func() bool { return windowEnded(rg) != nil })
	if rec := windowEnded(rg); rec.Reason != v1alpha1.EndRecordServingWindow {
		t.Errorf("status.ended %+v, want reason ServingWindow", rec)
	}
	w.until(time.Hour, 30*time.Second, "the Allocation released", func() bool { return len(rg.allocations("md")) == 0 })
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 1 })
	w.run(30*time.Minute, time.Minute)
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs after 1 → 0 → 1; want one of each", len(w.allocs), rg.submissions())
	}
}

// The events: WindowStarted once at the start, naming the end; WindowEnding once, an hour before the effective end;
// WindowEnded at the shutdown it causes. And the pass asks for its next run at the end, not later: a requeue missed
// would end the window late.
func TestWindowEventsAndTheRequeue(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the start", func() bool {
		s := rg.md("md").Status.ServingWindow
		return s != nil && s.Start != nil
	})
	end := rg.md("md").Status.ServingWindow.End.Time
	// The pass asks for its next run at WindowEnding's time and at the end, to the second: a few seconds before each,
	// the requeue is what is left, under maxRequeue's 30 s.
	for _, at := range []time.Time{end.Add(-time.Hour), end} {
		w.until(3*time.Hour, 10*time.Second, "15 s before "+at.Format(time.TimeOnly), func() bool { return !rg.clock.Now().Before(at.Add(-15 * time.Second)) })
		res, err := rg.r.Reconcile(rg.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}})
		if err != nil {
			t.Fatal(err)
		}
		if due := at.Sub(rg.clock.Now()); due <= 0 || res.RequeueAfter > due+time.Second {
			t.Errorf("at %s: requeue after %s, want at most %s, the time left to %s", rg.clock.Now().Format(time.TimeOnly), res.RequeueAfter, due, at.Format(time.TimeOnly))
		}
	}
	w.until(3*time.Hour, time.Minute, "the end", func() bool { return windowEnded(rg) != nil })
	if n := len(rg.rec.Find(eventReady, v1alpha1.EventReasonWindowStarted)); n != 1 {
		t.Errorf("%d WindowStarted events, want 1", n)
	}
	if n := len(rg.rec.Find(eventEndingSoon, v1alpha1.ReasonWindowEnding)); n != 1 {
		t.Errorf("%d WindowEnding events, want 1", n)
	}
	if n := len(rg.rec.Find(eventEnded, v1alpha1.ReasonWindowEnded)); n != 1 {
		t.Errorf("%d WindowEnded events, want 1", n)
	}
	if n := len(rg.rec.Find(eventEndingSoon, v1alpha1.EventReasonNoReplacementReady)); n != 0 {
		t.Errorf("%d NoReplacementReady events, want none for a window", n)
	}
}

// Not an ID input: a change of servingWindow keeps every current ID (status.currentIDs) as it was. It fails a window
// that feeds the deployment ID, which would make a new ID, and a new identity, at each change.
func TestWindowIsNotAnIDInput(t *testing.T) {
	rg, w := windowRig(t, "10h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	before := rg.md("md").Status.CurrentIDs
	if len(before) == 0 {
		t.Fatal("status.currentIDs is empty")
	}
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { d := v1alpha1.Duration("12h"); md.Spec.ServingWindow = &d })
	w.run(2*time.Minute, 10*time.Second)
	if got := rg.md("md").Status.CurrentIDs; !reflect.DeepEqual(got, before) {
		t.Errorf("status.currentIDs %+v after a change of servingWindow, want %+v", got, before)
	}
	if len(w.allocs) != 1 {
		t.Errorf("%d Allocations, want one", len(w.allocs))
	}
}

// The time limit and the lead are a deployment's own: on a profile whose lead is 6 h 10 min (handoverMargin 3 h), a
// windowed deployment with servingWindow 1h and leaseLimit 5h is refused as PartitionTooShort, exactly as without a
// window, and with leaseLimit 8h its job asks for 8 h. It fails a wall derived from the window, and a lead without
// handoverMargin.
func TestWindowTheTimeLimitAndTheLeadAreADeploymentsOwn(t *testing.T) {
	profile := withProfile(func(s *v1alpha1.PlatformProfileSpec) {
		shortProfile(s)
		s.HandoverMargin = dur(3 * time.Hour)
	})
	for _, c := range []struct {
		lease    time.Duration
		tooShort bool
	}{{5 * time.Hour, true}, {8 * time.Hour, false}} {
		rg := newRig(t, profile)
		md := mdSpec("md")
		w := v1alpha1.Duration("1h")
		md.Spec.ServingWindow, md.Spec.LeaseLimit = &w, dur(c.lease)
		shortStep(rg, md)
		if c.tooShort {
			wantTooShort(t, rg, "md", "time limit 5h0m0s", "set by leaseLimit", "lead 6h10m0s")
		} else {
			wantAllocated(t, rg, "md", v1alpha1.Duration("8h0m0s"))
		}
	}
}

// A failure with less of the window left than the class's start-to-ready time creates no replacement: it could serve
// none of the remainder. The engine takes 20 min to start, so the measured start-to-ready time is over 20 min, and the
// job fails about 17 min before the end. The window still ends at its effective end. It fails a replacement made
// whatever the remainder.
func TestWindowAShortRemainderCreatesNoReplacement(t *testing.T) {
	fail := 2*time.Hour + 5*time.Minute
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 20 * time.Minute} }
	rg.batch.Enqueue(pfake.Script{FailAfter: &fail})
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	first := rg.instances("md")[0].Status.ReadyTime.Time
	if s2r := startToReady(rg.md("md"), v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}); s2r < 20*time.Minute {
		t.Fatalf("the measured start-to-ready time is %s, want over 20 min for the case to hold", s2r)
	}
	w.until(3*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	if got := windowEnded(rg).Time.Time; got.Before(first.Add(2*time.Hour)) || got.After(first.Add(2*time.Hour+time.Minute)) {
		t.Errorf("the end recorded at %s, want the first ready + 2 h", got.Format(time.RFC3339))
	}
	if len(w.allocs) != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs; want one of each: a failure this close to the end creates no replacement", len(w.allocs), rg.submissions())
	}
}

// A windowed deployment holds no reserved replacement slot and its extras' units count none: servesPast is false for
// it whatever its end time, before its first ready included.
func TestWindowServesPastNothing(t *testing.T) {
	md := mdSpec("md")
	if !servesPast(md, rigStart.Add(time.Hour)) {
		t.Fatal("without a window and an end time, servesPast is false")
	}
	w := v1alpha1.Duration("2h")
	md.Spec.ServingWindow = &w
	if servesPast(md, rigStart.Add(time.Hour)) {
		t.Errorf("a windowed deployment serves past its drain start: it would reserve a replacement slot")
	}
}

// No hedge member for a windowed deployment, whatever hedgeWidth says: on two Providers, with A's waits 10 h, a
// missing primary gets B's member in its first pass (TestAMissingPrimaryHedgesByItsWaits); with a window it gets none.
// It fails a hedge member grown for a window.
func TestWindowMakesNoHedgeMember(t *testing.T) {
	for _, win := range []bool{false, true} {
		h := newHedgeRig(t)
		m1 := missingPrimary(t, h, 10*time.Hour, func(md *v1alpha1.ModelDeployment) {
			md.Spec.HedgeWidth = ptrTo(int32(2))
			if win {
				d := v1alpha1.Duration("2h")
				md.Spec.ServingWindow = &d
			}
		})
		stepUntilClock(h.rig, h.clock.Now().Add(time.Minute), 10*time.Second, nil)
		got := h.membersOn(hoMD, m1, hedgeB)
		if win && len(got) != 0 {
			t.Errorf("a windowed deployment has %d hedge members on B, want none", len(got))
		}
		if !win && len(got) != 1 {
			t.Fatalf("without a window B has %d members, want 1: the case doesn't hedge", len(got))
		}
	}
}

// A window's end with spec.endTime unset raises no EndTimeIgnored, across passes and a restart: an unset end time was
// never an end time (#864's warning on an unset end, fixed for a window). An explicit later end time raises one. It
// fails a warning on every window that ends normally, and again after every restart.
func TestWindowEndRaisesNoEndTimeIgnoredOnAnUnsetEndTime(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(3*time.Hour, 30*time.Second, "the window's end", func() bool { return windowEnded(rg) != nil })
	w.run(10*time.Minute, time.Minute)
	rg.restartController()
	w.run(10*time.Minute, time.Minute)
	if n := len(rg.rec.Find(eventDegraded, v1alpha1.ReasonEndTimeIgnored)); n != 0 {
		t.Fatalf("%d EndTimeIgnored events for a window's end with no end time, want none", n)
	}
	setEndTime(rg, rg.clock.Now().Add(24*time.Hour))
	w.run(time.Minute, 10*time.Second)
	if n := len(rg.rec.Find(eventDegraded, v1alpha1.ReasonEndTimeIgnored)); n != 1 {
		t.Errorf("%d EndTimeIgnored events after an explicit later end time, want 1", n)
	}
	if len(w.allocs) != 1 {
		t.Errorf("%d Allocations, want one", len(w.allocs))
	}
}

// Retention's default keep-until for a windowed deployment is the window's effective end (HBEP-7, The one-off serving
// window, At the end), computed in the pass: endTimeOf, which retention, an Operation's plan and the shutdown plan all
// read before step 10, ignores status.servingWindow.end even when it is stale. Once the end is recorded, the record's
// time is what every caller reads. It fails a keep-until that reads only spec.endTime, and one read from status.
func TestWindowKeepUntilIsTheEffectiveEnd(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the start", func() bool {
		s := rg.md("md").Status.ServingWindow
		return s != nil && s.Start != nil
	})
	start := windowStartOf(t, rg)
	md := rg.md("md")
	stale := metav1.NewTime(rg.clock.Now().Add(-time.Minute))
	md.Status.ServingWindow.End = &stale
	if err := rg.c.Status().Update(rg.ctx, md); err != nil {
		t.Fatal(err)
	}
	p := rg.passOf("md")
	if got := p.endTimeOf(); got == nil || !got.Equal(start.Add(2*time.Hour)) {
		t.Errorf("endTimeOf during the window = %v, want the effective end %s, not the stale status end %s", got, start.Add(2*time.Hour).Format(time.RFC3339), stale.Format(time.RFC3339))
	}
	p.md.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(start.Add(90 * time.Minute)), Reason: v1alpha1.EndRecordServingWindow}
	if got := p.endTimeOf(); got == nil || !got.Equal(start.Add(90*time.Minute)) {
		t.Errorf("endTimeOf once the end is recorded = %v, want the record's time", got)
	}
}

// With no Provider or profile view for the serving Instance, the latest reachable end is the Allocation's hard end
// itself: the window still can't outlast the lease. It fails a latest end that disappears with the view.
func TestWindowLatestEndWithoutAProviderView(t *testing.T) {
	rg, w := windowRig(t, "10h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	p := rg.passOf("md")
	he := rg.allocations("md")[0].Status.AtProvider.HardEnd
	if he == nil {
		t.Fatal("the Allocation has no hard end")
	}
	p.pvByName = map[string]*providerView{} // the view is gone
	if le, ok := p.windowLatestEnd(); !ok || !le.Equal(he.Time) {
		t.Errorf("windowLatestEnd with no view = %v, %t; want the hard end %s", le, ok, he.Format(time.RFC3339))
	}
}

// The remainder is held to the classes a replacement could be placed in: a held or blocked class, unmeasured, doesn't
// pull it down to the default.
func TestWindowStartToReadySkipsClassesThatCannotPlace(t *testing.T) {
	a := v1alpha1.AcceleratorClass{GPUModel: "gpu-a", CPUArch: "x86_64"}
	b := v1alpha1.AcceleratorClass{GPUModel: "gpu-b", CPUArch: "x86_64"}
	md := mdSpec("md")
	md.Status.StartToReady = []v1alpha1.ClassStartToReady{{AcceleratorClass: a, Duration: v1alpha1.Duration("40m0s")}}
	p := &pass{md: md, ids: map[v1alpha1.AcceleratorClass]*classID{
		a: {class: a, id: "id-a"},
		b: {class: b, id: "id-b", held: "a crash-loop hold"},
	}}
	if got := p.windowStartToReady(); got != 40*time.Minute {
		t.Errorf("windowStartToReady = %s, want A's measured 40 min: held class B places nothing", got)
	}
	p.ids[b].held = ""
	if got := p.windowStartToReady(); got != defaultStartToReady {
		t.Errorf("with B usable and unmeasured, windowStartToReady = %s, want the default %s", got, defaultStartToReady)
	}
}

// An Instance of an earlier deployment of the same name, still draining when the deployment is recreated with a
// window, gives the new one no start and no end: the new deployment's window starts at its own first ready. It fails a
// window read from the old Instance, which would start the new window at the old ready, or end it at once.
func TestWindowARecreatedDeploymentTakesNothingFromTheOldInstance(t *testing.T) {
	rg, w := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	w.run(90*time.Minute, time.Minute) // the old window is 30 min from its end
	old := rg.instances("md")[0]
	if err := rg.c.Delete(rg.ctx, rg.md("md")); err != nil {
		t.Fatal(err)
	}
	md := mdSpec("md")
	d := v1alpha1.Duration("2h")
	md.Spec.ServingWindow = &d
	rg.create(md) // a new UID, the same name; the old Instance stays, owned by the old UID
	w.until(time.Hour, 10*time.Second, "the new deployment's first ready", func() bool {
		for _, in := range rg.instances("md") {
			if in.Name != old.Name && in.Status.ReadyTime != nil {
				return true
			}
		}
		return false
	})
	var fresh time.Time
	for _, in := range rg.instances("md") {
		if in.Name != old.Name && in.Status.ReadyTime != nil {
			fresh = in.Status.ReadyTime.Time
		}
	}
	if start := windowStartOf(t, rg); !start.Equal(fresh) || start.Equal(old.Status.ReadyTime.Time) {
		t.Errorf("the new window started at %s, want its own first ready %s, not the old one's %s", start.Format(time.RFC3339), fresh.Format(time.RFC3339), old.Status.ReadyTime.Format(time.RFC3339))
	}
	w.run(time.Hour, time.Minute)
	if rec := windowEnded(rg); rec != nil {
		t.Errorf("status.ended %+v an hour into the new window, want none", rec)
	}
}

// A stale status.servingWindow.latestEnd ends nothing: it is written each pass for display and never read back. With
// the live drain start days away, a latestEnd set in the past records no end and drains nothing. It fails a latest end
// read from status, which would end the window at a drain start the hard end has since moved past.
func TestWindowAStaleLatestEndEndsNothing(t *testing.T) {
	rg, w := windowRig(t, "10h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	md := rg.md("md")
	past := metav1.NewTime(rg.clock.Now().Add(-time.Minute))
	md.Status.ServingWindow.LatestEnd, md.Status.ServingWindow.End = &past, &past
	if err := rg.c.Status().Update(rg.ctx, md); err != nil {
		t.Fatal(err)
	}
	rg.reconcileAll()
	if rec := windowEnded(rg); rec != nil {
		t.Fatalf("status.ended %+v after a stale latestEnd, want none", rec)
	}
	if n := rg.readyCount("md"); n != 1 {
		t.Errorf("%d ready Instances, want the one serving on", n)
	}
	if s := rg.md("md").Status.ServingWindow; s.LatestEnd == nil || !s.LatestEnd.After(rg.clock.Now().Add(24*time.Hour)) {
		t.Errorf("status.servingWindow.latestEnd %v, want the live drain start, days away", s.LatestEnd)
	}
}

// A hard end that moves earlier and is reached between two passes (the job ended at it): the pass records the window's
// end from the Allocation's hard end before step 5 ends the Instance, so step 7 creates nothing. It fails a latest end
// read from the Instance's lease end before copyLeaseEnd, which records nothing and lets step 7 replace the drained
// Instance.
func TestWindowAHardEndReachedBetweenPassesEndsTheWindowFirst(t *testing.T) {
	rg, w := windowRig(t, "10h", nil, withMaxTime(72*time.Hour))
	w.until(time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	w.run(10*time.Minute, time.Minute)
	a := rg.allocations("md")[0]
	he := metav1.NewTime(rg.clock.Now().Add(-time.Minute))
	a.Status.AtProvider.HardEnd = &he
	a.Status.AtProvider.Phase = v1alpha1.AllocationEnded
	if err := rg.c.Status().Update(rg.ctx, &a); err != nil {
		t.Fatal(err)
	}
	rg.reconcileAll() // no Provider sync: the pass sees the moved hard end and the ended job
	rec := windowEnded(rg)
	if rec == nil || rec.Reason != v1alpha1.EndRecordServingWindow {
		t.Fatalf("status.ended %+v, want the window's end recorded", rec)
	}
	if n := len(rg.allocations("md")); n != 1 || rg.submissions() != 1 {
		t.Errorf("%d Allocations, %d jobs after the pass; want one of each: nothing replaces the drained Instance", n, rg.submissions())
	}
}

// The remainder is held to the measured start-to-ready time after the first Instance is gone: with a 40 min start
// (measured over 30 min, the default), the first job fails early and is replaced; the replacement fails 33 min before
// the end, after the first Instance's record was deleted (restart.window), and is not replaced. It fails a remainder
// held to the default once the first Instance is gone.
func TestWindowTheRemainderUsesTheMeasuredTimeAfterATombstone(t *testing.T) {
	f1, f2 := time.Hour, 3*time.Hour+7*time.Minute
	rg, w := windowRig(t, "4h", nil, withMaxTime(72*time.Hour))
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 40 * time.Minute} }
	rg.batch.Enqueue(pfake.Script{FailAfter: &f1}, pfake.Script{FailAfter: &f2})
	w.until(2*time.Hour, 30*time.Second, "the first ready", func() bool { return rg.readyCount("md") >= 1 })
	first := rg.instances("md")[0]
	if s2r := startToReady(rg.md("md"), v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}); s2r <= 35*time.Minute {
		t.Fatalf("the measured start-to-ready time is %s, want over 35 min for the case to hold", s2r)
	}
	w.until(5*time.Hour, time.Minute, "the window's end", func() bool { return windowEnded(rg) != nil })
	for _, in := range rg.instances("md") {
		if in.Name == first.Name {
			t.Fatalf("the first Instance's record still exists: the case needs it deleted")
		}
	}
	if len(w.allocs) != 2 || rg.submissions() != 2 {
		t.Errorf("%d Allocations, %d jobs; want two of each: the replacement's failure 33 min before the end, under a 40 min start, is not replaced", len(w.allocs), rg.submissions())
	}
}
