package lifecycle

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// The rows of HBEP-7's Test plan "A fresh Provider plans from its first wait, or the default" (amended 2026-12-29;
// #834). The expected times are worked out by hand.

func freshAlloc(name, provider, job string, submit, start time.Time, queued bool) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1alpha1.LabelProvider: provider}}}
	if queued {
		a.Annotations = map[string]string{v1alpha1.AnnotationQueuedSuccessor: "primary-x"}
	}
	s, st := metav1.NewTime(submit), metav1.NewTime(start)
	a.Status.AtProvider.JobID, a.Status.AtProvider.SubmitTime, a.Status.AtProvider.StartTime = job, &s, &st
	return a
}

// A started Allocation's own wait counts while the Provider's status does not yet hold its job; once it does, it is
// not counted twice; a queued successor's pend never counts; an Allocation on another Provider, or one not started,
// adds nothing. It fails a plan from the status alone, and one that counts a queued successor's pend.
func TestPlanningWaitsCountTheOwnWait(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	pv := &providerView{name: "sano", prov: &v1alpha1.Provider{}}
	p := &pass{allocs: map[string]*v1alpha1.Allocation{
		"a-own":    freshAlloc("a-own", "sano", "101", t0, t0.Add(20*time.Minute), false),
		"a-queued": freshAlloc("a-queued", "sano", "102", t0, t0.Add(5*time.Hour), true),
		"a-other":  freshAlloc("a-other", "helios", "103", t0, t0.Add(3*time.Hour), false),
	}}
	p.allocs["a-pending"] = &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a-pending", Labels: map[string]string{v1alpha1.LabelProvider: "sano"}}}
	waits := p.planningWaits(pv)
	if len(waits) != 1 || waits[0].JobID != "101" || waits[0].Wait() != 20*time.Minute {
		t.Fatalf("waits %+v, want the own 20 min wait of job 101 alone", waits)
	}
	if w, observed := planningWait(waits); w != 20*time.Minute || !observed {
		t.Errorf("planning wait %s, observed %t; want 20 min, observed", w, observed)
	}
	pv.prov.Status.QueueWaits = []v1alpha1.QueueWait{{JobID: "101", SubmitTime: metav1.NewTime(t0), StartTime: metav1.NewTime(t0.Add(20 * time.Minute))}}
	if got := p.planningWaits(pv); len(got) != 1 {
		t.Errorf("waits %+v once the status holds job 101, want it once", got)
	}
	pv.prov.Status.QueueWaits = nil
	p.allocs["a-own"].Status.AtProvider.QueueWaitRecorded = true
	if got := p.planningWaits(pv); len(got) != 0 {
		t.Errorf("waits %+v for a wait the Provider recorded and no longer holds (aged out), want none", got)
	}
	p.allocs["a-own"].Status.AtProvider.QueueWaitRecorded = false
	delete(p.allocs, "a-own")
	pv.prov.Status.QueueWaits = nil
	if w, observed := planningWait(p.planningWaits(pv)); w != time.Hour || observed {
		t.Errorf("only a queued successor's pend: planning wait %s, observed %t; want the 1 h default, not observed", w, observed)
	}
}

// Hedging never takes the default for an observed wait: with no wait known, a missing primary's hedge time is its
// deadline (its creation plus handoverMargin) and a replacement's is its deadline minus the margin, whatever the
// margin against the 1 h default, a 3 h margin included. With an observed wait over the time left, the member is
// predicted late (now). It fails a default that predicts every member on a fresh Provider late, and one that bounds
// the expected start at "at most" the deadline, which gives creation + 1 h under a 3 h margin.
func TestHedgeTimeNeverTakesTheDefaultForAnObservedWait(t *testing.T) {
	now := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	for _, margin := range []time.Duration{30 * time.Minute, 3 * time.Hour} {
		deadline := now.Add(margin) // a missing primary created now
		if got := hedgeTimeOf(now, nil, nil, deadline, margin, false); !got.Equal(deadline) {
			t.Errorf("margin %s, missing primary, no wait: hedge time %s, want its deadline %s", margin, got.Format(time.TimeOnly), deadline.Format(time.TimeOnly))
		}
		rdeadline := now.Add(6 * time.Hour)
		if got := hedgeTimeOf(now, &now, nil, rdeadline, margin, true); !got.Equal(rdeadline.Add(-margin)) {
			t.Errorf("margin %s, replacement, no wait: hedge time %s, want deadline minus margin %s", margin, got.Format(time.TimeOnly), rdeadline.Add(-margin).Format(time.TimeOnly))
		}
	}
	// A replacement whose plan clamped at its primary's start, a short lease: its deadline, 40 min after its submission,
	// is before submission + 1 h. With no wait known it isn't predicted late: its expected start is the deadline minus
	// the margin, floored at the submission plus 10 min. A default taken for an observed wait would make it now.
	if got := hedgeTimeOf(now, &now, nil, now.Add(40*time.Minute), 30*time.Minute, true); !got.Equal(now.Add(10 * time.Minute)) {
		t.Errorf("a clamped replacement, no wait: hedge time %s, want its submission plus 10 min %s", got.Format(time.TimeOnly), now.Add(10*time.Minute).Format(time.TimeOnly))
	}
	long := planWaits(120) // an observed 2 h wait against a 30 min margin: predicted late
	if got := hedgeTimeOf(now, &now, long, now.Add(30*time.Minute), 30*time.Minute, false); !got.Equal(now) {
		t.Errorf("an observed wait over the time left: hedge time %s, want now", got.Format(time.TimeOnly))
	}
}

// markQueued marks an Allocation as a queued successor (v1alpha1.AnnotationQueuedSuccessor), as provision marks one at
// its creation: its own pend is no queue wait, so the Provider's controller doesn't record it and the plan doesn't
// count it. A row marks the primary's Allocation so that no wait at all is known on a fresh Provider.
func markQueued(rg *rig, name string) {
	rg.t.Helper()
	for i := 0; i < 5; i++ {
		var a v1alpha1.Allocation
		if err := rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: name}, &a); err != nil {
			rg.t.Fatal(err)
		}
		if a.Annotations[v1alpha1.AnnotationQueuedSuccessor] != "" {
			return
		}
		if a.Annotations == nil {
			a.Annotations = map[string]string{}
		}
		a.Annotations[v1alpha1.AnnotationQueuedSuccessor] = "test-primary"
		if err := rg.c.Update(rg.ctx, &a); err == nil {
			return
		}
	}
	rg.t.Fatalf("could not mark Allocation %s", name)
}

// unrecord makes every Allocation's wait unrecorded (status.atProvider.queueWaitRecorded false), as when the
// Provider's write of a started job's wait lags the Allocation's start or fails, which the Provider then retries.
func unrecord(rg *rig) {
	rg.t.Helper()
	for _, a := range rg.allocations("md") {
		if !a.Status.AtProvider.QueueWaitRecorded {
			continue
		}
		a.Status.AtProvider.QueueWaitRecorded = false
		if err := rg.c.Status().Update(rg.ctx, &a); err != nil {
			rg.t.Fatal(err)
		}
	}
}

// freshPlanRow runs a fresh Provider's row on a 72 h lease and checks, by hand, when the primary's replacement comes:
// the hard end (the fake's start + 72 h, a fact read from the Instance) minus the drain window (2 h 10 min), minus
// (wait + the measured start-to-ready time (ready minus the job's start, facts) + the 30 min margin). Until 10 min
// before that time there is exactly one Allocation, and the replacement is created at the first 10 s step from it.
// queuedWait is the primary's job's queue wait; mark makes its Allocation a queued successor, so no wait is known.
func freshPlanRow(t *testing.T, queuedWait time.Duration, mark bool, wait time.Duration) {
	rg := newRig(t, withMaxTime(72*time.Hour))
	rg.batch.Enqueue(pfake.Script{QueueWait: queuedWait})
	rg.afterSync = func() { // after every Provider sync, before every pass: the Provider's write of the wait lags
		hoSetWaits(rg)
		unrecord(rg)
		if mark {
			for _, a := range rg.allocations("md") {
				markQueued(rg, a.Name)
			}
		}
	}
	rg.create(mdSpec("md"))
	for end := rg.clock.Now().Add(2 * time.Hour); rg.clock.Now().Before(end) && rg.readyCount("md") == 0; {
		startStep(rg, "md", 10*time.Second)
		if n := len(rg.allocations("md")); n > 1 {
			t.Fatalf("at %s: %d Allocations, want the primary alone: no replacement at its start", rg.clock.Now().Format(time.TimeOnly), n)
		}
	}
	if rg.readyCount("md") != 1 {
		t.Fatal("the primary is not ready after 2 h")
	}
	rg.afterSync = func() { hoSetWaits(rg); unrecord(rg) } // the mark stays on the primary's Allocation; none on the replacement's
	a, in := rg.allocations("md")[0], rg.instances("md")[0]
	obs := a.Status.AtProvider
	if obs.StartTime == nil || obs.SubmitTime == nil || in.Status.ReadyTime == nil || in.Status.LeaseEnd == nil {
		t.Fatal("the job's start, its submission, the ready time or the lease end is missing")
	}
	if got := obs.StartTime.Sub(obs.SubmitTime.Time); got != queuedWait {
		t.Fatalf("the primary's own wait is %s, want %s: the row is not the world it names", got, queuedWait)
	}
	if !in.Status.LeaseEnd.Equal(&metav1.Time{Time: obs.StartTime.Add(72 * time.Hour)}) {
		t.Fatalf("lease end %s, want the job's start + 72 h", in.Status.LeaseEnd.Format(time.RFC3339))
	}
	s2r := in.Status.ReadyTime.Sub(obs.StartTime.Time)
	due := in.Status.LeaseEnd.Add(-(130 * time.Minute) - (wait + s2r + 30*time.Minute))
	for rg.clock.Now().Before(due.Add(-10 * time.Minute)) {
		rg.clock.Advance(min(30*time.Minute, due.Add(-10*time.Minute).Sub(rg.clock.Now())))
		rg.Step()
		if n := len(rg.allocations("md")); n > 1 {
			t.Fatalf("at %s: %d Allocations, want the primary alone until %s", rg.clock.Now().Format(time.RFC3339), n, due.Format(time.RFC3339))
		}
	}
	for end := due.Add(time.Minute); rg.clock.Now().Before(end) && len(hoRepl(rg, in.Name)) == 0; {
		rg.clock.Advance(10 * time.Second)
		rg.Step()
	}
	r := hoRepl(rg, in.Name)
	if len(r) != 1 {
		t.Fatalf("%d replacements by %s, want one at %s", len(r), rg.clock.Now().Format(time.RFC3339), due.Format(time.RFC3339))
	}
	if c := r[0].CreationTimestamp.Time; c.Before(due) || !c.Before(due.Add(10*time.Second)) {
		t.Errorf("the replacement was created at %s, want the first 10 s step from %s", c.Format(time.RFC3339), due.Format(time.RFC3339))
	}
}

// A fresh Provider (its status holds no wait at any pass, cleared after every sync, as when its write lags the
// Allocation's start) and a 72 h lease: the primary's job waited 20 min, so its replacement is planned from that own
// wait. It fails a plan at the primary's start (two GPUs for the whole lease), a plan from no wait, and one 9 min off.
func TestAFreshProviderPlansFromThePrimarysOwnWait(t *testing.T) {
	freshPlanRow(t, 20*time.Minute, false, 20*time.Minute)
}

// A fresh Provider and a primary whose own pend doesn't count (its Allocation is a queued successor): no wait is known
// at all, so the replacement is planned from the 1 h default, through the replacement step end to end (HBEP-7, Test
// plan, "A queued-successor primary's own pend is not counted"). It fails a plan at the primary's start and one that
// counts the queued successor's 20 min pend.
func TestAFreshProviderWithNoWaitKnownPlansFromTheDefault(t *testing.T) {
	freshPlanRow(t, 20*time.Minute, true, time.Hour)
}

// The fold of the code's review: an own wait older than every wait of a full status (aged out) adds nothing; a 21st
// own wait newer than all keeps the newest 20 by start; a requeued job's wait, a wait with no submission time, and a
// start before the submission are not waits (they would read as an execution's runtime or centuries). It fails a
// planning wait taken over more than 20, one that revives an aged-out wait, and one that reads a zero submission.
func TestPlanningWaitsKeepTheWindowAndSkipBadWaits(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	pv := &providerView{name: "sano", prov: &v1alpha1.Provider{}}
	for i := 0; i < 20; i++ { // 20 recorded waits of i+1 min, started at t0 + i h
		st := t0.Add(time.Duration(i) * time.Hour)
		pv.prov.Status.QueueWaits = append(pv.prov.Status.QueueWaits, v1alpha1.QueueWait{
			JobID: "old" + string(rune('a'+i)), SubmitTime: metav1.NewTime(st.Add(-time.Duration(i+1) * time.Minute)), StartTime: metav1.NewTime(st),
		})
	}
	aged := freshAlloc("a-aged", "sano", "9001", t0.Add(-2*time.Hour-50*time.Minute), t0.Add(-2*time.Hour), false) // older than all 20
	p := &pass{allocs: map[string]*v1alpha1.Allocation{"a-aged": aged}}
	if got := p.planningWaits(pv); len(got) != 20 {
		t.Fatalf("%d waits with an aged-out own wait, want the 20 recorded", len(got))
	}
	if w, _ := planningWait(p.planningWaits(pv)); w != 18*time.Minute {
		t.Errorf("planning wait %s, want the 18th smallest of 1..20 min, 18 min", w)
	}
	newest := freshAlloc("a-new", "sano", "9002", t0.Add(30*time.Hour-90*time.Minute), t0.Add(30*time.Hour), false) // 90 min, newest
	p.allocs["a-new"] = newest
	got := p.planningWaits(pv)
	if len(got) != 20 || got[len(got)-1].JobID != "9002" || got[0].JobID != "oldb" {
		t.Fatalf("waits %d, last %s, first %s; want 20, the newest own wait last and the oldest recorded dropped", len(got), got[len(got)-1].JobID, got[0].JobID)
	}
	bad := &pass{allocs: map[string]*v1alpha1.Allocation{
		"a-requeued": freshAlloc("a-requeued", "sano", "9101", t0, t0.Add(3*time.Hour), false),
		"a-zero":     freshAlloc("a-zero", "sano", "9102", time.Time{}, t0.Add(time.Hour), false),
		"a-backward": freshAlloc("a-backward", "sano", "9103", t0.Add(time.Hour), t0, false),
	}}
	bad.allocs["a-requeued"].Status.AtProvider.Requeued = true
	empty := &providerView{name: "sano", prov: &v1alpha1.Provider{}}
	empty.prov.Status.QueueWaits = []v1alpha1.QueueWait{{JobID: "z", StartTime: metav1.NewTime(t0)}} // a recorded wait with no submission
	if got := bad.planningWaits(empty); len(got) != 0 {
		t.Errorf("waits %+v, want none: a requeued job, a zero submission and a backward start are not waits", got)
	}
}
