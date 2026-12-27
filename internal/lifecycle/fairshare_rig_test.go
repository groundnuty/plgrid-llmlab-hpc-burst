package lifecycle

// The fair-share cap end to end (HBEP-7, Fair yielding; its Test plan row), on the rig: real passes, the fake Provider's
// controller writing contention from its pending queue (pkg/provider/fake, part A). The handover timeline of
// handover_test.go: the primary is ready at 08:01:10, its replacement is made at 09:19:30, its job starts at 09:19:40 and
// it is ready at 09:20:30; the primary's natural drain start is 09:50:20. The Provider's cap is 1 GPU after another user's
// job has waited 60 min, so with the primary's and the replacement's jobs both running we are 1 over from 09:19:40.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const fsLitCause = "the fair-share cap on " + rigProvider

// fsArm gives the rig's Provider a cap of max GPUs after waitAfter, and the fake platform privateData ["none"].
func fsArm(rg *rig, max int32, waitAfter string) {
	rg.t.Helper()
	var p v1alpha1.Provider
	if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProvider}, &p); err != nil {
		rg.t.Fatal(err)
	}
	p.Spec.FairShare = &v1alpha1.FairShare{MaxGPUsWhileOthersWait: max, OthersWaitAfter: v1alpha1.Duration(waitAfter)}
	if err := rg.c.Update(rg.ctx, &p); err != nil {
		rg.t.Fatal(err)
	}
	rg.prov.PrivateData = []string{"none"}
}

// fsOptIn sets the deployment's releaseForFairShare (read live).
func fsOptIn(rg *rig, md string, on bool) {
	rg.mutateMD(md, func(m *v1alpha1.ModelDeployment) {
		if m.Spec.RetentionPolicy == nil {
			m.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{}
		}
		m.Spec.RetentionPolicy.ReleaseForFairShare = on
	})
}

func fsEvents(rg *rig, action, reason string) []string {
	var out []string
	for _, e := range rg.rec.Find(action, reason) {
		out = append(out, e.Message)
	}
	return out
}

// One over, the overlap's primary drains early: as soon as the replacement is ready, the primary drains (marked, its
// Allocation too), one EarlyHandover event says so, and once it has ended its Allocation is released with the cap's
// cause, 30 min before the natural drain start. The replacement serves on, and no further step is taken.
func TestFairShareRigEarlyHandover(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	alloc := p.Spec.AllocationRef.Name
	hoStepTo(rg, hoT(9, 19, 30), time.Minute, func() {
		if ph := hoPhase(rg, p.Name); ph != v1alpha1.InstanceReady {
			t.Fatalf("at %s the primary is %s before any overlap: one GPU is not over the cap", rg.clock.Now().Format(time.TimeOnly), ph)
		}
	})
	// The primary is deleted soon after its Allocation is released, so its end is read while it exists.
	var ended *v1alpha1.Instance
	var repl []v1alpha1.Instance
	hoStepTo(rg, hoT(9, 25, 0), 10*time.Second, func() {
		if r := hoRepl(rg, p.Name); len(r) > 0 {
			repl = r
		}
		var in v1alpha1.Instance
		if ended == nil && rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: p.Name}, &in) == nil && in.Status.Phase == v1alpha1.InstanceEnded {
			ended = in.DeepCopy()
		}
	})
	if len(repl) != 1 || rg.instance(repl[0].Name).Status.Phase != v1alpha1.InstanceReady {
		t.Fatalf("replacements %v by 09:25, want one ready", repl)
	}
	if ended == nil || ended.Status.EndReason != v1alpha1.ReasonDrained || !ended.Status.EndTime.Time.Before(hoT(9, 50, 20)) {
		t.Fatalf("the primary ended %+v by 09:25, want drained early (its natural drain start is 09:50:20)", ended)
	}
	if ended.Annotations[v1alpha1.AnnotationFairShareStep] == "" {
		t.Errorf("the drained primary carries no step mark")
	}
	if !allocReleased(rg, alloc) {
		t.Fatalf("the primary's Allocation %s is not released once its Instance ended", alloc)
	}
	if a, ok := rg.allocation(alloc); ok && a.Annotations[v1alpha1.AnnotationReleaseCause] != fsLitCause {
		t.Errorf("release cause %q, want %q", a.Annotations[v1alpha1.AnnotationReleaseCause], fsLitCause)
	}
	ev := fsEvents(rg, eventReplaced, v1alpha1.EventReasonEarlyHandover)
	if len(ev) != 1 || !strings.Contains(ev[0], rigProvider) || !strings.Contains(ev[0], p.Name) {
		t.Errorf("EarlyHandover events %v, want one naming the Provider and %s", ev, p.Name)
	}
	hoStepTo(rg, hoT(9, 55, 0), time.Minute, nil)
	if ph := hoPhase(rg, repl[0].Name); ph != v1alpha1.InstanceReady {
		t.Errorf("the replacement is %s at 09:55, want ready: one GPU is not over", ph)
	}
	if n := len(fsEvents(rg, eventReplaced, v1alpha1.EventReasonEarlyHandover)); n != 1 {
		t.Errorf("%d EarlyHandover events by 09:55, want 1", n)
	}
}

// Nobody waits long enough: the waiter has pended 59 min when the overlap starts, and pends with QOSMaxGRESPerUser
// besides: the primary drains at its natural drain start, not before. The same fixture as the row above, so it drains
// early once the cap is in force.
func TestFairShareRigNobodyWaitsLongEnough(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(
		pfake.PendingSince("other-login", 1, "Priority", hoT(8, 50, 0)), // 59 min at 09:49
		pfake.PendingSince("other-login-2", 1, "QOSMaxGRESPerUser", hoT(6, 0, 0)),
	)
	hoStepTo(rg, hoT(9, 49, 0), time.Minute, func() {
		if ph := hoPhase(rg, p.Name); ph != v1alpha1.InstanceReady {
			t.Fatalf("at %s the primary is %s: nobody has waited 60 min for a reason the cap counts", rg.clock.Now().Format(time.TimeOnly), ph)
		}
	})
	if n := len(fsEvents(rg, eventReplaced, v1alpha1.EventReasonEarlyHandover)); n != 0 {
		t.Errorf("%d EarlyHandover events, want 0", n)
	}
}

// Not opted in: under Keep without releaseForFairShare the primary is never drained early, and a FairShareUnfreeable
// event, raised once, names the GPUs the deployment holds.
func TestFairShareRigNotOptedInIsReported(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	hoStepTo(rg, hoT(9, 49, 0), time.Minute, func() {
		if ph := hoPhase(rg, p.Name); ph != v1alpha1.InstanceReady {
			t.Fatalf("at %s the primary is %s: a Keep deployment is never drained early", rg.clock.Now().Format(time.TimeOnly), ph)
		}
	})
	ev := fsEvents(rg, eventDegraded, v1alpha1.ReasonFairShareUnfreeable)
	if len(ev) != 1 || !strings.Contains(ev[0], "holds 2") {
		t.Errorf("FairShareUnfreeable events %v, want one naming the 2 GPUs it holds", ev)
	}
}

// Extras: while the cap is in force, a missing primary of a deployment with overAllocation 1 is placed with no extra;
// with nobody waiting, the same deployment gets its extra.
func TestFairShareRigNoExtraWhileInForce(t *testing.T) {
	for _, waiting := range []bool{true, false} {
		name := "in force"
		if !waiting {
			name = "nobody waiting"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRig(t, withMaxTime(4*time.Hour))
			fsArm(rg, 8, "60m")
			if waiting {
				rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", rigStart.Add(-2*time.Hour)))
			}
			rg.Step() // the Provider's controller reads the queue
			md := mdSpec("md")
			md.Spec.OverAllocation = ptrTo(int32(1))
			rg.create(md)
			startUntil(rg, "md", time.Minute, "the first Instances", func() bool { return len(rg.instances("md")) > 0 })
			rg.run(time.Minute, startTick)
			n := len(rg.instances("md"))
			if waiting && n != 1 {
				t.Errorf("%d Instances while the cap is in force, want the primary alone", n)
			}
			if !waiting && n != 2 {
				t.Errorf("%d Instances with nobody waiting, want the primary and its extra", n)
			}
		})
	}
}

// A stale read stands aside: the Provider's controller stops reading (its read time stays) while its last read shows a
// waiter: from 3 min after that read nothing drains early, and one FairShareStale event says why.
func TestFairShareRigAStaleReadStandsAside(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	rg.Step()                                   // one good read at 08:01:20
	rg.prov.ContentionInterval = 24 * time.Hour // no further read: the read time stays
	hoStepTo(rg, hoT(9, 49, 0), time.Minute, func() {
		if ph := hoPhase(rg, p.Name); ph != v1alpha1.InstanceReady {
			t.Fatalf("at %s the primary is %s: a stale read never applies the cap", rg.clock.Now().Format(time.TimeOnly), ph)
		}
	})
	if ev := fsEvents(rg, eventDegraded, v1alpha1.ReasonFairShareStale); len(ev) != 1 {
		t.Errorf("FairShareStale events %v, want one", ev)
	}
}

// The opt-in removed mid-step: the deployment drops releaseForFairShare after its primary was marked and drained early
// (Keep, so the cap may no longer free it): the mark is cleared and the Allocation follows its own retention, Keep, so it
// is kept, not released by the cap (HBEP-7, Fair yielding, The step mark, as amended by #861).
func TestFairShareRigOptInRemovedClearsTheMark(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	alloc := p.Spec.AllocationRef.Name
	// Step until the primary is marked and draining, and drop the opt-in in that very moment, before its drain ends.
	hoStepTo(rg, hoT(9, 25, 0), 10*time.Second, func() {
		in := rg.instance(p.Name)
		if in.Annotations[v1alpha1.AnnotationFairShareStep] != "" && rg.md(hoMD).Spec.RetentionPolicy.ReleaseForFairShare {
			fsOptIn(rg, hoMD, false)
		}
	})
	if rg.md(hoMD).Spec.RetentionPolicy.ReleaseForFairShare {
		t.Fatal("the primary was never marked: the row needs the step taken")
	}
	hoStepTo(rg, hoT(9, 35, 0), 10*time.Second, nil)
	a, ok := rg.allocation(alloc)
	if !ok || allocReleased(rg, alloc) {
		t.Fatalf("Allocation %s released after the opt-in was removed, want it kept under Keep", alloc)
	}
	if a.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
		t.Errorf("Allocation %s still carries the step mark %q, want it cleared", alloc, a.Annotations[v1alpha1.AnnotationFairShareStep])
	}
}

// A step cut short between the mark and the drain: the controller dies right after it marks the primary's Allocation,
// before the Instance's mark and the drain. The restarted controller, from the mark alone, marks the Instance and drains
// it, and releases the Allocation once it ended; nothing is placed on the marked Allocation meanwhile.
func TestFairShareRigAStepCutShortAfterTheMarkIsResumed(t *testing.T) {
	k := &hoKiller{}
	rg := newRig(t, withMaxTime(4*time.Hour), withInterceptors(k.funcs()))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	alloc := p.Spec.AllocationRef.Name
	k.arm(func(op string, obj client.Object) bool {
		a, ok := obj.(*v1alpha1.Allocation)
		return ok && op == "update" && a.Name == alloc && a.Annotations[v1alpha1.AnnotationFairShareStep] != ""
	})
	if !k.stepTo(rg, hoT(9, 25, 0), 10*time.Second) {
		t.Fatal("the controller never marked the primary's Allocation")
	}
	if in := rg.instance(p.Name); in.Status.Phase != v1alpha1.InstanceReady || in.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
		t.Fatalf("at the death the primary is %s with mark %q, want ready and unmarked", in.Status.Phase, in.Annotations[v1alpha1.AnnotationFairShareStep])
	}
	k.revive(rg)
	var ended *v1alpha1.Instance
	hoStepTo(rg, hoT(9, 40, 0), 10*time.Second, func() {
		var in v1alpha1.Instance
		if ended == nil && rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: p.Name}, &in) == nil && in.Status.Phase == v1alpha1.InstanceEnded {
			ended = in.DeepCopy()
		}
	})
	if ended == nil || ended.Status.EndReason != v1alpha1.ReasonDrained || ended.Annotations[v1alpha1.AnnotationFairShareStep] == "" {
		t.Fatalf("the primary after the restart: %+v, want it marked and drained early", ended)
	}
	if !allocReleased(rg, alloc) {
		t.Errorf("Allocation %s not released after the resumed step", alloc)
	}
	for _, in := range rg.instances(hoMD) {
		if in.Name != p.Name && in.Spec.AllocationRef.Name == alloc {
			t.Errorf("Instance %s was placed on the marked Allocation %s", in.Name, alloc)
		}
	}
}

// fsRepl returns the live Instances of md that name pred as their predecessor.
func fsRepl(rg *rig, md, pred string) []v1alpha1.Instance {
	var out []v1alpha1.Instance
	for _, in := range rg.instances(md) {
		if in.Annotations[v1alpha1.AnnotationPredecessor] == pred && !ended(&in) {
			out = append(out, in)
		}
	}
	return out
}

// fsTwoDeployments starts deployment "b" at 08:00:00 and "a" five minutes later, each with one primary, on the rig's
// Provider, and steps to 09:35, when both have a ready replacement (b's made 09:19:30, a's in the coarse step to 09:25):
// b's natural drain start, 09:50:20, is nearer than a's, 09:55:20. It returns the two primaries.
func fsTwoDeployments(t *testing.T, rg *rig) (pa, pb string) {
	t.Helper()
	rg.create(mdSpec("b"))
	rg.run(5*time.Minute, 10*time.Second)
	rg.create(mdSpec("a"))
	rg.run(2*time.Minute, 10*time.Second)
	pa, pb = rg.instances("a")[0].Name, rg.instances("b")[0].Name
	for _, md := range []string{"a", "b"} {
		fsOptIn(rg, md, true)
	}
	hoStepTo(rg, hoT(9, 35, 0), time.Minute, nil)
	for _, c := range []struct{ md, p string }{{"a", pa}, {"b", pb}} {
		r := fsRepl(rg, c.md, c.p)
		if len(r) != 1 || rg.instance(r[0].Name).Status.Phase != v1alpha1.InstanceReady || hoPhase(rg, c.p) != v1alpha1.InstanceReady {
			t.Fatalf("deployment %s at 09:35: primary %s %s, replacements %v; want both ready", c.md, c.p, hoPhase(rg, c.p), r)
		}
	}
	return pa, pb
}

// Two deployments, one GPU over: 4 running GPUs over a cap of 3, each deployment with a ready overlap, b's nearer its
// natural drain. Exactly one early handover is made, b's, even when a's pass takes the lock first: a's pass picks b's
// step and acts on nothing; b's pass marks and drains its primary. Then concurrently, the two passes on two workers.
func TestFairShareRigTwoDeploymentsOneGPUOver(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		name := "a's pass first"
		if concurrent {
			name = "both passes at once"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRig(t, withMaxTime(4*time.Hour))
			fsArm(rg, 3, "60m")
			pa, pb := fsTwoDeployments(t, rg)
			// The waiter appears now; the Provider's controller reads it at its next read, due 30 s after its last.
			rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
			rg.clock.Advance(40 * time.Second)
			if err := rg.prov.Sync(rg.ctx); err != nil {
				t.Fatal(err)
			}
			rg.syncAgents()
			reconcile := func(md string) error {
				_, err := rg.r.Reconcile(rg.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: md}})
				return err
			}
			if !concurrent {
				if err := reconcile("a"); err != nil {
					t.Fatal(err)
				}
				if ph := hoPhase(rg, pa); ph != v1alpha1.InstanceReady || rg.instance(pb).Annotations[v1alpha1.AnnotationFairShareStep] != "" {
					t.Fatalf("after a's pass alone: a's primary %s, b's mark %q; want a's ready and nothing marked (a's pass acts on nothing)", ph, rg.instance(pb).Annotations[v1alpha1.AnnotationFairShareStep])
				}
				if err := reconcile("b"); err != nil {
					t.Fatal(err)
				}
			} else {
				errs := make(chan error, 2)
				start := make(chan struct{})
				for _, md := range []string{"a", "b"} {
					go func(md string) { <-start; errs <- reconcile(md) }(md)
				}
				close(start)
				for range 2 {
					if err := <-errs; err != nil {
						t.Fatal(err)
					}
				}
				if err := reconcile("b"); err != nil { // b's pass, once more, as its requeue would run it
					t.Fatal(err)
				}
			}
			if ph := hoPhase(rg, pb); ph != v1alpha1.InstanceDraining && ph != v1alpha1.InstanceEnded {
				t.Errorf("b's primary is %s, want it drained early", ph)
			}
			if ph := hoPhase(rg, pa); ph != v1alpha1.InstanceReady {
				t.Errorf("a's primary is %s, want ready: one GPU over takes one step", ph)
			}
			if n := len(fsEvents(rg, eventReplaced, v1alpha1.EventReasonEarlyHandover)); n != 1 {
				t.Errorf("%d EarlyHandover events, want exactly one, b's", n)
			}
		})
	}
}
