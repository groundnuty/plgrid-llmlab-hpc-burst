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
