package lifecycle

// Crash-loop hold rows from the Gemini Carbon review of PR #842 (HBEP-7, Health and restarts, The crash-loop hold):
// a lift cut short between two records' marks is finished by the next pass; a pass retried after a lift writes no
// second hold from the same failure; a spec with no workload never panics a failing Instance's end.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// holdPatchFault refuses, once, the patch of the ControllerRevision it names, as an API server that answers one
// request with an error (or a controller that dies before its next write).
type holdPatchFault struct {
	mu   sync.Mutex
	name string
}

func (f *holdPatchFault) arm(name string) { f.mu.Lock(); f.name = name; f.mu.Unlock() }

func (f *holdPatchFault) funcs() interceptor.Funcs {
	return interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if _, ok := obj.(*appsv1.ControllerRevision); ok {
			f.mu.Lock()
			hit := f.name != "" && obj.GetName() == f.name
			if hit {
				f.name = ""
			}
			f.mu.Unlock()
			if hit {
				return errors.New("injected: the patch of " + obj.GetName() + " is refused once")
			}
		}
		return c.Patch(ctx, obj, patch, opts...)
	}}
}

// A lift cut short between two records' marks is finished by the next pass, with one CrashLoopHoldLifted event. A
// primary and its extra fail on one ID (two records). The operator names the first record by name; the pass that
// lifts is refused the patch of the other record. The named record must be marked last, so that it is still unlifted
// and the next pass, finding the annotation naming it, marks both and raises the event.
func TestHoldALiftCutShortIsFinishedByTheNextPass(t *testing.T) {
	fault := &holdPatchFault{}
	rg := newRig(t, withInterceptors(fault.funcs()))
	rg.engine = func(string) afake.Engine { return holdFailingQualify() }
	md := mdSpec("md")
	md.Spec.OverAllocation = ptrTo(int32(1))
	rg.create(md)
	startUntil(rg, "md", 2*time.Minute, "two Instances", func() bool { return len(rg.instances("md")) == 2 })
	startUntil(rg, "md", 10*time.Minute, "two hold records", func() bool { return len(holdRecords(rg)) == 2 })
	recs := holdRecords(rg) // by name: the named one first, so a lift that marks by name order would mark it first
	named, other := recs[0].Name, recs[1].Name
	if named > other {
		named, other = other, named
	}
	rg.engine = func(string) afake.Engine { return afake.Engine{} }
	fault.arm(other)
	holdLiftWith(rg, named)
	rg.clock.Advance(startTick)
	if _, err := rg.r.Reconcile(rg.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}}); err == nil {
		t.Fatalf("the pass whose patch of %s was refused returned no error", other)
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 0 {
		t.Fatalf("%d %s events from the pass cut short, want 0", n, holdLiftedReason)
	}
	startUntil(rg, "md", 10*time.Minute, "a ready Instance after the lift is finished", func() bool { return rg.readyCount("md") >= 1 })
	if n := holdUnlifted(rg); n != 0 {
		t.Errorf("%d records left unlifted after the next pass, want both lifted", n)
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 1 {
		t.Errorf("%d %s events, want 1", n, holdLiftedReason)
	}
}

// A pass retried after a lift writes no second hold from the same failure. The Instance's record exists, lifted,
// before its end is written (a pass that wrote it and died, and an operator's lift in between): when the Instance
// ends, the record is found lifted, so nothing is held, at any pass, and the next start is made.
func TestHoldARetriedEndAfterALiftHoldsNothing(t *testing.T) {
	rg, first := verifRig(t, holdFailingQualify)
	raw := []byte(`{"trigger":"QualificationFailed","instance":"` + first.Name + `","instanceUID":"` + string(first.UID) + `"}`)
	rec, err := v1alpha1.NewCrashLoopHoldRecord(rigNS, "md", string(rg.instance(first.Name).Spec.DeploymentID), first.UID, raw)
	if err != nil {
		t.Fatal(err)
	}
	rec.Annotations[v1alpha1.Group+"/crash-loop-hold-lifted"] = "the operator lifted it at 2026-11-02T08:00:30Z"
	rg.create(rec)
	for end := rg.clock.Now().Add(20 * time.Minute); rg.clock.Now().Before(end) && rg.submissions() < 2; {
		startStep(rg, "md", startTick)
		if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Reason == holdReason {
			t.Fatalf("at %s Degraded is %s from a failure whose record was lifted", rg.clock.Now().Format(time.TimeOnly), c.Reason)
		}
	}
	if st := rg.instance(first.Name).Status; st.EndReason != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("the Instance ended %q, want QualificationFailed", st.EndReason)
	}
	if rg.submissions() < 2 {
		t.Errorf("%d submissions, want the next start made", rg.submissions())
	}
	if n := len(rg.rec.Find(eventDegraded, holdReason)); n != 0 {
		t.Errorf("%d %s events, want 0", n, holdReason)
	}
}

// A spec with no workload (refused, SpecUnsupported) never panics a failing Instance's end, and writes no hold. The
// Instance starts under a valid spec whose engine never runs; the workload is then removed; at startTimeout (20 min)
// the Instance ends StartTimeout, never ready.
func TestHoldNoWorkloadNeverPanicsAnEnd(t *testing.T) {
	rg, first := verifRig(t, func() afake.Engine { return afake.Engine{StartDelay: 3 * time.Hour} },
		withProfile(func(p *v1alpha1.PlatformProfileSpec) {
			p.Health = &v1alpha1.HealthThresholds{StartTimeout: dur(20 * time.Minute)}
		}))
	startUntil(rg, "md", 2*time.Minute, "the Instance starting", func() bool {
		return rg.instance(first.Name).Status.Phase == v1alpha1.InstanceStarting
	})
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Workload = nil })
	startUntil(rg, "md", 40*time.Minute, "the Instance ended", func() bool { return ended(rg.instance(first.Name)) })
	if st := rg.instance(first.Name).Status; st.EndReason != v1alpha1.ReasonStartTimeout {
		t.Fatalf("the Instance ended %q, want StartTimeout", st.EndReason)
	}
	if n := len(holdRecords(rg)); n != 0 {
		t.Errorf("%d hold records under a spec with no workload, want 0", n)
	}
}

// holdEndFault refuses, once when armed, the status write that ends an Instance with RestartLoop: a pass cut short
// between the hold's record and the end.
type holdEndFault struct {
	mu    sync.Mutex
	armed bool
}

func (f *holdEndFault) funcs() interceptor.Funcs {
	return interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		if in, ok := obj.(*v1alpha1.Instance); ok && in.Status.EndReason == v1alpha1.ReasonRestartLoop {
			f.mu.Lock()
			hit := f.armed
			f.armed = false
			f.mu.Unlock()
			if hit {
				return errors.New("injected: the status write that ends " + in.Name + " is refused once")
			}
		}
		return c.SubResource(sub).Update(ctx, obj, opts...)
	}}
}

// A RestartLoop pass cut short after the hold's record and before the end: the Instance is still ready when the next
// pass reads the holds. It must not lift its own hold; the next pass carries out its end, and nothing is made on the
// held ID. The ladder is TestHoldARestartLoopHolds's, with each restart back to ready before the next crash.
func TestHoldARestartLoopCutShortKeepsItsHold(t *testing.T) {
	fault := &holdEndFault{}
	rg, in, alloc := healthRig(t, func() afake.Engine { return afake.Engine{} }, withInterceptors(fault.funcs()))
	ag := rg.agentOf(alloc).agent
	// Each restart is let back to ready before the next crash, so the last rung fails a ready Instance.
	for k := 0; k < 4; k++ {
		starts := len(ag.Starts())
		ag.CrashWorker(healthWorker, 1)
		healthUntilEvent(rg, in.Name, k, 3*time.Minute, startTick)
		for len(ag.Starts()) == starts {
			startStep(rg, "md", startTick)
		}
		startUntil(rg, "md", 5*time.Minute, "ready again", func() bool { return rg.instance(in.Name).Status.Phase == v1alpha1.InstanceReady })
	}
	fault.mu.Lock()
	fault.armed = true
	fault.mu.Unlock()
	ag.CrashWorker(healthWorker, 1)
	key := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}}
	var refused bool
	for end := rg.clock.Now().Add(3 * time.Minute); len(holdRecords(rg)) == 0; {
		if !rg.clock.Now().Before(end) {
			t.Fatalf("no hold record by %s", rg.clock.Now().Format(time.TimeOnly))
		}
		rg.clock.Advance(startTick)
		if err := rg.prov.Sync(rg.ctx); err != nil {
			t.Fatal(err)
		}
		rg.syncAgents()
		if _, err := rg.r.Reconcile(rg.ctx, key); err != nil {
			refused = true
		}
	}
	if !refused || rg.instance(in.Name).Status.Phase != v1alpha1.InstanceReady {
		t.Fatalf("refused %v, phase %s: the row needs the end cut short with the Instance still ready", refused, rg.instance(in.Name).Status.Phase)
	}
	jobs := rg.submissions()
	startUntil(rg, "md", 3*time.Minute, "the Instance ended", func() bool { return ended(rg.instance(in.Name)) })
	if got := rg.instance(in.Name).Status.EndReason; got != v1alpha1.ReasonRestartLoop {
		t.Fatalf("the Instance ended %q, want RestartLoop", got)
	}
	holdNothingNew(t, rg, holdSnapshot(rg), holdWatch)
	if rg.submissions() != jobs {
		t.Errorf("%d submissions, want %d: nothing is made on the held ID", rg.submissions(), jobs)
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 0 {
		t.Errorf("%d %s events: the ending Instance lifted its own hold", n, holdLiftedReason)
	}
	if n := holdUnlifted(rg); n != 1 {
		t.Errorf("%d unlifted records, want 1", n)
	}
}
