package lifecycle

// A hold lifts when an Instance of its ID becomes ready, even in the pass that wrote it (#834's checklist, finding 4 of
// #888's first review). HBEP-7, The crash-loop hold: a hold "lifts by itself when an Instance of that ID becomes ready"
// (What lifts it: "an Instance of the held ID becoming ready"). Lifts are judged at step 2 only, from Instances that are
// ready then, so a sibling that becomes ready in step 6 after another Instance of its ID failed its first start, and is
// drained before the next pass's step 2 (as surplus in step 7, or as a hedge's loser), is never seen ready there.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// Two Instances of one ID start (an engine slow enough that neither gets ready on its own). In one pass, driven through
// the controller's own steps in their order: the first fails its first start, which writes a hold (no Instance of the
// ID is ready at that moment); then the second becomes ready; then it drains, as step 7's scale-down drains a ready
// surplus. The passes that follow must find the hold lifted: an Instance of the held ID became ready after it began.
func TestHoldLiftsWhenASiblingIsReadyInTheSamePassAndThenDrains(t *testing.T) {
	rg := newRig(t)
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.Instances = 2
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "two Instances started", func() bool {
		started := 0
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				started++
			}
		}
		return len(rg.instances("md")) == 2 && started == 2
	})

	p := rg.passOf("md")
	if len(p.insts) != 2 || p.insts[0].Spec.DeploymentID != p.insts[1].Spec.DeploymentID || p.insts[0].Spec.DeploymentID == "" {
		t.Fatalf("want two Instances of one ID, got %d", len(p.insts))
	}
	i1, i2 := p.insts[0], p.insts[1]
	a1, a2 := p.allocs[i1.Spec.AllocationRef.Name], p.allocs[i2.Spec.AllocationRef.Name]
	// Step 6, the first Instance: its first start fails, with no Instance of the ID ready, so the hold is written.
	if err := p.failNoted(i1, a1, v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	// Step 6, the second Instance: it becomes ready, and the hold lifts at once: the class is no longer held and its
	// CrashLoopHeld reason is gone for the rest of the pass, with one CrashLoopHoldLifted event.
	if err := p.becomeReady(i2, a2); err != nil {
		t.Fatal(err)
	}
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Fatal("the hold did not lift when an Instance of its ID became ready")
	}
	assertLiftedInPass(t, rg, p, i2)
	// Step 7: it drains, as a ready surplus does.
	if err := p.startDrain(i2); err != nil {
		t.Fatal(err)
	}
	recs := holdRecords(rg)
	if len(recs) != 1 {
		t.Fatalf("%d hold records after the first Instance's failed first start, want 1", len(recs))
	}
	if got := rg.instance(i2.Name); got.Status.ReadyTime == nil || got.Status.Phase != v1alpha1.InstanceDraining {
		t.Fatalf("the second Instance is %s, ready time %v; want it ready once, then draining", got.Status.Phase, got.Status.ReadyTime)
	}

	// The passes that follow.
	for range 6 {
		rg.clock.Advance(startTick)
		rg.Step()
	}
	rec := holdRecords(rg)[0]
	if rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Errorf("hold %s is still unlifted although Instance %s of its ID became ready (at %s) after it began; nothing ready is left to lift it",
			rec.Name, i2.Name, rg.instance(i2.Name).Status.ReadyTime.Time.Format(time.TimeOnly))
	}
}

// The crash-safety condition (the science agent's ruling on #834's finding 4): the lift at becoming ready is written
// before anything may drain that Instance, and a failed lift write fails the pass. Here the record's lift patch fails
// once: becoming ready reports it (and the pass would fail after step 6), a drain of that Instance is refused, and the
// Instance stays ready; the next pass sees it ready at step 2 and lifts the hold.
func TestHoldAFailedLiftAtReadyDrainsNothing(t *testing.T) {
	var failPatch atomic.Bool
	rg := newRig(t, withInterceptors(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if _, ok := obj.(*appsv1.ControllerRevision); ok && failPatch.Load() {
			return errors.New("injected lift patch failure")
		}
		return c.Patch(ctx, obj, patch, opts...)
	}}))
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.Instances = 2
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "two Instances started", func() bool {
		started := 0
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				started++
			}
		}
		return len(rg.instances("md")) == 2 && started == 2
	})
	p := rg.passOf("md")
	i1, i2 := p.insts[0], p.insts[1]
	a1, a2 := p.allocs[i1.Spec.AllocationRef.Name], p.allocs[i2.Spec.AllocationRef.Name]
	if err := p.failNoted(i1, a1, v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if n := len(holdRecords(rg)); n != 1 {
		t.Fatalf("%d hold records, want 1", n)
	}
	failPatch.Store(true)
	if err := p.becomeReady(i2, a2); err == nil || p.liftErr == nil {
		t.Fatalf("becoming ready with a failing lift: %v, liftErr %v; want the failure reported and recorded for the pass", err, p.liftErr)
	}
	if err := p.startDrain(i2); err == nil {
		t.Fatal("the Instance was drained although its ID's hold could not be lifted")
	}
	if got := rg.instance(i2.Name); got.Status.Phase != v1alpha1.InstanceReady {
		t.Fatalf("the Instance is %s, want still ready", got.Status.Phase)
	}
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] != "" {
		t.Fatal("the hold reads lifted although its lift patch failed")
	}
	failPatch.Store(false)
	_ = rg.passOf("md") // step 2 of the next pass sees the Instance ready and lifts the hold
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Error("the next pass did not lift the hold, though an Instance of its ID is ready")
	}
}

// assertLiftedInPass checks the pass's state after a lift at becoming ready: in's class is not held, Degraded has no
// CrashLoopHeld, and one CrashLoopHoldLifted event was raised.
func assertLiftedInPass(t *testing.T, rg *rig, p *pass, in *v1alpha1.Instance) {
	t.Helper()
	class, _ := p.holdClassOf(in)
	if cid := p.ids[class]; cid == nil || cid.held != "" {
		t.Errorf("the class is still held after the lift: %+v", cid)
	}
	for _, d := range p.degraded {
		if d.reason == v1alpha1.ReasonCrashLoopHeld {
			t.Errorf("Degraded still carries CrashLoopHeld after the lift: %s", d.message)
		}
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 1 {
		t.Errorf("%d %s events, want 1", n, holdLiftedReason)
	}
}

// twoStarting makes md with two Instances of one ID that a slow engine keeps starting, and returns the rig and a pass.
func twoStarting(t *testing.T, opts ...rigOption) (*rig, *pass) {
	t.Helper()
	rg := newRig(t, opts...)
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.Instances = 2
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "two Instances started", func() bool {
		started := 0
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				started++
			}
		}
		return len(rg.instances("md")) == 2 && started == 2
	})
	return rg, rg.passOf("md")
}

// A hold read at step 2 (written by an earlier pass) lifts at once when an Instance of its ID becomes ready in step 6.
func TestHoldReadAtStepTwoLiftsWhenASiblingBecomesReady(t *testing.T) {
	rg, p := twoStarting(t)
	i1, i2 := p.insts[0], p.insts[1]
	if err := p.failNoted(i1, p.allocs[i1.Spec.AllocationRef.Name], v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md") // step 2 reads the hold: the class is held
	in2 := p.instanceByUID(i2.UID)
	class, _ := p.holdClassOf(in2)
	if cid := p.ids[class]; cid == nil || cid.held == "" {
		t.Fatalf("the next pass's step 2 did not hold the class: %+v", cid)
	}
	if err := p.becomeReady(in2, p.allocs[in2.Spec.AllocationRef.Name]); err != nil {
		t.Fatal(err)
	}
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Fatal("a hold read at step 2 did not lift when an Instance of its ID became ready in step 6")
	}
	assertLiftedInPass(t, rg, p, in2)
}

// An old ID's hold lifted by its Instance becoming ready during a rollout leaves the class's current ID's hold alone:
// the class stays held, and Degraded keeps its CrashLoopHeld.
func TestHoldAnOldIDsLiftKeepsTheCurrentIDsHold(t *testing.T) {
	rg, p := twoStarting(t)
	old := p.insts[0].Spec.DeploymentID
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		md.Spec.Source.Served.Flags = append(md.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "dtype", Value: "bfloat16"})
	})
	p = rg.passOf("md")
	i1, i2 := p.insts[0], p.insts[1]
	class, _ := p.holdClassOf(i1)
	cid := p.ids[class]
	if cid == nil || cid.id == "" || cid.id == old {
		t.Fatalf("the current ID did not change: %+v", cid)
	}
	// The current ID is held (as by an earlier record of it).
	cid.held = "the current ID's hold"
	p.degrade(v1alpha1.ReasonCrashLoopHeld, "provisioning in class %s/%s is held: %s", class.GPUModel, class.CPUArch, cid.held)
	// The old ID: one Instance fails its first start (a hold of the old ID), the other becomes ready (its lift).
	if err := p.failNoted(i1, p.allocs[i1.Spec.AllocationRef.Name], v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if err := p.becomeReady(i2, p.allocs[i2.Spec.AllocationRef.Name]); err != nil {
		t.Fatal(err)
	}
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Fatal("the old ID's hold did not lift")
	}
	held := false
	for _, d := range p.degraded {
		if d.reason == v1alpha1.ReasonCrashLoopHeld {
			held = true
		}
	}
	if cid.held != "the current ID's hold" || !held {
		t.Errorf("after the old ID's lift: class held %q, CrashLoopHeld %v; want the current ID's hold kept", cid.held, held)
	}
}

// A full pass: an Instance becomes ready in step 6 while its ID is held, and the lift patch fails. The pass fails right
// after step 6: step 10 never writes the deployment's status, and nothing drains the Instance. The next pass lifts.
func TestHoldAFailedLiftAtReadyFailsThePassAfterStepSix(t *testing.T) {
	var failPatch atomic.Bool
	failPatch.Store(true)
	rg := newRig(t, withInterceptors(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if _, ok := obj.(*appsv1.ControllerRevision); ok && failPatch.Load() {
			return errors.New("injected lift patch failure")
		}
		return c.Patch(ctx, obj, patch, opts...)
	}}))
	var failName atomic.Value
	failName.Store("")
	rg.engine = func(string) afake.Engine {
		return afake.Engine{Qualify: func(i agentapi.DesiredInstance, r agentapi.QualifyRequest) agentapi.QualifyResult {
			if i.Name == failName.Load().(string) {
				return holdFailingQualify().Qualify(i, r)
			}
			return afake.DefaultQualify(i, r)
		}}
	}
	md := mdSpec("md")
	md.Spec.Instances = 2
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "two Instances", func() bool { return len(rg.instances("md")) == 2 })
	p := rg.passOf("md")
	first, second := p.insts[0], p.insts[1] // step 6 visits them in this order
	failName.Store(first.Name)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}}
	for end := rg.clock.Now().Add(2 * time.Hour); ; {
		if !rg.clock.Now().Before(end) {
			t.Fatal("the second Instance never became ready")
		}
		rg.clock.Advance(startTick)
		if err := rg.prov.Sync(rg.ctx); err != nil {
			t.Fatal(err)
		}
		rg.syncAgents()
		wasReady := rg.instance(second.Name).Status.Phase == v1alpha1.InstanceReady
		before := rg.md("md").Status.LastReconcileTime
		_, err := rg.r.Reconcile(rg.ctx, req)
		if rg.instance(second.Name).Status.Phase != v1alpha1.InstanceReady {
			if err != nil {
				t.Fatalf("a pass before the second Instance's ready failed: %v", err)
			}
			continue
		}
		if wasReady {
			t.Fatal("the second Instance was ready before the pass: the row proves nothing")
		}
		recs := holdRecords(rg)
		if len(recs) != 1 {
			t.Fatalf("%d hold records when the second Instance became ready, want 1: the row proves nothing", len(recs))
		}
		if err == nil || !strings.Contains(err.Error(), "injected lift patch failure") {
			t.Fatalf("the pass in which the lift failed returned %v; want the lift's failure", err)
		}
		if after := rg.md("md").Status.LastReconcileTime; !after.Equal(before) {
			t.Errorf("step 10 wrote the status (%v → %v) after a failed lift: the pass did not fail after step 6", before, after)
		}
		if recs[0].Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] != "" {
			t.Error("the hold reads lifted although its patch failed")
		}
		break
	}
	failPatch.Store(false)
	rg.Step()
	if got := rg.instance(second.Name).Status.Phase; got != v1alpha1.InstanceReady {
		t.Errorf("the second Instance is %s after the next pass, want still ready", got)
	}
	if rec := holdRecords(rg)[0]; rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] == "" {
		t.Error("the next pass did not lift the hold")
	}
}
