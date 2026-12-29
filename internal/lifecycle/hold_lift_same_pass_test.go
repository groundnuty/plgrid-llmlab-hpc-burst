package lifecycle

// A hold lifts when an Instance of its ID becomes ready, even in the pass that wrote it (#834's checklist, finding 4 of
// #888's first review). HBEP-7, The crash-loop hold: a hold "lifts by itself when an Instance of that ID becomes ready"
// (What lifts it: "an Instance of the held ID becoming ready"). Lifts are judged at step 2 only, from Instances that are
// ready then, so a sibling that becomes ready in step 6 after another Instance of its ID failed its first start, and is
// drained before the next pass's step 2 (as surplus in step 7, or as a hedge's loser), is never seen ready there.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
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
	// Step 6, the second Instance: it becomes ready.
	if err := p.becomeReady(i2, a2); err != nil {
		t.Fatal(err)
	}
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
