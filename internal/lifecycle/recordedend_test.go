package lifecycle

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// The rows of HBEP-7's Test plan, "The recorded end, once built" (open question 20). Each names the wrong
// implementation it fails. The forbidden verifications are kept out: no test checks status.ended alone, every one also
// counts what was created, and no edit is made before the end passed where it would not tell a recorded end from a
// spec-only one.

// endedRig makes a rig whose deployment "md" has a past end time from its creation, with nothing live, and runs its
// first pass, which records the end.
func endedRig(t *testing.T, opts ...rigOption) *rig {
	t.Helper()
	rg := newRig(t, opts...)
	md := mdSpec("md")
	past := metav1.NewTime(rigStart.Add(-time.Hour))
	md.Spec.EndTime = &past
	rg.create(md)
	rg.reconcileAll()
	return rg
}

func endedAt(t *testing.T, rg *rig) *v1alpha1.EndRecord {
	t.Helper()
	rec := rg.md("md").Status.Ended
	if rec == nil {
		t.Fatalf("status.ended is not recorded")
	}
	return rec
}

func setEndTime(rg *rig, t time.Time) {
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { e := metav1.NewTime(t); md.Spec.EndTime = &e })
}

func annotateReopen(rg *rig, v string) {
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		if md.Annotations == nil {
			md.Annotations = map[string]string{}
		}
		md.Annotations[v1alpha1.AnnotationReopen] = v
	})
}

// nothingCreated steps for d and fails at the first Step that shows a job, an Allocation or an Instance.
func nothingCreated(t *testing.T, rg *rig, d time.Duration) {
	t.Helper()
	jobs := rg.submissions()
	for end := rg.clock.Now().Add(d); rg.clock.Now().Before(end); {
		startStep(rg, "md", startTick)
		if n := rg.submissions(); n != jobs {
			t.Fatalf("at %s: %d jobs submitted, want %d: an ended deployment submits none", rg.clock.Now().Format(time.TimeOnly), n, jobs)
		}
		if a := rg.allocations("md"); len(a) != 0 {
			t.Fatalf("at %s: Allocation %s, want none for an ended deployment", rg.clock.Now().Format(time.TimeOnly), a[0].Name)
		}
		if in := rg.instances("md"); len(in) != 0 {
			t.Fatalf("at %s: Instance %s, want none for an ended deployment", rg.clock.Now().Format(time.TimeOnly), in[0].Name)
		}
	}
}

// The operator's case of 27 Dec 2026, and the upgrade's: a deployment whose end time has passed and that has nothing
// live gets its record in the controller's first pass, before anything is created. Its end time is then edited to now
// + 2 min: across the two minutes and thirteen passes no job, Allocation or Instance is created, one EndTimeIgnored is
// raised, Progressing reads Ended, and the shared test (which hpcburst can-submit asks) still shuts it down. It fails
// today's end judged from the spec alone, in the controller or in the shared test.
func TestRecordedEndTheOperatorsCase(t *testing.T) {
	rg := endedRig(t)
	rec := endedAt(t, rg)
	if rec.Reason != v1alpha1.EndRecordEndTime || rec.EndTime == nil || !rec.EndTime.Time.Equal(rigStart.Add(-time.Hour)) || !rec.Time.Time.Equal(rigStart) {
		t.Fatalf("status.ended %+v, want reason EndTime, the end time that ended it, recorded at the first pass", rec)
	}
	if n := rg.submissions(); n != 0 {
		t.Fatalf("%d jobs submitted before the record, want none", n)
	}
	setEndTime(rg, rg.clock.Now().Add(2*time.Minute))
	if down, why := deploymentspec.ShutsDown(rg.md("md"), rg.clock.Now()); !down || why != deploymentspec.ReasonEnded {
		t.Errorf("the shared test after the edit: %t, %q; want shut down, ended", down, why)
	}
	nothingCreated(t, rg, 130*time.Second)
	if got := rg.md("md").Status.Ended; got == nil || !got.Time.Equal(&rec.Time) {
		t.Errorf("status.ended %+v after the passes, want the first record kept", got)
	}
	if n := len(rg.rec.Find(eventDegraded, v1alpha1.ReasonEndTimeIgnored)); n != 1 {
		t.Errorf("%d EndTimeIgnored events, want one for the one ignored end time", n)
	}
	if c := rg.condition("md", v1alpha1.ConditionProgressing); c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonEnded {
		t.Errorf("Progressing %s %s, want False Ended", c.Status, c.Reason)
	}
}

// An extension before the end records nothing, and the deployment serves on to the new end. It fails a record written
// at an edit rather than at the end.
func TestRecordedEndAnExtensionBeforeTheEnd(t *testing.T) {
	rg, _ := verifRig(t, nil)
	startUntil(rg, "md", 30*time.Minute, "a ready Instance", func() bool { return rg.readyCount("md") >= 1 })
	setEndTime(rg, rg.clock.Now().Add(30*time.Minute))
	rg.run(10*time.Minute, startTick)
	setEndTime(rg, rg.clock.Now().Add(2*time.Hour))
	rg.run(30*time.Minute, startTick)
	if rec := rg.md("md").Status.Ended; rec != nil {
		t.Fatalf("status.ended %+v, want none: the end time was moved before it passed", rec)
	}
	if n := rg.readyCount("md"); n != 1 {
		t.Errorf("%d ready Instances, want the one serving on to the new end", n)
	}
}

// The record is written first, in its own status write: the write is made to fail once with a conflict, and that pass
// drains nothing; the next pass records it and drains. Then, while the Instance drains, the end time is moved a day
// later: the drain finishes, nothing is created, and under Keep the drained Allocation is released at the recorded
// end's keep-until, not kept to the ignored end time. It fails a record written after the drain starts or only at step
// 10's status write, and a keep-until that reads the ignored spec.endTime.
func TestRecordedEndIsWrittenFirst(t *testing.T) {
	failOnce := true
	rg, first := verifRig(t, nil, withInterceptors(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if md, ok := obj.(*v1alpha1.ModelDeployment); ok && failOnce && md.Status.Ended != nil {
				failOnce = false
				return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.Group, Resource: "modeldeployments"}, md.Name, nil)
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}))
	startUntil(rg, "md", 30*time.Minute, "a ready Instance", func() bool { return rg.readyCount("md") >= 1 })
	allocs := rg.allocations("md")
	if len(allocs) != 1 {
		t.Fatalf("%d Allocations, want the serving one", len(allocs))
	}
	setEndTime(rg, rg.clock.Now())
	// The record's write fails: the pass returns its error and acts on nothing.
	if _, err := rg.r.Reconcile(rg.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}}); err == nil || !apierrors.IsConflict(err) {
		t.Fatalf("the pass whose record failed returned %v, want the conflict", err)
	}
	if failOnce {
		t.Fatal("the record's write was never tried")
	}
	if rec := rg.md("md").Status.Ended; rec != nil {
		t.Fatalf("status.ended %+v after a failed write", rec)
	}
	if in := rg.instance(first.Name); in.Status.Phase != v1alpha1.InstanceReady {
		t.Fatalf("Instance %s is %s after the pass whose record failed, want still ready: nothing acts before the record", first.Name, in.Status.Phase)
	}
	rg.reconcileAll()
	rec := endedAt(t, rg)
	setEndTime(rg, rec.Time.Add(24*time.Hour)) // moved a day later during the drain: ignored
	jobs := rg.submissions()
	startUntil(rg, "md", 3*time.Hour, "the drained Allocation released", func() bool {
		_, ok := rg.allocation(allocs[0].Name)
		return !ok
	})
	if n := rg.submissions(); n != jobs {
		t.Errorf("%d jobs submitted, want %d: the ignored end time created nothing", n, jobs)
	}
	if got := rg.md("md").Status.Ended; got == nil || !got.Time.Equal(&rec.Time) {
		t.Errorf("status.ended %+v, want the record kept", got)
	}
}

// Ended while held: spec.endTime passes while spec.instances is 0, and the end is recorded. Raising instances to 1 and
// moving the end time a day later creates nothing, and the shared test reports ended, not held. It fails a record
// written only when the shutdown's first cause is the end time.
func TestRecordedEndWhileHeld(t *testing.T) {
	rg := newRig(t)
	md := mdSpec("md")
	md.Spec.Instances = 0
	end := metav1.NewTime(rigStart.Add(5 * time.Minute))
	md.Spec.EndTime = &end
	rg.create(md)
	rg.run(6*time.Minute, startTick)
	if rec := endedAt(t, rg); rec.Reason != v1alpha1.EndRecordEndTime {
		t.Fatalf("status.ended %+v, want reason EndTime", rec)
	}
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		md.Spec.Instances = 1
		e := metav1.NewTime(rg.clock.Now().Add(24 * time.Hour))
		md.Spec.EndTime = &e
	})
	if down, why := deploymentspec.ShutsDown(rg.md("md"), rg.clock.Now()); !down || why != deploymentspec.ReasonEnded {
		t.Errorf("the shared test: %t, %q; want shut down, ended", down, why)
	}
	nothingCreated(t, rg, 2*time.Minute)
}

// The named reopen: an annotation with another time does nothing; with the recorded time it is pending at once for
// the shared test (so can-submit sees it), and the next pass clears status.ended, writes status.lastReopen and raises
// one Reopened; with spec.endTime an hour ahead, an Allocation is then created. It fails a reopen by any annotation
// value, and one that ignores the spec after it.
func TestRecordedEndTheNamedReopen(t *testing.T) {
	rg := endedRig(t)
	rec := endedAt(t, rg)
	setEndTime(rg, rg.clock.Now().Add(time.Hour))
	annotateReopen(rg, deploymentspec.FormatRecordedEnd(rec.Time.Add(time.Second)))
	nothingCreated(t, rg, time.Minute)
	if n := len(rg.rec.Find(eventReady, v1alpha1.EventReasonReopened)); n != 0 {
		t.Fatalf("%d Reopened events for an annotation naming another time, want none", n)
	}
	annotateReopen(rg, deploymentspec.FormatRecordedEnd(rec.Time.Time))
	if down, _ := deploymentspec.ShutsDown(rg.md("md"), rg.clock.Now()); down {
		t.Errorf("the shared test with the reopen pending: shut down; want able to submit, as the next pass will be")
	}
	rg.reconcileAll()
	md := rg.md("md")
	if md.Status.Ended != nil || md.Status.LastReopen == nil || !md.Status.LastReopen.Equal(&rec.Time) {
		t.Fatalf("after the reopen: ended %+v, lastReopen %v; want none, and the cleared record's time", md.Status.Ended, md.Status.LastReopen)
	}
	if n := len(rg.rec.Find(eventReady, v1alpha1.EventReasonReopened)); n != 1 {
		t.Errorf("%d Reopened events, want 1", n)
	}
	startUntil(rg, "md", 5*time.Minute, "an Allocation after the reopen", func() bool { return len(rg.allocations("md")) >= 1 })
}

// A reopen with spec.endTime still past: the pass that clears the record records a new end, later than
// status.lastReopen though the fake clock has not moved, and the annotation, unchanged, doesn't clear it again. It fails
// a reopen that loops on its own annotation.
func TestRecordedEndAReopenActsOnce(t *testing.T) {
	rg := endedRig(t)
	rec := endedAt(t, rg)
	annotateReopen(rg, deploymentspec.FormatRecordedEnd(rec.Time.Time))
	rg.reconcileAll() // the clock has not moved since the record
	md := rg.md("md")
	if md.Status.Ended == nil || md.Status.LastReopen == nil || !md.Status.Ended.Time.After(md.Status.LastReopen.Time) {
		t.Fatalf("after a reopen with the end time still past: ended %+v, lastReopen %v; want a new end later than the reopen", md.Status.Ended, md.Status.LastReopen)
	}
	again := md.Status.Ended.Time
	rg.reconcileAll()
	rg.reconcileAll()
	if got := rg.md("md").Status.Ended; got == nil || !got.Time.Equal(&again) {
		t.Errorf("status.ended %+v, want the new end kept: the annotation names the cleared one", got)
	}
	if n := len(rg.rec.Find(eventReady, v1alpha1.EventReasonReopened)); n != 1 {
		t.Errorf("%d Reopened events, want 1", n)
	}
	if n := rg.submissions(); n != 0 {
		t.Errorf("%d jobs submitted, want none", n)
	}
}

// A window's end is final: a record with reason ServingWindow stays when the annotation names it, a ReopenRefused is
// raised once, nothing is created, and Progressing reads WindowEnded. It fails a window's end that a reopen clears.
func TestRecordedEndAWindowsEndIsFinal(t *testing.T) {
	rg := endedRig(t)
	md := rg.md("md")
	md.Status.Ended.Reason = v1alpha1.EndRecordServingWindow
	if err := rg.c.Status().Update(rg.ctx, md); err != nil {
		t.Fatal(err)
	}
	at := deploymentspec.FormatRecordedEnd(md.Status.Ended.Time.Time)
	setEndTime(rg, rg.clock.Now().Add(time.Hour))
	annotateReopen(rg, at)
	if down, _ := deploymentspec.ShutsDown(rg.md("md"), rg.clock.Now()); !down {
		t.Errorf("the shared test: a window's end with the annotation naming it is not shut down")
	}
	nothingCreated(t, rg, time.Minute)
	if got := rg.md("md").Status.Ended; got == nil || got.Reason != v1alpha1.EndRecordServingWindow {
		t.Errorf("status.ended %+v, want the window's end kept", got)
	}
	if n := len(rg.rec.Find(eventDegraded, v1alpha1.ReasonReopenRefused)); n != 1 {
		t.Errorf("%d ReopenRefused events, want 1", n)
	}
	if c := rg.condition("md", v1alpha1.ConditionProgressing); c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonWindowEnded {
		t.Errorf("Progressing %s %s, want False WindowEnded", c.Status, c.Reason)
	}
}

// An End Operation honours the record: its effect holds while the end is recorded, whatever spec.endTime says, so an
// end time moved later during its drain doesn't stop it; with no record, the effect is the end time's alone.
func TestRecordedEndHoldsAnEndsEffect(t *testing.T) {
	now := time.Date(2026, 12, 27, 15, 0, 0, 0, time.UTC)
	p := &pass{now: now}
	op := &v1alpha1.Operation{Spec: v1alpha1.OperationSpec{Action: v1alpha1.OperationActionEnd}}
	later := metav1.NewTime(now.Add(24 * time.Hour))
	md := &v1alpha1.ModelDeployment{Spec: v1alpha1.ModelDeploymentSpec{EndTime: &later}}
	if p.specEffectHolds(op, md) {
		t.Errorf("an End with the end time a day ahead and no record: the effect holds")
	}
	md.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(now.Add(-time.Minute)), Reason: v1alpha1.EndRecordEndTime}
	if !p.specEffectHolds(op, md) {
		t.Errorf("an End with the end recorded and the end time moved a day later: the effect does not hold")
	}
}
