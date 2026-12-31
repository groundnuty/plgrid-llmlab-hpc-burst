package lifecycle

// The joined mark honoured by every reader that ties an Instance to its Allocation (HBEP-259, phase 1, The joined mark:
// "An Allocation found with no share record, or with another UID, is read as gone for that Instance, never as
// unshared"; #259 comment 8248992477, D2's acceptance item). Each row has an Instance, z0, that joined an earlier
// Allocation named alloc-a (its mark names that one's UID), and an Allocation of the same name it didn't join: alloc-a
// as it exists now, created by md-x with a share record, on which md-z's z1 is confirmed. A reader that binds by name
// takes z0 for an Instance on today's alloc-a, or today's alloc-a for z0's; every row asserts that it doesn't, on the
// one reader it names, so a mutant that makes that reader bind by name fails that row. Records are literal JSON
// (apsClaimJSON); nothing expected comes from the code under test.

import (
	"context"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// bnObjs is the fixture: md-x created alloc-a (Running, shareable, its record x1's and z1's confirmed claims); md-z's z1
// joined it; md-z's z0 joined an earlier alloc-a, whose UID is old, and which is gone. z0 was created first.
type bnObjs struct {
	mdx, mdz   *v1alpha1.ModelDeployment
	a          *v1alpha1.Allocation
	x1, z1, z0 *v1alpha1.Instance
	old        types.UID
	extra      []client.Object
}

func bnObjects(z0Phase v1alpha1.InstancePhase) *bnObjs {
	o := &bnObjs{mdx: shMD("md-x"), mdz: shMD("md-z"), old: newUID()}
	o.x1 = shInst("x1", o.mdx, "alloc-a", v1alpha1.InstanceReady)
	o.z1 = shInst("z1", o.mdz, "alloc-a", v1alpha1.InstancePending)
	o.z0 = shInst("z0", o.mdz, "alloc-a", z0Phase)
	o.z0.CreationTimestamp = metav1.NewTime(shT0.Add(-3 * time.Hour))
	o.a = shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
	o.a.Annotations[apsShareable] = "true"
	o.a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(o.x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", string(o.z1.UID)) + `]`
	o.z1.Annotations = map[string]string{apsJoined: string(o.a.UID)}
	o.z0.Annotations = map[string]string{apsJoined: string(o.old)}
	return o
}

// ready makes an Instance ready since at.
func bnReady(in *v1alpha1.Instance, at time.Time) {
	t := metav1.NewTime(at)
	in.Status.Phase, in.Status.ReadyTime = v1alpha1.InstanceReady, &t
}

func (o *bnObjs) fix(t *testing.T) *shFix {
	t.Helper()
	objs := []client.Object{o.mdx, o.mdz, o.a, o.x1, o.z1, o.z0}
	f := newShFix(t, nil, append(objs, o.extra...)...)
	f.r.Config.sharing = true
	return f
}

func bnNames(ins []*v1alpha1.Instance) []string {
	var out []string
	for _, in := range ins {
		out = append(out, in.Name)
	}
	slices.Sort(out)
	return out
}

// bnScaleOp is an Executing Scale to one Instance whose committed targets are ts.
func bnScaleOp(ts ...v1alpha1.CommittedTarget) *v1alpha1.Operation {
	op := &v1alpha1.Operation{ObjectMeta: metav1.ObjectMeta{Name: "op-1", Namespace: rigNS}}
	op.Spec.Action, op.Spec.Scale = v1alpha1.OperationActionScale, &v1alpha1.ScaleParameters{Instances: 1}
	op.Status.Phase, op.Status.Committed = v1alpha1.OperationPhaseExecuting, ts
	return op
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoined: one row per reader of md-z's pass, the Backend and the views.
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoined(t *testing.T) {
	ctx := context.Background()
	t.Run("the pass's Allocation of an Instance (allocOf, hedge.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstancePending)
		p := o.fix(t).pass("md-z", shT0)
		if a := p.allocOf(ownInst(t, p, "z0")); a != nil {
			t.Errorf("z0's Allocation is %s (UID %s); z0 joined UID %s, which is gone", a.Name, a.UID, o.old)
		}
		if a := p.allocOf(ownInst(t, p, "z1")); a == nil || a.UID != o.a.UID {
			t.Errorf("z1's Allocation is %v, want alloc-a %s, the one it joined", a, o.a.UID)
		}
	})
	t.Run("the live Instances on an Allocation (liveOn, reconcile.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		p := o.fix(t).pass("md-z", shT0)
		if got := bnNames(p.liveOn("alloc-a")); !slices.Equal(got, []string{"z1"}) {
			t.Errorf("md-z's live Instances on alloc-a are %v, want [z1]: z0 lives on the alloc-a it joined, which is gone", got)
		}
	})
	t.Run("every Instance on an Allocation (instsOn, shares.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceEnded)
		p := o.fix(t).pass("md-z", shT0)
		if got := bnNames(p.instsOn("alloc-a")); !slices.Equal(got, []string{"x1", "z1"}) {
			t.Errorf("the Instances on alloc-a are %v, want [x1 z1]", got)
		}
	})
	t.Run("never back (neverBack, shares.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		o.z0.Status = psEndedFailed(shT0.Add(-time.Hour))
		o.z0.Annotations[shEndedAlone] = "alloc-a" // it ended alone on the alloc-a it joined
		p := o.fix(t).pass("md-z", shT0)
		if p.neverBack(p.allocNamed("alloc-a")) {
			t.Errorf("md-z may never place on today's alloc-a: z0 ended alone on the earlier one of that name")
		}
	})
	t.Run("a kept mark superseded by a retry (keptMarkSuperseded, keep.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		p := o.fix(t).pass("md-z", shT0)
		if p.keptMarkSuperseded(p.allocNamed("alloc-a"), keptMark{}) {
			t.Errorf("a kept mark on alloc-a reads superseded by z0's ready, but z0 is on the alloc-a it joined")
		}
	})
	t.Run("an Operation's target on an Allocation (opTargets, retention.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		p := o.fix(t).pass("md-z", shT0)
		p.ops = []*v1alpha1.Operation{bnScaleOp(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindInstance, UID: o.z0.UID, Name: "z0"})}
		if p.opTargets(p.allocNamed("alloc-a")) {
			t.Errorf("an Operation targeting z0 reads as targeting today's alloc-a")
		}
	})
	t.Run("the first Instance on an Allocation (firstOnAllocation, verify.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceEnded)
		p := o.fix(t).pass("md-z", shT0)
		if !p.firstOnAllocation(ownInst(t, p, "z1")) {
			t.Errorf("z1 is not the first on alloc-a: z0, created earlier, is on the alloc-a it joined, another Allocation")
		}
	})
	t.Run("start-to-ready measured against an Allocation's start (measuredStartToReady, status.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		p := o.fix(t).pass("md-z", shT0)
		p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
		for _, m := range p.measuredStartToReady() {
			if m.Instance == "z0" {
				t.Errorf("z0's start-to-ready %s is measured from today's alloc-a's start", m.Duration)
			}
		}
	})
	t.Run("the failure that released an Allocation (failureOn, opexec.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		o.z0.Status = psEndedFailed(shT0.Add(-time.Hour))
		p := o.fix(t).pass("md-z", shT0)
		if reason, name, ok := p.failureOn("alloc-a", o.a.UID); ok {
			t.Errorf("failureOn(alloc-a) names %s's %s: z0 failed on the alloc-a it joined", name, reason)
		}
	})
	t.Run("the failure that released an Allocation now gone (failureOn, opexec.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		o.z0.Status = psEndedFailed(shT0.Add(-time.Hour))
		f := newShFix(t, nil, o.mdx, o.mdz, o.x1, o.z1, o.z0) // today's alloc-a is gone too
		f.r.Config.sharing = true
		p := f.pass("md-z", shT0)
		if reason, name, ok := p.failureOn("alloc-a", o.a.UID); ok {
			t.Errorf("failureOn(alloc-a, %s) names %s's %s once alloc-a is gone: z0 failed on the earlier alloc-a, %s", o.a.UID, name, reason, o.old)
		}
	})
	t.Run("an Operation's act on an Instance (actOnTarget, opexec.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstancePending)
		f := o.fix(t)
		p := f.pass("md-z", shT0)
		op := bnScaleOp(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindInstance, UID: o.z0.UID, Name: "z0", Effect: v1alpha1.PlanEffectCancelPending})
		if err := p.actOnTarget(op, op.Status.Committed[0]); err != nil {
			t.Fatal(err)
		}
		// Today's alloc-a's job has started; z0's job never did, so the CancelPending act ends it.
		if got := f.inst("z0"); got.Status.Phase != v1alpha1.InstanceEnded || got.Status.EndReason != v1alpha1.ReasonDrained {
			t.Errorf("z0 is %q (%q) after the act; want it ended Drained: the started job is today's alloc-a's, not z0's", got.Status.Phase, got.Status.EndReason)
		}
	})
	t.Run("an Instance target's final failure (finalFailure, opreport.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstancePending)
		p := o.fix(t).pass("md-z", shT0)
		op := bnScaleOp(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindInstance, UID: o.z0.UID, Name: "z0", Effect: v1alpha1.PlanEffectCancelPending})
		reason, _, _, err := p.finalFailure(op, op.Status.Committed[0], nil, true)
		if err != nil || reason != "" {
			t.Errorf("z0's outcome fails %q (%v); want none: the job that started is today's alloc-a's", reason, err)
		}
	})
	t.Run("an Allocation target's final failure for a last ready Instance on it (finalFailure, opreport.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		p := o.fix(t).pass("md-z", shT0)
		op := bnScaleOp(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindAllocation, UID: o.a.UID, Name: "alloc-a", Effect: v1alpha1.PlanEffectReleaseStarted},
			v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindInstance, UID: o.z0.UID, Name: "z0", Effect: v1alpha1.PlanEffectCancelPending})
		reason, _, _, err := p.finalFailure(op, op.Status.Committed[0], nil, true)
		if err != nil || reason != "" {
			t.Errorf("alloc-a's outcome fails %q (%v); want none: z0, the last ready target, is not on it", reason, err)
		}
	})
	t.Run("the serving window's latest end (windowLatestEnd, servingwindow.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		le := metav1.NewTime(shT0.Add(20 * time.Hour))
		o.z0.Status.LeaseEnd = &le
		p := o.fix(t).pass("md-z", shT0)
		if end, ok := p.windowLatestEnd(); !ok || !end.Equal(le.Time) {
			t.Errorf("the latest end is %v (%v), want z0's lease end %v, not today's alloc-a's hard end %v", end, ok, le.Time, o.a.Status.AtProvider.HardEnd.Time)
		}
	})
	t.Run("a shared Instance's gate key (keyShare, shareverify.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		// Today's alloc-a holds a claim of md-z named z0 (unconfirmed): not z0's, which joined the earlier alloc-a.
		o.a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(o.x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", string(o.z1.UID)) +
			`,` + apsClaimJSON("md-z", "z0", "24Gi", "") + `]`
		p := o.fix(t).pass("md-z", shT0)
		var key v1alpha1.ReferenceKey
		if _, err := p.keyShare(ownInst(t, p, "z0"), &key); err != nil {
			t.Fatal(err)
		}
		if key.Share != nil || key.CoTenancy != nil {
			t.Errorf("z0's gate key carries share %v and co-tenancy %v from today's alloc-a's record", key.Share, key.CoTenancy)
		}
	})
	t.Run("a replacement that serves (replacementStillServes, fairshare_pass.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		o.z0.Annotations[v1alpha1.AnnotationPredecessor] = "z1"
		p := o.fix(t).pass("md-z", shT0)
		if p.replacementStillServes(ownInst(t, p, "z1"), nil) {
			t.Errorf("z1's replacement z0 serves by today's alloc-a's Running job; z0 is on the alloc-a it joined")
		}
	})
	t.Run("a hedge winner's Allocation read again (allocationStillServes, hedge.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		p := o.fix(t).pass("md-z", shT0)
		if ok, err := p.allocationStillServes(ownInst(t, p, "z0")); err != nil || ok {
			t.Errorf("z0's Allocation still serves (%v, %v): the one that runs is today's alloc-a", ok, err)
		}
	})
	t.Run("a primary's replacement time (replacements, handover.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		bnReady(o.z0, shT0.Add(-30*time.Minute))
		le := metav1.NewTime(shT0.Add(40 * time.Hour))
		o.z0.Status.LeaseEnd = &le
		o.z1.Status.Phase = v1alpha1.InstanceEnded // still read: its mark makes today's alloc-a the pass's
		p := o.fix(t).pass("md-z", shT0)
		p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
		if err := p.replacements(); err != nil {
			t.Fatal(err)
		}
		if !p.next.IsZero() {
			t.Errorf("a pass is planned at %v for z0's replacement, from today's alloc-a's start; z0's own Allocation is gone", p.next)
		}
	})
	t.Run("a replacement's job start, by the drain start (replacements, handover.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstancePending)
		o.z0.Annotations[v1alpha1.AnnotationPredecessor] = "zp"
		o.z1.Status.Phase = v1alpha1.InstanceEnded // still read: its mark makes today's alloc-a the pass's
		zp := shInst("zp", o.mdz, "alloc-p", v1alpha1.InstanceReady)
		bnReady(zp, shT0.Add(-20*time.Hour))
		le := metav1.NewTime(shT0.Add(30 * time.Minute)) // its drain start has come: z0's job must have started by now
		zp.Status.LeaseEnd = &le
		o.extra = []client.Object{zp, shAlloc("alloc-p", "md-z", v1alpha1.AllocationRunning, "")}
		p := o.fix(t).pass("md-z", shT0)
		p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
		if err := p.replacements(); err != nil {
			t.Fatal(err)
		}
		late := false
		for _, d := range p.degraded {
			late = late || d.reason == v1alpha1.ReasonReplacementLate
		}
		if !late {
			t.Errorf("zp's replacement z0 reads as started by today's alloc-a's job; z0's own job never started, so it is late (degraded: %+v)", p.degraded)
		}
	})
	t.Run("the Instances on a group Allocation (instancesOn, placeshare.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		p := o.fix(t).pass("md-z", shT0)
		on, err := p.instancesOn([]*v1alpha1.Allocation{p.allocNamed("alloc-a")})
		if err != nil {
			t.Fatal(err)
		}
		if got := bnNames(on["alloc-a"]); !slices.Equal(got, []string{"x1", "z1"}) {
			t.Errorf("the Instances on alloc-a are %v, want [x1 z1]", got)
		}
	})
	t.Run("another deployment's Instances on a shared Allocation (loadShares, shares.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		o.z1.Status.Phase = v1alpha1.InstanceEnded
		p := o.fix(t).pass("md-x", shT0)
		if sv := p.shares["alloc-a"]; sv == nil || slices.Contains(bnNames(sv.others), "z0") {
			t.Fatalf("md-x's view of alloc-a's other Instances: %v; z0 is on the alloc-a it joined", sv)
		}
		held, err := p.shareHeld(p.allocNamed("alloc-a"), o.x1.UID)
		if err != nil || held {
			t.Errorf("alloc-a's release is held (%v, %v): z1 has ended, and z0 lives on the alloc-a it joined", held, err)
		}
	})
	t.Run("an Allocation's events to its deployments (allocationToDeployments, manager.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		mdq := shMD("md-q")
		q0 := shInst("q0", mdq, "alloc-a", v1alpha1.InstanceReady)
		q0.Annotations = map[string]string{apsJoined: string(o.old)}
		o.extra = []client.Object{mdq, q0}
		f := o.fix(t)
		var got []string
		for _, r := range allocationToDeployments(f.c)(ctx, f.alloc("alloc-a")) {
			got = append(got, r.Name)
		}
		if !slices.Equal(got, []string{"md-x", "md-z"}) {
			t.Errorf("alloc-a's events map to %v, want [md-x md-z]: md-q's q0 is on the alloc-a it joined", got)
		}
	})
	t.Run("the Instance a report's key belongs to (instanceByUID, backend.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		f := o.fix(t)
		c := agentapi.Caller{Namespace: rigNS, Allocation: "alloc-a", AllocationUID: string(o.a.UID)}
		if in, err := f.r.Backend.instanceByUID(ctx, c, string(o.z0.UID)); err != nil || in != nil {
			t.Errorf("today's alloc-a's agent may store a key for %v (%v); z0 runs on the alloc-a it joined", in, err)
		}
	})
	t.Run("the Instance an agent runs (runningOn, desired.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		agent := "ab" + "cdef0123456789abcdef0123456789"
		x0 := shInst("x0", o.mdx, "alloc-a", v1alpha1.InstanceStarting)
		x0.Annotations = map[string]string{apsJoined: string(o.old)}
		st := metav1.NewTime(shT0.Add(-time.Hour))
		x0.Status.Agent, x0.Status.StartInstructionTime = &v1alpha1.AgentRegistration{AgentInstanceID: agent}, &st
		o.extra = []client.Object{x0}
		f := o.fix(t)
		if in, err := f.r.Backend.runningOn(ctx, f.alloc("alloc-a"), agent); err != nil || in != nil {
			t.Errorf("today's alloc-a's agent is told to run %v (%v); x0 was instructed on the alloc-a it joined", in, err)
		}
	})
	t.Run("an Instance's Allocation in the metrics (live, metrics.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		f := o.fix(t)
		c := &instanceCollector{cache: f.c, backend: f.r.Backend, clock: f.r.Clock, started: func() time.Time { return shT0 }}
		entries, err := c.live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.name == "z0" && e.allocUID != "" {
				t.Errorf("z0's series read the reports of Allocation %s, today's alloc-a; z0 joined %s", e.allocUID, o.old)
			}
		}
	})
	t.Run("a deployment's selection (selectionOfView, select.go)", func(t *testing.T) {
		o := bnObjects(v1alpha1.InstanceReady)
		v := deploymentView{key: rigNS + "/md-z", insts: []*v1alpha1.Instance{o.z0}, allocs: map[string]*v1alpha1.Allocation{"alloc-a": o.a}}
		if a := selectionOfView(o.mdz, v).allocOf(o.z0); a != nil {
			t.Errorf("the selection reads z0's Allocation as %s (%s)", a.Name, a.UID)
		}
	})
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheFairShareStep: the fair-share cap's step (fairShareStep), over
// the cap by one, with a joined Instance z0 whose mark names an earlier Allocation of the name it gives, and the
// Allocation of that name now another, with a share record (fairshare.go's three readers).
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheFairShareStep(t *testing.T) {
	shared := func(a *v1alpha1.Allocation) { a.Annotations[shKey] = `[]` }
	// keptWarm keeps step 1 off an Allocation, so a row reaches step 2 whatever step 1 reads of it.
	keptWarm := func(a *v1alpha1.Allocation) { a.Annotations[v1alpha1.AnnotationKeptWarm] = "Operation ns/op-1" }
	joined := func(in *v1alpha1.Instance, uid string) { in.Annotations[apsJoined] = uid }
	t.Run("an empty Allocation of a deployment that releases for fair share (step 1)", func(t *testing.T) {
		f := newFsFix()
		f.md("a", true, v1alpha1.RetentionKeep)
		shared(f.alloc("a-empty", "a", 1, fsNow.Add(-2*time.Hour)))
		f.md("z", false, v1alpha1.RetentionKeep)
		joined(f.inst("z0", "z", "a-empty", v1alpha1.InstanceReady, "", fsNow.Add(72*time.Hour)), "uid-earlier")
		f.fill(8) // 1 + 8 = 9
		if s := f.step(); s.kind != fsRelease || s.alloc == nil || s.alloc.Name != "a-empty" {
			t.Errorf("step %v on %v, want the release of a-empty: z0 lives on the a-empty it joined, which is gone", s.kind, s.alloc)
		}
	})
	t.Run("a ready replacement (step 2)", func(t *testing.T) {
		f := newFsFix()
		f.md("b", true, v1alpha1.RetentionKeep)
		f.alloc("a-p", "b", 1, time.Time{})
		f.inst("p", "b", "a-p", v1alpha1.InstanceReady, "", fsNow.Add(10*time.Hour+2*time.Hour+10*time.Minute))
		r := f.alloc("a-p-r", "b", 1, time.Time{})
		shared(r)
		keptWarm(r)
		joined(f.inst("p-r", "b", "a-p-r", v1alpha1.InstanceReady, "p", fsNow.Add(72*time.Hour)), "uid-earlier")
		f.fill(7) // 2 + 7 = 9
		if s := f.step(); s.kind == fsHandover {
			t.Errorf("step 2 hands p over early to p-r, which serves on the a-p-r it joined, gone; want no step")
		}
	})
	t.Run("the primary's own Allocation (step 2)", func(t *testing.T) {
		f := newFsFix()
		f.md("b", true, v1alpha1.RetentionKeep)
		ap := f.alloc("a-p", "b", 1, time.Time{})
		shared(ap)
		keptWarm(ap)
		joined(f.inst("p", "b", "a-p", v1alpha1.InstanceReady, "", fsNow.Add(10*time.Hour+2*time.Hour+10*time.Minute)), "uid-earlier")
		f.alloc("a-p-r", "b", 1, time.Time{})
		f.inst("p-r", "b", "a-p-r", v1alpha1.InstanceReady, "p", fsNow.Add(72*time.Hour))
		f.fill(7)
		if s := f.step(); s.kind == fsHandover {
			t.Errorf("step 2 hands p over early from a-p, which p didn't join; want no step on it")
		}
	})
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheExtraUnits: the units an extra leaves room for (extraUnits) read
// each Instance's Allocation by name from its deployment's view (extra_units.go's two readers). md-a's Instances carry a
// joined mark naming an earlier Allocation of their Allocation's name, so the Allocation of that name in the view is not
// theirs.
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheExtraUnits(t *testing.T) {
	has := func(units []extraUnit, uid types.UID, role unitRole) bool {
		for _, u := range units {
			if u.uid == uid && u.role == role {
				return true
			}
		}
		return false
	}
	t.Run("a chosen primary's Allocation (addMember)", func(t *testing.T) {
		f := &unitFx{}
		f.md("md-a", nil)
		f.md("md-b", nil)
		f.inst("md-a", "p", provA, "uid-p", hoT(8, 0, 10), v1alpha1.InstanceReady, map[string]string{apsJoined: "auid-earlier"})
		f.alloc("md-a", "p", provA, true) // alloc-p, Running: not the one p joined
		units := unitsOf(t, f, provA, rigNS+"/md-b")
		if !has(units, "uid-p", roleOwn) {
			t.Errorf("units %+v: p is read as on alloc-p, whose job runs; p joined another alloc-p, gone, so it counts as in flight", units)
		}
	})
	t.Run("a replacement hedge's representative (replacementHedgeMembers)", func(t *testing.T) {
		old := countEachMember
		countEachMember = false
		t.Cleanup(func() { countEachMember = old })
		f := &unitFx{}
		f.md("md-a", nil)
		f.md("md-b", nil)
		f.inst("md-a", "p", provA, "uid-p", hoT(8, 0, 10), v1alpha1.InstanceReady, nil)
		f.alloc("md-a", "p", provA, true)
		f.inst("md-a", "r2", provA, "uid-r2", hoT(8, 20, 0), v1alpha1.InstancePending, map[string]string{v1alpha1.AnnotationPredecessor: "p"})
		f.alloc("md-a", "r2", provA, false)
		f.inst("md-a", "r1", provA, "uid-r1", hoT(8, 30, 0), v1alpha1.InstancePending,
			map[string]string{v1alpha1.AnnotationPredecessor: "p", v1alpha1.AnnotationHedgeGroup: "r2", apsJoined: "auid-earlier"})
		f.alloc("md-a", "r1", provA, true) // alloc-r1's job runs, but r1 joined another alloc-r1, gone
		units := unitsOf(t, f, provA, rigNS+"/md-b")
		if has(units, "uid-r1", roleHandover) || !has(units, "uid-r2", roleHandover) {
			t.Errorf("units %+v: the hedge's representative is r1, as if alloc-r1's running job were r1's; want r2, the older of two unstarted members", units)
		}
	})
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheReservedSlots: the reserved slots (reservedAndReadsOn,
// slots_reserved.go) read a serving primary's Allocation by name: p carries a joined mark naming an earlier Allocation
// of its Allocation's name, so the Running Allocation of that name is not p's, and p reserves no replacement slot by it.
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheReservedSlots(t *testing.T) {
	f := &unitFx{}
	f.md("md-a", nil)
	f.inst("md-a", "p", provA, "uid-p", hoT(8, 0, 10), v1alpha1.InstanceReady, map[string]string{apsJoined: "auid-earlier"})
	f.alloc("md-a", "p", provA, true) // alloc-p, Running: not the one p joined
	r := f.reader(t)
	var al v1alpha1.AllocationList
	if err := r.List(context.Background(), &al); err != nil {
		t.Fatal(err)
	}
	allocs := map[string]*v1alpha1.Allocation{}
	for i := range al.Items {
		allocs[al.Items[i].Namespace+"/"+al.Items[i].Name] = &al.Items[i]
	}
	reserved, _, err := reservedAndReadsOn(context.Background(), r, provA, unitProfile, allocs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range reserved {
		if s.uid == "uid-p" && s.kind == slotForReplacement {
			t.Errorf("p reserves a replacement slot by alloc-p's running job; p joined another alloc-p, gone: %+v", s)
		}
	}
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheShutdownPlan: an End's plan (planBuilder.shutdown,
// opplan_shutdown.go) takes each Instance with the Allocation it is on, and plans each Allocation it takes no Instance
// on by its own retention. md-z's own alloc-a, empty, releases when idle for 30 min, so keeping it until then needs
// approval; md-z's z0 names alloc-a but joined an earlier Allocation of that name, so the plan takes nothing on today's
// alloc-a through z0.
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheShutdownPlan(t *testing.T) {
	mdz := shMD("md-z")
	a := shAlloc("alloc-a", "md-z", v1alpha1.AllocationRunning, "")
	limit := v1alpha1.Duration("30m")
	a.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionReleaseWhenIdle, IdleLimit: &limit}
	z0 := shInst("z0", mdz, "alloc-a", v1alpha1.InstancePending)
	z0.Annotations = map[string]string{apsJoined: string(newUID())}
	f := newShFix(t, nil, mdz, a, z0)
	f.r.Config.sharing = true
	p := f.pass("md-z", shT0)
	op := &v1alpha1.Operation{ObjectMeta: metav1.ObjectMeta{Name: "op-end", Namespace: rigNS}}
	op.Spec.Action = v1alpha1.OperationActionEnd
	b := &planBuilder{p: p, req: planRequest{op: op, at: shT0}}
	b.shutdown(shutdownPlan{endsNow: true})
	var got *v1alpha1.PlanTarget
	for i := range b.targets {
		if b.targets[i].Kind == v1alpha1.TargetKindAllocation && b.targets[i].Name == "alloc-a" {
			got = &b.targets[i]
		}
	}
	if got == nil || got.Effect != v1alpha1.PlanEffectKeep || !got.NeedsApproval {
		t.Errorf("alloc-a's target is %+v; want Keep needing approval: the plan takes no Instance on it, z0 being on the Allocation it joined", got)
	}
}

// TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheOverlapCheck: the no-overlap check (decideOverlap,
// nooverlap.go) on a Provider whose one submit slot the primary's job holds, so its replacement can't go beside it. An
// Instance whose joined mark names an earlier Allocation of the primary's Allocation's name is not on it: as a primary
// it has no Allocation here and is judged beside, never blocked by the slot of an Allocation it isn't on; and as the
// primary's replacement it holds no slot of that name, so the primary is still blocked.
func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheOverlapCheck(t *testing.T) {
	setup := func(t *testing.T) (*rig, *v1alpha1.Instance) {
		// One submit slot and no GPU cap: only the slot can keep the replacement from going beside.
		opts := qosOpts([]v1alpha1.QOSProfile{{Name: "example-now", MaxSubmitPerUser: i32(1)}}, "", "example-now")
		rg := noOverlapRig(t, append(opts, withBatchConfig(func(c *pfake.Config) { c.MaxSubmitPerUser = 1 }))...)
		p0 := noOverlapStart(rg)
		p := rg.passOf(hoMD)
		if ov, err := p.decideOverlap(ownInst(t, p, p0.Name)); err != nil || ov.beside {
			t.Fatalf("the control: the primary's replacement fits beside it (%+v, %v); want it blocked by the one slot", ov, err)
		}
		return rg, p0
	}
	ready := v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceReady}
	t.Run("a joined primary named for the Allocation (the Instance's Allocation)", func(t *testing.T) {
		rg, p0 := setup(t)
		psHandInstance(rg, "z0", hoMD, p0.Spec.AllocationRef.Name, map[string]string{apsJoined: "uid-earlier"}, ready)
		p := rg.passOf(hoMD)
		if ov, err := p.decideOverlap(ownInst(t, p, "z0")); err != nil || !ov.beside || ov.blocked {
			t.Errorf("z0's check is %+v (%v); want beside: z0 is not on %s, whose job holds the slot", ov, err, p0.Spec.AllocationRef.Name)
		}
	})
	t.Run("a joined replacement named for the primary's Allocation (the replacement's slot)", func(t *testing.T) {
		rg, p0 := setup(t)
		psHandInstance(rg, "z0", hoMD, p0.Spec.AllocationRef.Name,
			map[string]string{apsJoined: "uid-earlier", v1alpha1.AnnotationPredecessor: p0.Name}, v1alpha1.InstanceStatus{Phase: v1alpha1.InstancePending})
		p := rg.passOf(hoMD)
		if ov, err := p.decideOverlap(ownInst(t, p, p0.Name)); err != nil || ov.beside {
			t.Errorf("the primary's check is %+v (%v); want it still blocked: its replacement z0 holds no slot of %s", ov, err, p0.Spec.AllocationRef.Name)
		}
	})
}
