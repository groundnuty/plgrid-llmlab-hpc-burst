package lifecycle

// Release when nothing can use it (HBEP-7, Retention, Release when nothing can use it; open question 18; #841, #834),
// its Test plan row. The rig's profile has the default drain window, 2 h 10 min; the rows record a measured
// start-to-ready time of 45 min, so warm placement's threshold, twice that plus the drain window, is 3 h 40 min, a
// literal here, never computed by the code under test. Every case but the first sets releaseWhenUnusable. Each reads
// what the controller did to the Allocation: whether it still exists, whether it was deleted, and the release cause
// the store held at the delete (causeLog).

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// unusableCauseLit is the release cause HBEP-7 gives, written out here.
const unusableCauseLit = "no Instance of its deployment can use it before its hard end"

type unRig struct {
	*rig
	log *causeLog
}

// newUnRig is the rig with a cause log and the jobs' time limit maxTime, and the deployment "md" under Keep, with
// releaseWhenUnusable when optIn; edit changes it before it is created. Nothing is created yet.
func newUnRig(t *testing.T, maxTime time.Duration, opts ...rigOption) *unRig {
	log := newCauseLog()
	rg := newRig(t, append([]rigOption{withMaxTime(maxTime), withInterceptors(log.funcs())}, opts...)...)
	return &unRig{rig: rg, log: log}
}

func unMD(optIn bool, edit func(*v1alpha1.ModelDeployment)) *v1alpha1.ModelDeployment {
	md := mdSpec("md")
	md.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep, ReleaseWhenUnusable: optIn}
	if edit != nil {
		edit(md)
	}
	return md
}

// setUnusable sets or clears releaseWhenUnusable on the live deployment.
func (u *unRig) setUnusable(on bool) {
	u.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		if md.Spec.RetentionPolicy == nil {
			md.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep}
		}
		md.Spec.RetentionPolicy.ReleaseWhenUnusable = on
	})
}

// seedStartToReady records d as the class's last measured start-to-ready time, measured now: a later measurement of
// an earlier Instance does not replace it (writeStatus keeps the newest).
func (u *unRig) seedStartToReady(d time.Duration) {
	u.t.Helper()
	md := u.md("md")
	md.Status.StartToReady = []v1alpha1.ClassStartToReady{{
		AcceleratorClass: v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch},
		Duration:         v1alpha1.Duration(d.String()), Instance: "measured-earlier", MeasuredTime: metav1.NewTime(u.clock.Now()),
	}}
	if err := u.c.Status().Update(u.ctx, md); err != nil {
		u.t.Fatal(err)
	}
}

// startPrimary creates md and steps until its primary is ready; it returns the primary and its Allocation.
func (u *unRig) startPrimary(md *v1alpha1.ModelDeployment) (inst, alloc string) {
	u.t.Helper()
	u.create(md)
	startUntil(u.rig, "md", 5*time.Minute, "the primary ready", func() bool { return u.readyCount("md") == 1 })
	in := u.liveInstances("md")[0]
	return in.Name, in.Spec.AllocationRef.Name
}

// hardEnd is the Allocation's hard end, as the Provider reported it.
func (u *unRig) hardEnd(alloc string) time.Time {
	u.t.Helper()
	a, ok := u.allocation(alloc)
	if !ok || a.Status.AtProvider.HardEnd == nil {
		u.t.Fatalf("Allocation %s has no hard end (found %v)", alloc, ok)
	}
	return a.Status.AtProvider.HardEnd.Time
}

// stepToLease steps, coarse at most, to the moment the Allocation has exactly left of its lease.
func (u *unRig) stepToLease(alloc string, left, coarse time.Duration) {
	u.t.Helper()
	hoStepTo(u.rig, u.hardEnd(alloc).Add(-left), coarse, nil)
}

// kept fails unless the Allocation exists and no delete of it was made.
func (u *unRig) kept(alloc, when string) {
	u.t.Helper()
	if _, deleted := u.log.deletedWith(alloc); deleted || allocReleased(u.rig, alloc) {
		u.t.Fatalf("%s: Allocation %s was released at %s, want it kept", when, alloc, u.clock.Now().Format(time.TimeOnly))
	}
}

// releasedByRule fails unless the Allocation was deleted with the rule's cause.
func (u *unRig) releasedByRule(alloc, when string) {
	u.t.Helper()
	cause, deleted := u.log.deletedWith(alloc)
	if !deleted || !allocReleased(u.rig, alloc) {
		u.t.Fatalf("%s: Allocation %s not released at %s", when, alloc, u.clock.Now().Format(time.TimeOnly))
	}
	if !strings.Contains(cause, unusableCauseLit) {
		u.t.Errorf("%s: Allocation %s released with the cause %q, want %q", when, alloc, cause, unusableCauseLit)
	}
}

// emptyByScaleDown lowers the count to 0, so the ready primary drains with no request in flight, and steps until it
// has ended: its Allocation is then empty and started.
func (u *unRig) emptyByScaleDown(inst string) {
	u.t.Helper()
	u.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 0 })
	startUntil(u.rig, "md", 5*time.Minute, "the primary drained", func() bool { return ended(u.instance(inst)) })
	if got := u.instance(inst).Status.EndReason; got != v1alpha1.ReasonDrained {
		u.t.Fatalf("the primary ended %q, want Drained", got)
	}
}

// emptyNeverPlacedOn makes md, waits until its first Instance exists and its job has started, and then takes the count
// to 0 and removes that Instance outright (no end, no drain), so its Allocation is started and has never had an
// Instance recorded on it. No start-to-ready time is measured: the Instance was never ready.
func (u *unRig) emptyNeverPlacedOn(md *v1alpha1.ModelDeployment) (alloc string) {
	u.t.Helper()
	md.Spec.Instances = 1
	u.create(md)
	var in v1alpha1.Instance
	startUntil(u.rig, "md", 5*time.Minute, "an Instance whose job started", func() bool {
		ins := u.instances("md")
		if len(ins) != 1 {
			return false
		}
		a, ok := u.allocation(ins[0].Spec.AllocationRef.Name)
		if ok && a.Status.AtProvider.StartTime != nil {
			in = ins[0]
			return true
		}
		return false
	})
	if in.Status.ReadyTime != nil {
		u.t.Fatalf("Instance %s is ready already; the row needs one never ready", in.Name)
	}
	u.mutateMD("md", func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 0 })
	in.Finalizers = nil
	if err := u.c.Update(u.ctx, &in); err != nil {
		u.t.Fatal(err)
	}
	if err := u.c.Delete(u.ctx, &in); err != nil {
		u.t.Fatal(err)
	}
	return in.Spec.AllocationRef.Name
}

// busyPrimary sets the engine: the first Allocation's (the primary's) reports four requests running, with tokens
// rising, from *from to *to; every other engine is idle. The times are read when each report is made.
func (u *unRig) busyPrimary(from, to *time.Time) {
	var first string
	u.engine = func(alloc string) afake.Engine {
		if first == "" {
			first = alloc
		}
		if alloc != first {
			return afake.Engine{}
		}
		return afake.Engine{Health: func(now time.Time, proc afake.Process) agentapi.Health {
			h := afake.DefaultHealth(now, proc)
			if !now.Before(*from) && now.Before(*to) {
				h.RunningRequests, h.GeneratedTokens = agentapi.Int64(4), agentapi.Int64(now.Unix())
			}
			return h
		}}
	}
}

// naturalDrain runs md's primary to its natural drain: it drains at its lease's drain start (the hard end minus the
// drain window, 2 h 10 min) with four requests in flight for 10 min, and ends Drained once none is. It returns the
// primary, its Allocation, and the drain start.
func (u *unRig) naturalDrain(md *v1alpha1.ModelDeployment) (inst, alloc string, drainStart time.Time) {
	u.t.Helper()
	var from, to time.Time
	u.busyPrimary(&from, &to)
	inst, alloc = u.startPrimary(md)
	u.seedStartToReady(45 * time.Minute)
	drainStart = u.hardEnd(alloc).Add(-(2*time.Hour + 10*time.Minute))
	from, to = drainStart, drainStart.Add(10*time.Minute)
	hoStepTo(u.rig, drainStart.Add(5*time.Minute), 10*time.Minute, nil)
	if ph := u.instance(inst).Status.Phase; ph != v1alpha1.InstanceDraining {
		u.t.Fatalf("at the drain start + 5 min the primary is %s, want draining", ph)
	}
	return inst, alloc, drainStart
}

// Not opted in: under Keep without the field, a natural drain's Allocation is kept to its hard end, as before.
func TestUnusableNotOptedInKeepsADrainedAllocationToItsHardEnd(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc, drainStart := u.naturalDrain(unMD(false, nil))
	u.kept(alloc, "during the drain")
	startUntil(u.rig, "md", 30*time.Minute, "the primary drained", func() bool { return ended(u.instance(inst)) })
	hoStepTo(u.rig, drainStart.Add(2*time.Hour), 10*time.Minute, nil) // 10 min before the hard end
	u.kept(alloc, "10 min before its hard end, not opted in")
}

// A natural drain: the primary drains at its lease's drain start, its drain ends 10 min later with no request in
// flight, and its Allocation is released in the pass that sees the Instance ended, about 2 h before its hard end,
// with the rule's cause. It is not released at the drain's start, which would cut the requests.
func TestUnusableANaturalDrainReleasesWhenTheDrainEnds(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc, drainStart := u.naturalDrain(unMD(true, nil))
	u.kept(alloc, "during the drain, with requests in flight")
	for !ended(u.instance(inst)) {
		if u.clock.Now().After(drainStart.Add(30 * time.Minute)) {
			t.Fatalf("the primary has not ended by %s", u.clock.Now().Format(time.TimeOnly))
		}
		startStep(u.rig, "md", startTick)
		if !ended(u.instance(inst)) {
			u.kept(alloc, "while the primary drains")
		}
	}
	if got := u.instance(inst).Status.EndReason; got != v1alpha1.ReasonDrained {
		t.Fatalf("the primary ended %q, want Drained", got)
	}
	if end := u.instance(inst).Status.EndTime.Time; end.Before(drainStart.Add(10 * time.Minute)) {
		t.Fatalf("the drain ended at %s, before its requests (until %s)", end.Format(time.TimeOnly), drainStart.Add(10*time.Minute).Format(time.TimeOnly))
	}
	u.releasedByRule(alloc, "the pass that sees the primary ended")
	if left := u.hardEnd(alloc).Sub(u.clock.Now()); left < 1*time.Hour+55*time.Minute {
		t.Errorf("released with %s of lease left, want about 2 h", left)
	}
}

// Lease to spare: a scale-down drain ends with 30 h of lease left; the Allocation is kept, and a later missing
// primary of the deployment is placed on it, with no new job.
func TestUnusableLeaseToSpareIsKeptAndPlacedOn(t *testing.T) {
	u := newUnRig(t, 48*time.Hour)
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.stepToLease(alloc, 30*time.Hour, time.Hour)
	u.emptyByScaleDown(inst)
	u.run(10*time.Minute, startTick)
	u.kept(alloc, "with 30 h of lease left")
	jobs := u.submissions()
	u.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 1 })
	startUntil(u.rig, "md", 5*time.Minute, "a new primary", func() bool { return len(u.liveInstances("md")) == 1 })
	if got := u.liveInstances("md")[0].Spec.AllocationRef.Name; got != alloc {
		t.Errorf("the new primary is on Allocation %s, want the kept %s", got, alloc)
	}
	if u.submissions() != jobs {
		t.Errorf("%d submissions, want %d: the primary goes on the kept Allocation", u.submissions(), jobs)
	}
}

// The threshold: with exactly 3 h 40 min of lease left the empty Allocation is released, and with 3 h 41 min it is
// kept (warm placement needs more than the threshold).
func TestUnusableTheThresholdIsWarmPlacements(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.emptyByScaleDown(inst)
	u.stepToLease(alloc, 3*time.Hour+41*time.Minute, 10*time.Minute)
	u.kept(alloc, "with 3 h 41 min left")
	u.clock.Advance(time.Minute)
	u.Step()
	u.releasedByRule(alloc, "with 3 h 40 min left")
}

// Never placed on: a started Allocation that no Instance was ever placed on is released once its lease falls to the
// threshold, by its state, with no drain.
func TestUnusableAnAllocationNeverPlacedOnIsReleased(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	alloc := u.emptyNeverPlacedOn(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.stepToLease(alloc, 3*time.Hour+41*time.Minute, 10*time.Minute)
	u.kept(alloc, "with 3 h 41 min left")
	u.stepToLease(alloc, time.Hour, 10*time.Minute)
	u.releasedByRule(alloc, "by 1 h of lease left")
}

// No measured start-to-ready time: 30 min is used, so with 3 h 20 min left the empty Allocation is kept (a threshold
// of 3 h 10 min); once 45 min is measured, it is released (3 h 40 min).
func TestUnusableTheDefaultStartToReadyWhenNoneIsMeasured(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	alloc := u.emptyNeverPlacedOn(unMD(true, nil))
	u.stepToLease(alloc, 3*time.Hour+20*time.Minute, 10*time.Minute)
	if s := u.md("md").Status.StartToReady; len(s) != 0 {
		t.Fatalf("start-to-ready %v recorded; the row needs none", s)
	}
	u.kept(alloc, "with 3 h 20 min left and no start-to-ready time measured")
	u.seedStartToReady(45 * time.Minute)
	u.clock.Advance(startTick)
	u.Step()
	u.releasedByRule(alloc, "with 45 min measured")
}

// A shorter drain window: with routing.maxRequestDuration 1 h and the profile's drainMargin 10 min, the drain window
// is 1 h 10 min and the threshold 2 h 40 min: an empty Allocation with 3 h left is kept, and with 2 h 40 min released.
func TestUnusableTheDrainWindowIsTheEffectiveOne(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	alloc := u.emptyNeverPlacedOn(unMD(true, func(md *v1alpha1.ModelDeployment) {
		md.Spec.Routing = &v1alpha1.Routing{MaxRequestDuration: dur(time.Hour)}
	}))
	u.seedStartToReady(45 * time.Minute)
	u.stepToLease(alloc, 3*time.Hour, 10*time.Minute)
	u.kept(alloc, "with 3 h left and a 1 h 10 min drain window")
	u.stepToLease(alloc, 2*time.Hour+41*time.Minute, 10*time.Minute)
	u.kept(alloc, "with 2 h 41 min left")
	u.clock.Advance(time.Minute)
	u.Step()
	u.releasedByRule(alloc, "with 2 h 40 min left")
}

// Kept warm: an Allocation an Operation marked kept warm, with 1 h left, is not released by this rule.
func TestUnusableAKeptWarmAllocationIsLeftAlone(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.emptyByScaleDown(inst)
	a, _ := u.allocation(alloc)
	next := a.DeepCopy()
	if next.Annotations == nil {
		next.Annotations = map[string]string{}
	}
	next.Annotations[v1alpha1.AnnotationKeptWarm] = v1alpha1.ReleaseCauseOperation("example-ns", "earlier", "uid-earlier")
	if err := u.c.Update(u.ctx, next); err != nil {
		t.Fatal(err)
	}
	u.stepToLease(alloc, time.Hour, 10*time.Minute)
	u.kept(alloc, "kept warm, with 1 h left")
}

// noHardEndReader is the controller's reader with one Allocation's hard end hidden: the Provider has not reported it.
type noHardEndReader struct {
	client.Reader
	name string
}

func (r noHardEndReader) hide(a *v1alpha1.Allocation) {
	if a.Name == r.name {
		a.Status.AtProvider.HardEnd = nil
	}
}

func (r noHardEndReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	if a, ok := obj.(*v1alpha1.Allocation); ok && err == nil {
		r.hide(a)
	}
	return err
}

func (r noHardEndReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := r.Reader.List(ctx, list, opts...)
	if al, ok := list.(*v1alpha1.AllocationList); ok && err == nil {
		for i := range al.Items {
			r.hide(&al.Items[i])
		}
	}
	return err
}

// No hard end yet: a started, empty Allocation whose hard end the controller has not seen is kept; once it sees it,
// the Allocation, by then with less than the threshold left, is released.
func TestUnusableNoHardEndIsKept(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.emptyByScaleDown(inst)
	he := u.hardEnd(alloc)
	inner := u.r.Reader
	u.r.Reader = noHardEndReader{Reader: inner, name: alloc}
	hoStepTo(u.rig, he.Add(-time.Hour), 10*time.Minute, nil)
	u.kept(alloc, "with no hard end seen")
	u.r.Reader = inner
	u.clock.Advance(startTick)
	u.Step()
	u.releasedByRule(alloc, "once its hard end is seen, with less than an hour left")
}

// A restart: the controller dies right after it writes the drained primary's end, so the Instance is recorded ended
// and its Allocation is still there; it is down for 25 min; the restarted controller's first pass releases the
// Allocation, from the hard end, the start-to-ready time in status and the idle anchor.
func TestUnusableARestartedControllerReleasesFromTheRecord(t *testing.T) {
	k := &hoKiller{}
	rg := newRig(t, withMaxTime(6*time.Hour), withInterceptors(k.funcs()))
	u := &unRig{rig: rg, log: newCauseLog()}
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	k.arm(func(op string, obj client.Object) bool {
		in, ok := obj.(*v1alpha1.Instance)
		return ok && op == "status" && in.Name == inst && in.Status.Phase == v1alpha1.InstanceEnded && in.Status.EndReason == v1alpha1.ReasonDrained
	})
	if !k.stepTo(rg, u.hardEnd(alloc).Add(-time.Hour), 10*time.Second) {
		t.Fatal("the controller did not die at the primary's end")
	}
	if !ended(rg.instance(inst)) || allocReleased(rg, alloc) {
		t.Fatalf("at the death the primary is %s and the Allocation released %v; want ended and still there", rg.instance(inst).Status.Phase, allocReleased(rg, alloc))
	}
	rg.clock.Advance(25 * time.Minute)
	k.revive(rg)
	rg.clock.Advance(startTick)
	rg.Step()
	if !allocReleased(rg, alloc) {
		t.Fatalf("the restarted controller's first pass left Allocation %s", alloc)
	}
	if a, ok := rg.allocation(alloc); ok && !strings.Contains(a.Annotations[v1alpha1.AnnotationReleaseCause], unusableCauseLit) {
		t.Errorf("the release cause is %q, want %q", a.Annotations[v1alpha1.AnnotationReleaseCause], unusableCauseLit)
	}
}

// The field is read live: removed from the deployment while the primary drains, the Allocation is kept when the drain
// ends (open question 18 (b)).
func TestUnusableRemovedMidDrainKeepsTheAllocation(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc, _ := u.naturalDrain(unMD(true, nil))
	u.setUnusable(false)
	startUntil(u.rig, "md", 30*time.Minute, "the primary drained", func() bool { return ended(u.instance(inst)) })
	u.run(5*time.Minute, startTick)
	u.kept(alloc, "the field removed during the drain")
}

// The field is read live: added after the Allocation was made (its copy of the policy has none), it applies.
func TestUnusableAddedAfterCreationApplies(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc := u.startPrimary(unMD(false, nil))
	u.seedStartToReady(45 * time.Minute)
	if a, _ := u.allocation(alloc); a.Spec.RetentionPolicy == nil || a.Spec.RetentionPolicy.ReleaseWhenUnusable {
		t.Fatalf("the Allocation's copy of the policy is %+v; the row needs one without the field", a.Spec.RetentionPolicy)
	}
	u.emptyByScaleDown(inst)
	u.stepToLease(alloc, 3*time.Hour, 10*time.Minute)
	u.kept(alloc, "without the field")
	u.setUnusable(true)
	u.clock.Advance(startTick)
	u.Step()
	u.releasedByRule(alloc, "the field added to the deployment")
}

// An Operation's drain: a Scale whose target is a primary under releaseWhenUnusable lists that Allocation's release in
// its plan as needing approval, whether the target has 30 h or 1 h of lease left: the drain's own row names it, and the
// emptied Allocation's Keep target needs approval too, with the same effects at both leases (HBEP-7, Retention, In an
// Operation's plan). r1 has the nearest hard end, so the scale-down drains it; r2 stays.
func TestUnusableAnOperationsDrainCountsTheReleaseAtAnyLease(t *testing.T) {
	const litKeepUnusable = "Keep an Allocation until no Instance of its deployment can use it, then release it before its hard end (releaseWhenUnusable)"
	for _, left := range []time.Duration{30 * time.Hour, time.Hour} {
		t.Run(left.String(), func(t *testing.T) {
			f := newOpFixture(t, 2)
			f.withGlobalPolicy()
			f.md.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep, ReleaseWhenUnusable: true}
			he := opAt.Add(left)
			f.addInstance(instOpts{name: "r1", phase: v1alpha1.InstanceReady, started: true, hardEnd: tp(he), created: 0})
			f.addInstance(instOpts{name: "r2", phase: v1alpha1.InstanceReady, started: true, hardEnd: tp(opAt.Add(40 * time.Hour)), created: time.Minute})
			plan, refusal := f.plan(scaleOp(1))
			checkPlan(t, plan, refusal, []wantTarget{
				// It stands for a release before the hard end, so it shows its cost, as every target that lowers capacity does.
				{kind: tAlloc, name: "alloc-r1", effect: v1alpha1.PlanEffectKeep, needs: true, rule: litKeepUnusable + ", until " + he.UTC().Format(time.RFC3339), cost: true},
				{kind: tInst, name: "r1", effect: v1alpha1.PlanEffectDrainInstance, needs: true, rule: litDrainReleased, cost: true},
			})
		})
	}
}

// An unfinished Operation's target is left alone: an Allocation that a committed, unfinished Operation targets, or
// whose Instance it targets, is not released by this rule when that Instance's drain has ended; once the Operation is
// done, it is. HBEP-7 names a Repurpose in progress, which drains the old Instance and then places the new one on the
// same Allocation; the Operation API has no Repurpose yet (Scale, End and Release), so the row gives the pass an
// Executing Operation committed to the Allocation, then to its Instance, and runs the pass's retention step on the store.
func TestUnusableAnUnfinishedOperationsTargetIsLeftAlone(t *testing.T) {
	u := newUnRig(t, 6*time.Hour)
	inst, alloc := u.startPrimary(unMD(true, nil))
	u.seedStartToReady(45 * time.Minute)
	u.emptyByScaleDown(inst)
	u.stepToLease(alloc, 3*time.Hour+41*time.Minute, 10*time.Minute)
	u.kept(alloc, "with 3 h 41 min left")
	u.clock.Advance(2*time.Hour + 41*time.Minute) // 1 h left
	a, _ := u.allocation(alloc)
	in := u.instance(inst)
	executing := func(target v1alpha1.CommittedTarget) *v1alpha1.Operation {
		return &v1alpha1.Operation{
			ObjectMeta: metav1.ObjectMeta{Name: "repurpose-like", Namespace: rigNS},
			Status:     v1alpha1.OperationStatus{Phase: v1alpha1.OperationPhaseExecuting, Committed: []v1alpha1.CommittedTarget{target}},
		}
	}
	for _, target := range []v1alpha1.CommittedTarget{
		{Kind: v1alpha1.TargetKindAllocation, Name: a.Name, UID: a.UID, Effect: v1alpha1.PlanEffectKeep},
		{Kind: v1alpha1.TargetKindInstance, Name: in.Name, UID: in.UID, Effect: v1alpha1.PlanEffectDrainInstance},
	} {
		p := u.passOf("md")
		p.ops = []*v1alpha1.Operation{executing(target)}
		if err := p.retention(); err != nil {
			t.Fatal(err)
		}
		u.kept(alloc, "an unfinished Operation targets its "+string(target.Kind))
	}
	p := u.passOf("md")
	done := executing(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindAllocation, Name: a.Name, UID: a.UID, Effect: v1alpha1.PlanEffectKeep})
	done.Status.Phase = v1alpha1.OperationPhaseDone
	p.ops = []*v1alpha1.Operation{done}
	if err := p.retention(); err != nil {
		t.Fatal(err)
	}
	u.releasedByRule(alloc, "once the Operation is done")
}
