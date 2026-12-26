package lifecycle

// The crash-loop hold (HBEP-7, Health and restarts, The crash-loop hold; #834; amendment PR #837, proposed): the cases
// that the science agent's ruling on open question 15 (26 Dec 2026) settles: a hold begins only when no Instance of
// the deployment ID is ready, and lifts by itself when one becomes ready. A RestartLoop, a QualificationFailed of an
// Instance never ready and a StartTimeout of an Instance never ready each hold the deployment: after the failed end the
// controller submits no job and creates no Allocation and no Instance, Degraded carries Held naming the failed
// Instance, and a Held event is raised. A Drained end holds nothing. A hold survives a controller restart. The
// annotation lifts only the hold it names; a new serving spec lifts it; a changed workload shape lifts a failed first
// start's hold.
//
// Every row reads what the controller did (its jobs, Allocations, Instances, condition, events and records), never a
// helper's answer. On main, before the hold, a failed start is followed by the next Allocation within one pass, so each
// holding row fails there.

import (
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// The names the rows read, written out here from the amendment (PR #837), never taken from the code.
const (
	holdReason         = "CrashLoopHeld"
	holdLiftedReason   = "CrashLoopHoldLifted"
	holdRecordKind     = "crash-loop-hold"
	holdLiftAnnotation = v1alpha1.Group + "/lift-crash-loop-hold"
	// holdWatch is how long a row watches a hold: on main the next start of a failed deployment comes within one pass,
	// and three failures in a class pause it for at most restart.window, so 30 minutes would see several.
	holdWatch = 30 * time.Minute
)

// holdFailingQualify fails the health check of every qualification, so every Instance ends QualificationFailed
// without having been ready.
func holdFailingQualify() afake.Engine {
	return afake.Engine{Qualify: func(i agentapi.DesiredInstance, r agentapi.QualifyRequest) agentapi.QualifyResult {
		q := afake.DefaultQualify(i, r)
		for n := range q.Checks {
			if q.Checks[n].Name == agentapi.CheckHealth {
				q.Checks[n].Passed = false
			}
		}
		return q
	}}
}

// holdSeen is what the controller has made for "md" so far: Instance and Allocation names and the jobs submitted.
type holdSeen struct {
	insts, allocs []string
	jobs          int
}

func holdSnapshot(rg *rig) holdSeen {
	var s holdSeen
	for _, in := range rg.instances("md") {
		s.insts = append(s.insts, in.Name)
	}
	for _, a := range rg.allocations("md") {
		s.allocs = append(s.allocs, a.Name)
	}
	s.jobs = rg.submissions()
	return s
}

// holdNothingNew steps for d and fails at the first Step that shows a job, an Allocation or an Instance the snapshot
// did not have. Names that disappear (an ended Instance kept for restart.window, then deleted) are fine.
func holdNothingNew(t *testing.T, rg *rig, before holdSeen, d time.Duration) {
	t.Helper()
	for end := rg.clock.Now().Add(d); rg.clock.Now().Before(end); {
		startStep(rg, "md", startTick)
		now := holdSnapshot(rg)
		if now.jobs != before.jobs {
			t.Fatalf("at %s: %d jobs submitted, want %d: a held deployment submits none", rg.clock.Now().Format(time.TimeOnly), now.jobs, before.jobs)
		}
		for _, n := range now.insts {
			if !slices.Contains(before.insts, n) {
				t.Fatalf("at %s: a new Instance %s, want none while held", rg.clock.Now().Format(time.TimeOnly), n)
			}
		}
		for _, n := range now.allocs {
			if !slices.Contains(before.allocs, n) {
				t.Fatalf("at %s: a new Allocation %s, want none while held", rg.clock.Now().Format(time.TimeOnly), n)
			}
		}
	}
}

// holdShows fails unless Degraded is True with reason Held, its message names the failed Instance, and a Held event
// regarding the ModelDeployment was raised.
func holdShows(t *testing.T, rg *rig, failed string) {
	t.Helper()
	c := rg.condition("md", v1alpha1.ConditionDegraded)
	if c.Status != "True" || c.Reason != holdReason || !strings.Contains(c.Message, failed) {
		t.Errorf("Degraded is %s/%s %q, want True/%s naming %s", c.Status, c.Reason, c.Message, holdReason, failed)
	}
	var held int
	for _, e := range rg.rec.Find(eventDegraded, holdReason) {
		if strings.HasSuffix(e.Kind, "ModelDeployment") && e.Name == "md" {
			held++
		}
	}
	if held == 0 {
		t.Errorf("no %s/%s event regarding ModelDeployment md", eventDegraded, holdReason)
	}
}

// holdRecords lists md's hold records.
func holdRecords(rg *rig) []appsv1.ControllerRevision {
	rg.t.Helper()
	var list appsv1.ControllerRevisionList
	if err := rg.c.List(rg.ctx, &list, client.InNamespace(rigNS), client.MatchingLabels{
		v1alpha1.LabelRecord:          holdRecordKind,
		v1alpha1.LabelModelDeployment: v1alpha1.LabelValue("md"),
	}); err != nil {
		rg.t.Fatal(err)
	}
	return list.Items
}

// holdAfterFailedQualification makes md with an engine whose qualification always fails, steps until its first
// Instance ends, and checks it ended QualificationFailed without having been ready. It returns the rig and that
// Instance's name.
func holdAfterFailedQualification(t *testing.T) (*rig, string) {
	t.Helper()
	rg, first := verifRig(t, holdFailingQualify)
	st, everReady := verifEnded(rg, first.Name)
	if everReady || st.EndReason != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("the first Instance ended %q, ever ready %v; want QualificationFailed, never ready", st.EndReason, everReady)
	}
	return rg, first.Name
}

// A first QualificationFailed with no other Instance ready holds the deployment.
func TestHoldAFailedFirstQualificationHolds(t *testing.T) {
	rg, failed := holdAfterFailedQualification(t)
	holdNothingNew(t, rg, holdSnapshot(rg), holdWatch)
	holdShows(t, rg, failed)
	if n := len(holdRecords(rg)); n != 1 {
		t.Errorf("%d hold records, want 1", n)
	}
}

// A StartTimeout of an Instance never ready holds the deployment: the engine never runs within startTimeout.
func TestHoldAFirstStartTimeoutHolds(t *testing.T) {
	rg, first := verifRig(t, func() afake.Engine { return afake.Engine{StartDelay: 3 * time.Hour} },
		withProfile(func(p *v1alpha1.PlatformProfileSpec) {
			p.Health = &v1alpha1.HealthThresholds{StartTimeout: dur(20 * time.Minute)}
		}))
	verifRunUntil(rg, 40*time.Minute, "the first Instance ended", func() bool {
		return rg.instance(first.Name).Status.Phase == v1alpha1.InstanceEnded
	})
	if st := rg.instance(first.Name).Status; st.EndReason != v1alpha1.ReasonStartTimeout || st.ReadyTime != nil {
		t.Fatalf("the first Instance ended %q, ready time %v; want StartTimeout, never ready", st.EndReason, st.ReadyTime)
	}
	holdNothingNew(t, rg, holdSnapshot(rg), holdWatch)
	holdShows(t, rg, first.Name)
}

// A RestartLoop holds the deployment: the worker of a ready Instance crashes as soon as each new process is live, the
// ladder climbs worker, worker, instance, instance, and the Instance fails with RestartLoop (as in
// TestHealthRepeatedFailuresClimbLadder, whose last step, a new Allocation, the hold replaces).
func TestHoldARestartLoopHolds(t *testing.T) {
	rg, in, alloc := healthRig(t, func() afake.Engine { return afake.Engine{} })
	ag := rg.agentOf(alloc).agent
	for k := 0; k < 5; k++ {
		starts := len(ag.Starts())
		ag.CrashWorker(healthWorker, 1)
		healthUntilEvent(rg, in.Name, k, 3*time.Minute, startTick)
		if k < 4 {
			for len(ag.Starts()) == starts {
				startStep(rg, "md", startTick)
			}
		}
	}
	startUntil(rg, "md", 3*time.Minute, "the Instance ended", func() bool {
		return rg.instance(in.Name).Status.Phase == v1alpha1.InstanceEnded
	})
	if got := rg.instance(in.Name).Status.EndReason; got != v1alpha1.ReasonRestartLoop {
		t.Fatalf("the Instance ended %q, want RestartLoop", got)
	}
	holdNothingNew(t, rg, holdSnapshot(rg), holdWatch)
	holdShows(t, rg, in.Name)
}

// A Drained end holds nothing: the ready Instance is drained by a scale to zero, and a scale back to one makes a new
// Instance with no hold shown and no hold record.
func TestHoldADrainedEndHoldsNothing(t *testing.T) {
	rg, in, _ := healthRig(t, func() afake.Engine { return afake.Engine{} })
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 0 })
	startUntil(rg, "md", 3*time.Hour, "the Instance drained", func() bool {
		return rg.instance(in.Name).Status.Phase == v1alpha1.InstanceEnded
	})
	if got := rg.instance(in.Name).Status.EndReason; got != v1alpha1.ReasonDrained {
		t.Fatalf("the Instance ended %q, want Drained", got)
	}
	before := holdSnapshot(rg)
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 1 })
	startUntil(rg, "md", 5*time.Minute, "a new Instance", func() bool {
		for _, n := range holdSnapshot(rg).insts {
			if !slices.Contains(before.insts, n) {
				return true
			}
		}
		return false
	})
	if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Reason == holdReason {
		t.Errorf("Degraded is %s after a Drained end, want no hold", c.Reason)
	}
	if n := len(holdRecords(rg)); n != 0 {
		t.Errorf("%d hold records after a Drained end, want 0", n)
	}
}

// A hold survives a controller restart: the restarted controller reads the record and still creates nothing.
func TestHoldSurvivesAControllerRestart(t *testing.T) {
	rg, failed := holdAfterFailedQualification(t)
	holdNothingNew(t, rg, holdSnapshot(rg), 5*time.Minute)
	rg.restartController()
	holdNothingNew(t, rg, holdSnapshot(rg), holdWatch)
	holdShows(t, rg, failed)
}

// The annotation lifts only the hold it names: a value naming no record lifts nothing, and the record's name lifts it,
// with one HoldLifted event, and the next start is placed (an engine that passes, so it becomes ready).
func TestHoldTheAnnotationLiftsOnlyTheHoldItNames(t *testing.T) {
	rg, _ := holdAfterFailedQualification(t)
	holdNothingNew(t, rg, holdSnapshot(rg), 5*time.Minute)
	recs := holdRecords(rg)
	if len(recs) != 1 {
		t.Fatalf("%d hold records, want 1", len(recs))
	}
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		if md.Annotations == nil {
			md.Annotations = map[string]string{}
		}
		md.Annotations[holdLiftAnnotation] = "hold-no-such-record"
	})
	holdNothingNew(t, rg, holdSnapshot(rg), 5*time.Minute)
	rg.engine = func(string) afake.Engine { return afake.Engine{} }
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) { md.Annotations[holdLiftAnnotation] = recs[0].Name })
	startUntil(rg, "md", 10*time.Minute, "a ready Instance after the lift", func() bool { return rg.readyCount("md") == 1 })
	if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Reason == holdReason {
		t.Errorf("Degraded is still %s after the lift", c.Reason)
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 1 {
		t.Errorf("%d %s/%s events, want 1", n, eventReady, holdLiftedReason)
	}
}

// A new serving spec lifts the hold: its deployment ID is new, so the record no longer matches.
func TestHoldANewServingSpecLiftsTheHold(t *testing.T) {
	rg, _ := holdAfterFailedQualification(t)
	holdNothingNew(t, rg, holdSnapshot(rg), 5*time.Minute)
	rg.engine = func(string) afake.Engine { return afake.Engine{} }
	before := rg.instances("md")[0].Spec.DeploymentID
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		// A serving flag, a deployment-ID input, that the engine double's verification accepts (identity_test.go).
		md.Spec.Source.Served.Flags = append(md.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "dtype", Value: "bfloat16"})
	})
	startUntil(rg, "md", 10*time.Minute, "a ready Instance on the new spec", func() bool { return rg.readyCount("md") == 1 })
	for _, in := range rg.instances("md") {
		if in.Status.Phase == v1alpha1.InstanceReady && in.Spec.DeploymentID == before {
			t.Fatalf("the ready Instance %s runs the held ID %s; the row needs a new spec's", in.Name, before.Display())
		}
	}
	if n := len(rg.rec.Find(eventReady, holdLiftedReason)); n != 1 {
		t.Errorf("%d %s/%s events, want 1", n, eventReady, holdLiftedReason)
	}
}

// A changed workload shape lifts a failed first start's hold: the next start tries the new shapes.
func TestHoldAChangedShapeLiftsAFailedFirstStartsHold(t *testing.T) {
	rg, _ := holdAfterFailedQualification(t)
	holdNothingNew(t, rg, holdSnapshot(rg), 5*time.Minute)
	rg.engine = func(string) afake.Engine { return afake.Engine{} }
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		md.Spec.Workload = &v1alpha1.DeploymentWorkload{
			ContextTokens: v1alpha1.ContextTokens{Typical: 1024}, OutputTokens: v1alpha1.OutputTokens{Typical: 256}, TargetSessions: 8,
		}
	})
	startUntil(rg, "md", 10*time.Minute, "a ready Instance with the new shapes", func() bool { return rg.readyCount("md") == 1 })
}

// holdTwoEngines gives the first Allocation it is asked about first(), and every later one rest(), so a row can make
// one Instance fail and another pass whatever names the rig gives their Allocations.
func holdTwoEngines(first, rest func() afake.Engine) func(string) afake.Engine {
	seen := map[string]bool{}
	var firstAlloc string
	return func(alloc string) afake.Engine {
		if !seen[alloc] {
			seen[alloc] = true
			if firstAlloc == "" {
				firstAlloc = alloc
			}
		}
		if alloc == firstAlloc {
			return first()
		}
		return rest()
	}
}

// A hold lifts by itself when an Instance of the held ID becomes ready (the ruling's self-lift). instances 2: both
// Instances are made in the first pass; the first's qualification fails at once, while the second's engine runs only
// after 5 minutes. So the first fails with no Instance of the ID ready, and that holds: nothing new is made while the
// second starts. When the second becomes ready the hold lifts, with one HoldLifted event, and the missing primary is
// made again. The pending second Instance was never cancelled.
func TestHoldLiftsByItselfWhenAnInstanceOfTheIDBecomesReady(t *testing.T) {
	rg := newRig(t)
	rg.engine = holdTwoEngines(holdFailingQualify, func() afake.Engine { return afake.Engine{StartDelay: 5 * time.Minute} })
	md := mdSpec("md")
	md.Spec.Instances = 2
	rg.create(md)
	startUntil(rg, "md", 2*time.Minute, "two Instances and their two jobs", func() bool {
		return len(rg.instances("md")) == 2 && rg.submissions() == 2
	})
	orig := holdSnapshot(rg) // only these two Instances, two Allocations and two jobs may exist until the lift
	var failed, second string
	startUntil(rg, "md", 10*time.Minute, "an Instance ended", func() bool {
		for _, in := range rg.instances("md") {
			if in.Status.Phase == v1alpha1.InstanceEnded {
				failed = in.Name
			}
		}
		return failed != ""
	})
	for _, in := range rg.instances("md") {
		if in.Name != failed {
			second = in.Name
		}
	}
	if st := rg.instance(failed).Status; st.EndReason != v1alpha1.ReasonQualificationFailed || st.ReadyTime != nil {
		t.Fatalf("Instance %s ended %q, ready time %v; want QualificationFailed, never ready", failed, st.EndReason, st.ReadyTime)
	}
	if rg.readyCount("md") != 0 {
		t.Fatalf("an Instance is ready when %s failed; the row needs none", failed)
	}
	holdOnlyOrig := func() {
		t.Helper()
		now := holdSnapshot(rg)
		if now.jobs != orig.jobs {
			t.Fatalf("at %s: %d jobs submitted, want %d until the hold lifts", rg.clock.Now().Format(time.TimeOnly), now.jobs, orig.jobs)
		}
		for _, n := range now.insts {
			if !slices.Contains(orig.insts, n) {
				t.Fatalf("at %s: a new Instance %s before the hold lifted", rg.clock.Now().Format(time.TimeOnly), n)
			}
		}
		for _, n := range now.allocs {
			if !slices.Contains(orig.allocs, n) {
				t.Fatalf("at %s: a new Allocation %s before the hold lifted", rg.clock.Now().Format(time.TimeOnly), n)
			}
		}
	}
	holdOnlyOrig()
	startStep(rg, "md", startTick)
	holdOnlyOrig()
	holdShows(t, rg, failed)
	for rg.readyCount("md") == 0 {
		if rg.instance(second).Status.Phase == v1alpha1.InstanceEnded {
			t.Fatalf("the pending Instance %s ended (%s) while held; a hold cancels nothing", second, rg.instance(second).Status.EndReason)
		}
		holdOnlyOrig()
		if rg.clock.Now().After(rigStart.Add(30 * time.Minute)) {
			t.Fatalf("Instance %s not ready by %s", second, rg.clock.Now().Format(time.TimeOnly))
		}
		startStep(rg, "md", startTick)
	}
	startStep(rg, "md", startTick)
	lifted := rg.rec.Find(eventReady, holdLiftedReason)
	if len(lifted) != 1 {
		t.Fatalf("%d %s/%s events after %s became ready, want 1", len(lifted), eventReady, holdLiftedReason, second)
	}
	if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Reason == holdReason {
		t.Errorf("Degraded is still %s after the self-lift", c.Reason)
	}
	startUntil(rg, "md", 5*time.Minute, "the missing primary made again", func() bool {
		for _, n := range holdSnapshot(rg).insts {
			if !slices.Contains(orig.insts, n) {
				return true
			}
		}
		return false
	})
}

// A replacement that fails beside a ready primary of the SAME ID holds nothing (the ruling's (b)): the ID is proven,
// so the next replacement is made at once and the loop pause alone bounds the retries. The handover timeline
// (handover_test.go's header): the primary is ready at 08:01:10, its replacement R1 is planned at 09:19:30, starts
// at 09:19:40 and fails its qualification about 40 s later; R2 follows.
func TestHoldAFailedSameIDReplacementBesideAReadyPrimaryHoldsNothing(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	rg.engine = holdTwoEngines(func() afake.Engine { return afake.Engine{} }, holdFailingQualify)
	p := hoStart(rg, nil)
	hoStepTo(rg, hoT(9, 25, 0), time.Minute, nil)
	repl := hoRepl(rg, p.Name)
	if len(repl) == 0 {
		t.Fatalf("no replacement of %s by 09:25", p.Name)
	}
	r1 := repl[0].Name
	if st := rg.instance(r1).Status; st.Phase != v1alpha1.InstanceEnded || st.EndReason != v1alpha1.ReasonQualificationFailed || st.ReadyTime != nil {
		t.Fatalf("replacement %s is %s/%q, ready time %v; want ended QualificationFailed, never ready", r1, st.Phase, st.EndReason, st.ReadyTime)
	}
	if st := rg.instance(p.Name).Status; st.Phase != v1alpha1.InstanceReady {
		t.Fatalf("the primary %s is %s, want ready beside its failed replacement", p.Name, st.Phase)
	}
	startUntil(rg, "md", 5*time.Minute, "a second replacement", func() bool { return len(hoRepl(rg, p.Name)) >= 2 })
	if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Reason == holdReason {
		t.Errorf("Degraded is %s after a same-ID replacement failed beside a ready primary, want no hold", c.Reason)
	}
	if n := len(holdRecords(rg)); n != 0 {
		t.Errorf("%d hold records, want 0", n)
	}
}
