package lifecycle

// A listed Instance's co-tenants (HBEP-259, phase 1, PR D2): the start deadline's allowance for a wait on a co-tenant,
// kept across a controller restart; the refused build's move to rung 3; and crash correlation across a device. The
// Backend is fed literal list-mode reports; time moves on the fixture's manual clock only (no wall-clock sleep); every
// expected value is written out.

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// ctID is a deployment ID, so a failed end can write a crash-loop hold record.
const ctID = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

// ctFix is a fake-client fixture of a shareable alloc-a with md-x's x1 and md-z's z1, both instructed under sfAgent,
// the agent registered with the capability and one 80Gi GPU, and its own clock.
type ctFix struct {
	*shFix
	o     *sfObjs
	clock *pfake.Clock
	seq   uint64
}

func newCtFix(t *testing.T, edit func(o *sfObjs), extra ...client.Object) *ctFix {
	t.Helper()
	o := sfObjects(0, 0)
	sfInstructed(o.x1, sfAgent)
	sfInstructed(o.z1, sfAgent)
	if edit != nil {
		edit(o)
	}
	f := o.fix(t, extra...)
	c := &ctFix{shFix: f, o: o, clock: f.r.Clock.(*pfake.Clock)}
	c.register()
	return c
}

func (c *ctFix) register() {
	c.t.Helper()
	sfRegister(c.t, c.shFix, c.o.caller(sfAgent), true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920})
}

// restart is a controller killed and started again over the same store: a new Reconciler and Backend, at the clock's
// time; the agent registers again.
func (c *ctFix) restart() {
	c.t.Helper()
	r := &Reconciler{Client: c.c, Reader: c.c, Clock: c.clock, Recorder: &MemoryRecorder{},
		Backend: &Backend{Reader: c.c, Clock: c.clock, CredentialsDir: c.r.Config.CredentialsDir}, Config: c.r.Config}
	c.r = r
	r.memory() // the new process's start, from which an agent is judged again
	c.seq = 0
	c.register()
}

// report sends the agent's list report of the entries, at the clock's time.
func (c *ctFix) report(entries ...agentapi.InstanceReport) {
	c.t.Helper()
	c.seq++
	if err := c.r.Backend.Report(context.Background(), c.o.caller(sfAgent), agentapi.Report{Seq: c.seq, Time: c.clock.Now(), Instances: entries}); err != nil {
		c.t.Fatal(err)
	}
}

// passOf runs the deployment's step 6 (instances) at the clock's time, with the Provider view pv when set.
func (c *ctFix) passOf(md string, pv *providerView) {
	c.t.Helper()
	p := c.pass(md, c.clock.Now())
	if pv != nil {
		p.pvByName = map[string]*providerView{rigProvider: pv}
	}
	if err := p.instances(); err != nil {
		c.t.Fatalf("%s's pass at %s: %v", md, c.clock.Now().Format(time.RFC3339), err)
	}
}

// ctPV is the rig Provider's view with the default settings, attemptsPerRung set.
func ctPV(attempts int32) *providerView {
	pv := keepOnFailureView()
	pv.settings, _ = resolveSettings(v1alpha1.PlatformProfileSpec{})
	pv.settings.attemptsPerRung = attempts
	return pv
}

func ctWaiting(on *v1alpha1.Instance) *agentapi.Wait {
	return &agentapi.Wait{Reason: agentapi.WaitEngineStarting, Instance: string(on.UID), Message: "waiting for the engine before it on its device"}
}

// TestAWaitingInstanceIsNotFailedForItsCoTenantsTime (HBEP-259, phase 1, A waiting Instance says why: the controller's
// start deadlines allow for the wait): x1 was instructed at T0 and has never been ready; its start deadline is
// health.startTimeout, 1 h. Its reports say it waits on z1's engine from T0+1m for 90 min; its deadline then falls at
// T0+1h+90m = T0+2h30m, and not before, across a controller restart too, while a restart followed by a silent agent
// extends nothing, and a new start (a restart at rung 1) runs its own deadline with its own allowance.
func TestAWaitingInstanceIsNotFailedForItsCoTenantsTime(t *testing.T) {
	t0 := shT0
	instructedAt := func(o *sfObjs) {
		st := metav1.NewTime(t0)
		o.x1.Status.StartInstructionTime = &st
	}
	waiting := func(c *ctFix) agentapi.InstanceReport {
		return agentapi.InstanceReport{UID: string(c.o.x1.UID), Waiting: ctWaiting(c.o.z1)}
	}
	free := func(c *ctFix) agentapi.InstanceReport { return agentapi.InstanceReport{UID: string(c.o.x1.UID)} }
	at := func(c *ctFix, d time.Duration) { c.clock.Set(t0.Add(d)) }
	ended := func(c *ctFix) bool { return c.inst("x1").Status.Phase == v1alpha1.InstanceEnded }
	// step reports one entry at T0+d and runs md-x's pass.
	step := func(c *ctFix, d time.Duration, e agentapi.InstanceReport) {
		at(c, d)
		c.report(e)
		c.passOf("md-x", nil)
	}
	open := func(t *testing.T) *ctFix {
		c := newCtFix(t, instructedAt)
		step(c, time.Minute, waiting(c)) // the wait opens at T0+1m
		return c
	}
	t.Run("not failed at the plain deadline, failed at the deadline plus the wait", func(t *testing.T) {
		c := open(t)
		step(c, time.Hour+5*time.Minute, waiting(c))
		if ended(c) {
			t.Fatalf("x1 failed at T0+1h05m (%s), past its plain deadline, while its reports say it waits on z1", c.inst("x1").Status.EndReason)
		}
		step(c, 91*time.Minute, free(c)) // the wait ends: 90 min
		step(c, 2*time.Hour+29*time.Minute, free(c))
		if ended(c) {
			t.Fatalf("x1 failed at T0+2h29m, before its deadline plus the 90 min it waited")
		}
		step(c, 2*time.Hour+31*time.Minute, free(c))
		if got := c.inst("x1"); got.Status.EndReason != v1alpha1.ReasonStartTimeout {
			t.Errorf("x1 at T0+2h31m is %q (%q), want ended StartTimeout at T0+2h30m", got.Status.Phase, got.Status.EndReason)
		}
	})
	t.Run("a controller restart mid-wait loses nothing", func(t *testing.T) {
		c := open(t)
		step(c, time.Hour+5*time.Minute, waiting(c))
		at(c, time.Hour+6*time.Minute)
		c.restart()
		at(c, time.Hour+6*time.Minute+30*time.Second)
		c.passOf("md-x", nil) // no report since the restart: the open wait runs on
		if ended(c) {
			t.Fatalf("x1 failed after the controller's restart (%s), its wait still open", c.inst("x1").Status.EndReason)
		}
		step(c, time.Hour+7*time.Minute, waiting(c))
		step(c, 91*time.Minute, free(c))
		step(c, 2*time.Hour+29*time.Minute, free(c))
		if ended(c) {
			t.Fatalf("x1 failed at T0+2h29m after a restart, before its deadline plus its wait")
		}
		step(c, 2*time.Hour+31*time.Minute, free(c))
		if got := c.inst("x1"); got.Status.EndReason != v1alpha1.ReasonStartTimeout {
			t.Errorf("x1 at T0+2h31m is %q (%q), want ended StartTimeout", got.Status.Phase, got.Status.EndReason)
		}
	})
	t.Run("a controller restart and then a silent agent extends nothing", func(t *testing.T) {
		c := open(t)
		at(c, 30*time.Minute)
		c.restart()
		at(c, 61*time.Minute) // past the agent's timeout since the restart, and past the plain deadline
		c.passOf("md-x", nil)
		if got := c.inst("x1"); got.Status.EndReason != v1alpha1.ReasonStartTimeout {
			t.Errorf("x1 at T0+61m, its agent silent since the restart, is %q (%q), want ended StartTimeout: a silent agent stretches nothing", got.Status.Phase, got.Status.EndReason)
		}
	})
	t.Run("a report from before a restart opens no wait for it", func(t *testing.T) {
		tr := t0.Add(30 * time.Minute)
		c := newCtFix(t, func(o *sfObjs) {
			instructedAt(o)
			o.x1.Status.Restarts = []v1alpha1.InstanceRestart{{Part: v1alpha1.WorkerName(0), Generation: 1, Time: metav1.NewTime(tr), Signal: v1alpha1.ReasonPartExited}}
			o.x1.Annotations = map[string]string{v1alpha1.RestartGenerationAnnotation(v1alpha1.WorkerName(0)): "1"}
		})
		at(c, 29*time.Minute)
		c.report(waiting(c)) // the last report, before the restart, says it waited
		at(c, 30*time.Minute+time.Hour+time.Minute)
		c.passOf("md-x", nil)
		x := c.inst("x1")
		if r := x.Status.Restarts; x.Status.Phase != v1alpha1.InstanceEnded && (len(r) == 0 || !r[len(r)-1].Time.After(tr)) {
			t.Errorf("x1 at tr+1h01m was neither restarted nor failed: a wait reported before its restart stretched the restart's deadline")
		}
	})
	t.Run("a restart at rung 1 runs its own deadline: an earlier start's wait gives it nothing, its own wait does", func(t *testing.T) {
		tr := t0.Add(30 * time.Minute)
		c := newCtFix(t, func(o *sfObjs) {
			instructedAt(o)
			o.x1.Status.Restarts = []v1alpha1.InstanceRestart{{Part: v1alpha1.WorkerName(0), Generation: 1, Time: metav1.NewTime(tr), Signal: v1alpha1.ReasonPartExited}}
			o.x1.Annotations = map[string]string{v1alpha1.RestartGenerationAnnotation(v1alpha1.WorkerName(0)): "1",
				// the earlier start's carrier, an hour waited: not this start's
				annotationCoTenantWait: `{"from":"` + t0.Format(time.RFC3339Nano) + `","since":"","waited":"3600"}`}
		})
		restarted := func() bool {
			x := c.inst("x1")
			r := x.Status.Restarts // trimmed to restart.window: a new restart is one after tr
			return x.Status.Phase == v1alpha1.InstanceEnded || (len(r) > 0 && r[len(r)-1].Time.After(tr))
		}
		step(c, 31*time.Minute, waiting(c)) // its own wait opens at tr+1m
		step(c, 61*time.Minute, free(c))    // and closes 30 min later: its deadline is tr+1h30m
		step(c, 30*time.Minute+time.Hour+5*time.Minute, free(c))
		if restarted() {
			t.Fatalf("x1 was restarted or failed at tr+1h05m, past its plain deadline but within its own wait's allowance")
		}
		step(c, 30*time.Minute+time.Hour+29*time.Minute, free(c))
		if restarted() {
			t.Fatalf("x1 was restarted or failed at tr+1h29m, before its deadline plus its own wait")
		}
		step(c, 30*time.Minute+time.Hour+31*time.Minute, free(c))
		if !restarted() {
			t.Errorf("x1 at tr+1h31m was neither restarted nor failed: the earlier start's hour counted for this start")
		}
	})
}

// ctRung2 makes z1 restarted at rung 2 (generation 1), verifying, its report the refused build at that generation.
func ctRung2(o *sfObjs) {
	o.z1.Spec.DeploymentID = ctID
	o.z1.Status.Phase = v1alpha1.InstanceVerifying
	o.z1.Status.Restarts = []v1alpha1.InstanceRestart{{Part: v1alpha1.PartInstance, Generation: 1, Time: metav1.NewTime(shT0.Add(-2 * time.Minute)), Signal: v1alpha1.ReasonPartExited}}
	o.z1.Annotations[v1alpha1.RestartGenerationAnnotation(v1alpha1.PartInstance)] = "1"
}

func ctRefused(z1 *v1alpha1.Instance) agentapi.InstanceReport {
	return agentapi.InstanceReport{UID: string(z1.UID), Generation: 1, Staging: &agentapi.Staging{Phase: agentapi.StagingFailed,
		Reason: agentapi.StagingReasonBuildBesideLoadedCoTenant, Message: "image build refused: an engine is loaded in the job"}}
}

func ctHolds(t *testing.T, c *ctFix) int {
	t.Helper()
	var l appsv1.ControllerRevisionList
	if err := c.c.List(context.Background(), &l, client.MatchingLabels{"hpcburst.groundnuty.github.io/record": "crash-loop-hold"}); err != nil {
		t.Fatal(err)
	}
	return len(l.Items)
}

// ctEndedEarlier is an Instance of md that ended with reason at, never ready: a failure of its class's streak.
func ctEndedEarlier(name string, md *v1alpha1.ModelDeployment, reason string, at time.Time) *v1alpha1.Instance {
	in := shInst(name, md, "alloc-gone", v1alpha1.InstanceEnded)
	et := metav1.NewTime(at)
	in.Status.EndReason, in.Status.EndTime = reason, &et
	return in
}

// TestABuildRefusalMovesTheInstanceWithoutAHold (HBEP-259, phase 1, A restage that needs a build, as ruled): z1's rung-2
// restage needs its image built again while x1's engine is loaded; the agent refuses the build. z1 ends with
// BuildBesideLoadedCoTenant: alone (marked, its claim gone, the Allocation kept for x1, never back), with no crash-loop
// hold record; and, a failed end, it counts toward the loop pause: with two earlier failures of the class within
// restart.window, the class pauses.
func TestABuildRefusalMovesTheInstanceWithoutAHold(t *testing.T) {
	c := newCtFix(t, ctRung2)
	pv := ctPV(2)
	c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, ctRefused(c.o.z1))
	c.passOf("md-z", pv)
	z1 := c.inst("z1")
	if z1.Status.EndReason != v1alpha1.ReasonBuildBesideLoadedCoTenant {
		t.Fatalf("z1 is %q (%q), want ended BuildBesideLoadedCoTenant: a refused build moves it to rung 3", z1.Status.Phase, z1.Status.EndReason)
	}
	if z1.Annotations[shEndedAlone] != "alloc-a" {
		t.Errorf("z1's ended-alone mark is %q, want alloc-a: it ends alone while x1 lives", z1.Annotations[shEndedAlone])
	}
	if got := strings.Join(psClaims(t, c.alloc("alloc-a")), ","); got != "md-x/x1" {
		t.Errorf("alloc-a's record holds %s, want md-x/x1 alone", got)
	}
	if a := c.alloc("alloc-a"); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
		t.Errorf("alloc-a: cause %q, deleting %v; want it kept for x1", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
	}
	if n := ctHolds(t, c); n != 0 {
		t.Errorf("%d crash-loop hold records, want none: the refused build's move holds no deployment ID", n)
	}
	p := c.pass("md-z", c.clock.Now())
	p.pvByName = map[string]*providerView{rigProvider: pv}
	if !p.neverBack(p.allocNamed("alloc-a")) {
		t.Errorf("md-z may place on alloc-a again; want never back")
	}
}

// TestABuildRefusalCountsTowardTheLoopPause: two earlier failures of the class within restart.window (30 min), and z1's
// refused build's end the third: the class pauses.
func TestABuildRefusalCountsTowardTheLoopPause(t *testing.T) {
	var o0 *sfObjs
	c := newCtFix(t, func(o *sfObjs) { ctRung2(o); o0 = o })
	for i, d := range []time.Duration{20 * time.Minute, 10 * time.Minute} {
		in := ctEndedEarlier([]string{"z-a", "z-b"}[i], o0.mdz, v1alpha1.ReasonBuildBesideLoadedCoTenant, shT0.Add(-d))
		if err := c.c.Create(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		stored := c.inst(in.Name)
		stored.Status = in.Status
		if err := c.c.Status().Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}
	}
	pv := ctPV(2)
	c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, ctRefused(c.o.z1))
	c.passOf("md-z", pv)
	p := c.pass("md-z", c.clock.Now())
	p.pvByName = map[string]*providerView{rigProvider: pv}
	if paused, _ := p.loopPaused(pv.class, pv.settings); !paused {
		t.Errorf("the class does not pause after three failed ends within 30 min, z1's BuildBesideLoadedCoTenant the third")
	}
}

// ctExit is a worker report of worker-0 at generation gen, exited at at.
func ctExit(gen int64, at time.Time) agentapi.WorkerReport {
	code := 137
	return agentapi.WorkerReport{Name: "worker-0", Generation: gen, Phase: agentapi.PartExited, PID: 4242, ExitCode: &code, ExitedAt: &at}
}

// ctServing makes an Instance ready, verified and warmed up since T0-1h.
func ctServing(in *v1alpha1.Instance) {
	rt := metav1.NewTime(shT0.Add(-time.Hour))
	in.Status.Phase, in.Status.ReadyTime = v1alpha1.InstanceReady, &rt
	for _, typ := range []string{v1alpha1.ConditionVerified, v1alpha1.ConditionQualified, v1alpha1.ConditionWarmedUp} {
		in.Status.Conditions = append(in.Status.Conditions, metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonPassed, LastTransitionTime: rt})
	}
}

func ctLastSignal(t *testing.T, c *ctFix, name string) string {
	t.Helper()
	r := c.inst(name).Status.Restarts
	if len(r) == 0 {
		return ""
	}
	return r[len(r)-1].Signal
}

// TestACoTenantsCrashOnTheDeviceDoesNotCountTowardTheHold (HBEP-259, phase 1, Crashes are correlated, as read): on one
// device, x1's worker exits at t and z1's at t+10 s, by the agent's clock. z1's exit, the later of the pair, restarts it
// by its ladder with the signal CoTenantCrash; x1's restarts as usual, PartExited; z1's exit 40 s after x1's makes no pair.
// And a RestartLoop end holds only when its ladder would be spent without the CoTenantCrash restarts.
func TestACoTenantsCrashOnTheDeviceDoesNotCountTowardTheHold(t *testing.T) {
	tx := shT0.Add(-time.Minute)
	t.Run("the later exit of a pair is exempt, the earlier one counts", func(t *testing.T) {
		c := newCtFix(t, func(o *sfObjs) { ctServing(o.x1); ctServing(o.z1) })
		c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID), Workers: []agentapi.WorkerReport{ctExit(0, tx)}},
			agentapi.InstanceReport{UID: string(c.o.z1.UID), Workers: []agentapi.WorkerReport{ctExit(0, tx.Add(10*time.Second))}})
		c.passOf("md-z", ctPV(2))
		c.passOf("md-x", ctPV(2))
		if got := ctLastSignal(t, c, "z1"); got != "CoTenantCrash" {
			t.Errorf("z1's restart signal is %q, want CoTenantCrash: its exit came 10 s after x1's on its device", got)
		}
		if got := ctLastSignal(t, c, "x1"); got != v1alpha1.ReasonPartExited {
			t.Errorf("x1's restart signal is %q, want PartExited: the earlier exit of the pair counts", got)
		}
	})
	t.Run("an exit 40 s after a co-tenant's makes no pair", func(t *testing.T) {
		c := newCtFix(t, func(o *sfObjs) { ctServing(o.x1); ctServing(o.z1) })
		c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID), Workers: []agentapi.WorkerReport{ctExit(0, tx)}},
			agentapi.InstanceReport{UID: string(c.o.z1.UID), Workers: []agentapi.WorkerReport{ctExit(0, tx.Add(40*time.Second))}})
		c.passOf("md-z", ctPV(2))
		if got := ctLastSignal(t, c, "z1"); got != v1alpha1.ReasonPartExited {
			t.Errorf("z1's restart signal is %q, want PartExited", got)
		}
	})
	// spent: z1 has used its one worker and one whole-Instance attempt; its next exit (no pair) spends the ladder.
	spent := func(t *testing.T, workerSignal string) *ctFix {
		c := newCtFix(t, func(o *sfObjs) {
			ctServing(o.x1)
			ctServing(o.z1)
			o.z1.Spec.DeploymentID = ctID
			o.z1.Status.Restarts = []v1alpha1.InstanceRestart{
				{Part: v1alpha1.WorkerName(0), Generation: 1, Time: metav1.NewTime(shT0.Add(-20 * time.Minute)), Signal: workerSignal},
				{Part: v1alpha1.PartInstance, Generation: 1, Time: metav1.NewTime(shT0.Add(-10 * time.Minute)), Signal: v1alpha1.ReasonPartExited},
			}
			o.z1.Annotations[v1alpha1.RestartGenerationAnnotation(v1alpha1.WorkerName(0))] = "1"
			o.z1.Annotations[v1alpha1.RestartGenerationAnnotation(v1alpha1.PartInstance)] = "1"
		})
		c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)},
			agentapi.InstanceReport{UID: string(c.o.z1.UID), Generation: 1, Workers: []agentapi.WorkerReport{ctExit(1, tx)}})
		c.passOf("md-z", ctPV(1))
		if got := c.inst("z1"); got.Status.EndReason != v1alpha1.ReasonRestartLoop {
			t.Fatalf("z1 is %q (%q), want ended RestartLoop: its ladder is spent", got.Status.Phase, got.Status.EndReason)
		}
		return c
	}
	t.Run("a RestartLoop spent only through a CoTenantCrash restart holds nothing", func(t *testing.T) {
		if n := ctHolds(t, spent(t, "CoTenantCrash")); n != 0 {
			t.Errorf("%d crash-loop hold records, want none: without the CoTenantCrash restart the ladder is not spent", n)
		}
	})
	t.Run("the control: a RestartLoop spent by its own crashes holds", func(t *testing.T) {
		if n := ctHolds(t, spent(t, v1alpha1.ReasonPartExited)); n != 1 {
			t.Errorf("%d crash-loop hold records, want 1", n)
		}
	})
	// forced: z1's one worker attempt went to a co-tenant's crash (or to its own, in the control), which pushed its next
	// restart, its own crash, up to the whole Instance; now its staging fails, a restart forced to the whole Instance.
	forced := func(t *testing.T, workerSignal string) *ctFix {
		c := newCtFix(t, func(o *sfObjs) {
			ctServing(o.x1)
			o.z1.Spec.DeploymentID = ctID
			o.z1.Status.Phase = v1alpha1.InstanceVerifying
			o.z1.Status.Restarts = []v1alpha1.InstanceRestart{
				{Part: v1alpha1.WorkerName(0), Generation: 1, Time: metav1.NewTime(shT0.Add(-20 * time.Minute)), Signal: workerSignal},
				{Part: v1alpha1.PartInstance, Generation: 1, Time: metav1.NewTime(shT0.Add(-10 * time.Minute)), Signal: v1alpha1.ReasonPartExited},
			}
			o.z1.Annotations[v1alpha1.RestartGenerationAnnotation(v1alpha1.WorkerName(0))] = "1"
			o.z1.Annotations[v1alpha1.RestartGenerationAnnotation(v1alpha1.PartInstance)] = "1"
		})
		c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)},
			agentapi.InstanceReport{UID: string(c.o.z1.UID), Generation: 1, Staging: &agentapi.Staging{Phase: agentapi.StagingFailed, Message: "the checkpoint download failed"}})
		c.passOf("md-z", ctPV(1))
		if got := c.inst("z1"); got.Status.EndReason != v1alpha1.ReasonRestartLoop {
			t.Fatalf("z1 is %q (%q), want ended RestartLoop: its whole-Instance rung is spent", got.Status.Phase, got.Status.EndReason)
		}
		return c
	}
	t.Run("a forced whole-Instance restart after one an exempt crash pushed up holds nothing", func(t *testing.T) {
		if n := ctHolds(t, forced(t, "CoTenantCrash")); n != 0 {
			t.Errorf("%d crash-loop hold records, want none: without the co-tenant's crash its own crash was a worker restart, and its whole-Instance rung is not spent", n)
		}
	})
	t.Run("the control: the same with its own crashes holds", func(t *testing.T) {
		if n := ctHolds(t, forced(t, v1alpha1.ReasonPartExited)); n != 1 {
			t.Errorf("%d crash-loop hold records, want 1", n)
		}
	})
}

// TestALadderWithNoCoTenantCrashHoldsAsBefore: a ladder none of whose restarts was a co-tenant's crash is judged as
// before, whatever its restarts' rungs: two whole-Instance restarts that a spent router rung forced (signal
// ProbeFailing), attemptsPerRung 2, and a third forced there: it is spent and exempts nothing, so its RestartLoop holds.
func TestALadderWithNoCoTenantCrashHoldsAsBefore(t *testing.T) {
	recent := []v1alpha1.InstanceRestart{
		{Part: v1alpha1.PartRouter, Generation: 1, Signal: v1alpha1.ReasonProbeFailing},
		{Part: v1alpha1.PartRouter, Generation: 2, Signal: v1alpha1.ReasonProbeFailing},
		{Part: v1alpha1.PartInstance, Generation: 1, Signal: v1alpha1.ReasonProbeFailing},
		{Part: v1alpha1.PartInstance, Generation: 2, Signal: v1alpha1.ReasonProbeFailing},
	}
	if coTenantExempt(recent, v1alpha1.PartInstance, v1alpha1.WorkerName(0), 2) {
		t.Errorf("a ladder with no CoTenantCrash restart is exempt from the hold; want it judged as before (spent, held)")
	}
}

// TestTheExemptionReplaysTheLadderAsItClimbed (HBEP-259, phase 1, Crashes are correlated, as ruled on D2's delta): the
// ladder judged without the co-tenant's crash keeps every restart that was not one on the rung it was forced to. With one
// attempt a rung: a throughput gate's retry after the worker rung was spent stays a worker restart, so the whole-Instance
// rung is not spent and the end holds nothing; and a whole-Instance restart that the spent router rung forced stays on
// the whole Instance's rung, so a forced whole-Instance failure spends it and the end holds.
func TestTheExemptionReplaysTheLadderAsItClimbed(t *testing.T) {
	w0 := v1alpha1.WorkerName(0)
	t.Run("a throughput gate's retry after the worker rung is spent stays a worker restart", func(t *testing.T) {
		recent := []v1alpha1.InstanceRestart{
			{Part: w0, Generation: 1, Signal: "CoTenantCrash"},
			{Part: v1alpha1.PartInstance, Generation: 1, Signal: v1alpha1.ReasonPartExited},
			{Part: w0, Generation: 2, Signal: "ThroughputMissed"},
		}
		if !coTenantExempt(recent, "", w0, 1) {
			t.Errorf("the ladder reads as spent without the co-tenant's crash; its whole-Instance restart would have been a worker restart, and the gate's retry is one")
		}
	})
	t.Run("a whole-Instance restart the spent router rung forced stays forced", func(t *testing.T) {
		recent := []v1alpha1.InstanceRestart{
			{Part: v1alpha1.PartRouter, Generation: 1, Signal: v1alpha1.ReasonProbeFailing},
			{Part: v1alpha1.PartInstance, Generation: 1, Signal: v1alpha1.ReasonProbeFailing},
			{Part: w0, Generation: 1, Signal: "CoTenantCrash"},
		}
		if coTenantExempt(recent, v1alpha1.PartInstance, w0, 1) {
			t.Errorf("a forced whole-Instance failure is exempt; the router-forced whole-Instance restart spent that rung without the co-tenant's crash")
		}
	})
}
