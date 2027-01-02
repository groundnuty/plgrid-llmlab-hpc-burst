package lifecycle

// A first start's staging on the ModelDeployment's Progressing message (HBEP-7, Events and conditions, Progressing;
// amended 2027-01-02): each Instance in starting or verifying whose fresh report, from its registered agent instance,
// shows its staging in progress is named, with what the checkpoint's bytes show and the time since its start
// instruction or its latest restart. The expected messages are literal text, never built with the note's own code, and
// each wait is on state the note does not make (the agent's last report, the Instance's fields), so a wrong note fails an
// assertion, not a wait.

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// The checkpoint's bytes the agent doubles report: 6.1 GiB of 15.2 GiB, each away from a rounding edge.
const (
	stgDone  = int64(6_550_000_000)  // 6.1002 GiB
	stgTotal = int64(16_320_000_000) // 15.1992 GiB
)

// stgPath is a path-like string an agent's message could carry; no note may show it.
const stgPath = "/scratch/example-user/alloc/hb-example-0a1b/tmp"

// stgBytes is staging with the checkpoint's bytes and their total, and a message that names a path.
func stgBytes(time.Duration) agentapi.Staging {
	return agentapi.Staging{BytesDone: stgDone, BytesTotal: stgTotal, Message: "downloading into " + stgPath}
}

// stgRig is a rig whose agents stage for an hour, with what progress gives, and a deployment "md" of n Instances.
func stgRig(t *testing.T, n int32, progress func(time.Duration) agentapi.Staging, opts ...rigOption) *rig {
	t.Helper()
	rg := newRig(t, opts...)
	rg.engine = func(string) afake.Engine {
		return afake.Engine{StagingDuration: time.Hour, StagingProgress: progress}
	}
	md := mdSpec("md")
	md.Spec.Instances = n
	rg.create(md)
	return rg
}

// stgUntil steps until the deployment has n Instances, each with its start instruction and an agent whose last report,
// sent in the same Step as the pass, shows the Instance's staging in progress.
func stgUntil(rg *rig, n int) []v1alpha1.Instance {
	rg.t.Helper()
	var ins []v1alpha1.Instance
	startUntil(rg, "md", 30*time.Minute, "every Instance's agent reporting its staging in progress", func() bool {
		ins = rg.instances("md")
		if len(ins) != n {
			return false
		}
		for _, in := range ins {
			if in.Status.StartInstructionTime == nil || !stgReports(rg, in) {
				return false
			}
		}
		return true
	})
	return ins
}

// stgReports is whether the agent of the Instance's Allocation last reported the Instance's staging in progress.
func stgReports(rg *rig, in v1alpha1.Instance) bool {
	ra, ok := rg.agents[in.Spec.AllocationRef.Name]
	if !ok {
		return false
	}
	rep, ok := ra.agent.LastReport()
	return ok && rep.Instance != nil && rep.Instance.UID == string(in.UID) && rep.Instance.Staging != nil &&
		rep.Instance.Staging.Phase == agentapi.StagingInProgress
}

// stgStepTo steps the rig, every agent reporting in each Step, until its clock reads at.
func stgStepTo(rg *rig, at time.Time) {
	rg.t.Helper()
	for rg.clock.Now().Before(at) {
		rg.clock.Advance(min(startTick, at.Sub(rg.clock.Now())))
		rg.Step()
	}
	if !rg.clock.Now().Equal(at) {
		rg.t.Fatalf("the clock reads %s, past %s", rg.clock.Now().Format(time.RFC3339), at.Format(time.RFC3339))
	}
}

// stgProgressing is the deployment's Progressing message, which must be True with reason Provisioning.
func stgProgressing(rg *rig) string {
	rg.t.Helper()
	c := rg.condition("md", v1alpha1.ConditionProgressing)
	if c.Status != metav1.ConditionTrue || c.Reason != v1alpha1.ReasonProvisioning {
		rg.t.Fatalf("Progressing = %s/%s %q, want True/Provisioning", c.Status, c.Reason, c.Message)
	}
	return c.Message
}

// stgAt steps the single Instance of "md" to 7m12s after its start instruction, and returns its name.
func stgAt(rg *rig) string {
	rg.t.Helper()
	in := stgUntil(rg, 1)[0]
	stgStepTo(rg, in.Status.StartInstructionTime.Add(7*time.Minute+12*time.Second))
	if !stgReports(rg, in) {
		rg.t.Fatal("the agent's last report no longer shows the staging in progress; the case proves nothing")
	}
	return in.Name
}

// TestProgressingNamesAStagingsCheckpointBytesOfItsTotal: 7m12s after its start instruction, an Instance whose agent
// reports 6.1 GiB of 15.2 GiB is named with both, and with the time from its start instruction, neither from its creation
// nor from the report. The agent's message, which names a path, is not copied.
func TestProgressingNamesAStagingsCheckpointBytesOfItsTotal(t *testing.T) {
	rg := stgRig(t, 1, stgBytes)
	name := stgAt(rg)
	want := "1 Instances live, 0 ready, 1 desired; " + name + ": staging: checkpoint 6.1 GiB of 15.2 GiB downloaded, 7m12s since the start instruction"
	if got := stgProgressing(rg); got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
}

// TestProgressingNamesStagingBytesWithNoTotalAsNotYetKnown: with no total from the agent the note says so and guesses
// none: never "of 0 B".
func TestProgressingNamesStagingBytesWithNoTotalAsNotYetKnown(t *testing.T) {
	rg := stgRig(t, 1, func(time.Duration) agentapi.Staging { return agentapi.Staging{BytesDone: stgDone} })
	name := stgAt(rg)
	got := stgProgressing(rg)
	want := "1 Instances live, 0 ready, 1 desired; " + name + ": staging: checkpoint 6.1 GiB downloaded, total not yet known, 7m12s since the start instruction"
	if got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
	if strings.Contains(got, " of ") {
		t.Errorf("Progressing's message %q names a total the agent did not report", got)
	}
}

// TestProgressingNamesAStagingWithNoBytesYetAndNoStep: while the agent reports no bytes, whatever it says, the note
// claims no step: its message, the image build's with the image and a path, is neither copied nor read.
func TestProgressingNamesAStagingWithNoBytesYetAndNoStep(t *testing.T) {
	rg := stgRig(t, 1, func(time.Duration) agentapi.Staging {
		return agentapi.Staging{Message: "building image docker.io/vllm/vllm-openai@" + rigDigest + " in " + stgPath}
	})
	name := stgAt(rg)
	got := stgProgressing(rg)
	want := "1 Instances live, 0 ready, 1 desired; " + name + ": staging: preparing the image or the file list, no checkpoint bytes yet, 7m12s since the start instruction"
	if got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
}

// TestProgressingNamesAnOlderAgentsBareStagingAsNoBytesYet: an agent that reports only the phase, as an older one does
// (the stock fake), gets the same note: no bytes yet, no step claimed.
func TestProgressingNamesAnOlderAgentsBareStagingAsNoBytesYet(t *testing.T) {
	rg := stgRig(t, 1, nil)
	name := stgAt(rg)
	if rep, _ := rg.agentOf(rg.instances("md")[0].Spec.AllocationRef.Name).agent.LastReport(); *rep.Instance.Staging != (agentapi.Staging{Phase: agentapi.StagingInProgress}) {
		t.Fatalf("the agent's staging %+v, want the bare phase; the case proves nothing", *rep.Instance.Staging)
	}
	want := "1 Instances live, 0 ready, 1 desired; " + name + ": staging: preparing the image or the file list, no checkpoint bytes yet, 7m12s since the start instruction"
	if got := stgProgressing(rg); got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
}

// TestProgressingNeverShowsTheAgentsStagingText: a message that names a path, with bytes and without, never reaches
// Progressing, in whole or in part.
func TestProgressingNeverShowsTheAgentsStagingText(t *testing.T) {
	rg := stgRig(t, 1, func(elapsed time.Duration) agentapi.Staging {
		s := agentapi.Staging{Message: "pulling into " + stgPath + " (the job's $TMPDIR)"}
		if elapsed >= 5*time.Minute {
			s.BytesDone, s.BytesTotal = stgDone, stgTotal
		}
		return s
	})
	in := stgUntil(rg, 1)[0]
	seen := map[string]bool{}
	for end := in.Status.StartInstructionTime.Add(10 * time.Minute); rg.clock.Now().Before(end); {
		startStep(rg, "md", startTick)
		got := stgProgressing(rg)
		for _, bit := range []string{"/scratch", "example-user", "TMPDIR", "pulling"} {
			if strings.Contains(got, bit) {
				t.Fatalf("Progressing's message %q carries the agent's text (%q)", got, bit)
			}
		}
		switch {
		case strings.Contains(got, in.Name+": staging: preparing the image or the file list, no checkpoint bytes yet, "):
			seen["no bytes"] = true
		case strings.Contains(got, in.Name+": staging: checkpoint 6.1 GiB of 15.2 GiB downloaded, "):
			seen["bytes"] = true
		}
	}
	if !seen["no bytes"] || !seen["bytes"] {
		t.Fatalf("the notes seen %v, want both the no-bytes and the bytes note; the case proves nothing", seen)
	}
}

// TestProgressingDropsTheNoteOnceStagingIsDone: once the agent reports its staging done, while the worker still starts,
// the message is the counts alone.
func TestProgressingDropsTheNoteOnceStagingIsDone(t *testing.T) {
	rg := newRig(t)
	rg.engine = func(string) afake.Engine {
		return afake.Engine{StagingDuration: 5 * time.Minute, StagingProgress: stgBytes, StartDelay: 30 * time.Minute}
	}
	rg.create(mdSpec("md"))
	in := stgUntil(rg, 1)[0]
	startStep(rg, "md", startTick)
	if got := stgProgressing(rg); !strings.Contains(got, in.Name+": staging: ") {
		t.Fatalf("Progressing's message %q while the agent stages names no staging; the case proves nothing", got)
	}
	ag := rg.agentOf(in.Spec.AllocationRef.Name).agent
	startUntil(rg, "md", 10*time.Minute, "the agent reporting its staging done", func() bool {
		rep, ok := ag.LastReport()
		return ok && rep.Instance != nil && rep.Instance.Staging != nil && rep.Instance.Staging.Phase == agentapi.StagingDone
	})
	for i := 0; i < 3; i++ {
		if ph := rg.instance(in.Name).Status.Phase; ph != v1alpha1.InstanceStarting && ph != v1alpha1.InstanceVerifying {
			t.Fatalf("the Instance is %s, want starting or verifying; the case proves nothing", ph)
		}
		if got, want := stgProgressing(rg), "1 Instances live, 0 ready, 1 desired"; got != want {
			t.Fatalf("Progressing's message after the staging is done %q, want %q", got, want)
		}
		startStep(rg, "md", startTick)
	}
}

// TestProgressingShowsNoNoteFromASilentAgent: the agent falls silent while it stages. Its last report, still kept,
// stops being named once health.agentTimeout has passed since it came.
func TestProgressingShowsNoNoteFromASilentAgent(t *testing.T) {
	rg := stgRig(t, 1, stgBytes)
	in := stgUntil(rg, 1)[0]
	startStep(rg, "md", startTick)
	if got := stgProgressing(rg); !strings.Contains(got, in.Name+": staging: ") {
		t.Fatalf("Progressing's message %q while the agent reports names no staging; the case proves nothing", got)
	}
	ag := rg.agentOf(in.Spec.AllocationRef.Name).agent
	ag.Silence(true)
	alloc, _ := rg.allocation(in.Spec.AllocationRef.Name)
	_, last, _ := rg.backend.latest(alloc.UID)
	stgStepTo(rg, last.Add(2*time.Minute)) // the profile's agentTimeout, the default
	rep, _, from := rg.backend.latest(alloc.UID)
	ir := instanceReportOf(rep, string(in.UID))
	if ir == nil || ir.Staging == nil || ir.Staging.Phase != agentapi.StagingInProgress || from != rg.instance(in.Name).Status.Agent.AgentInstanceID {
		t.Fatalf("the kept report %+v from %q, want the registered agent's staging in progress; the case proves nothing", ir, from)
	}
	if got, want := stgProgressing(rg), "1 Instances live, 0 ready, 1 desired"; got != want {
		t.Fatalf("Progressing's message %s after the last report %q, want %q", rg.clock.Now().Sub(last), got, want)
	}
}

// TestProgressingShowsNoNoteFromAReportOlderThanAgentTimeoutWithinTheRestartGrace: after the controller's restart no
// agent is judged unreachable within its grace, one long poll and one report interval (45 s), so with an agentTimeout of
// 20 s a report 30 s old leaves AgentUnreachable False. It is not fresh all the same, and is not named.
func TestProgressingShowsNoNoteFromAReportOlderThanAgentTimeoutWithinTheRestartGrace(t *testing.T) {
	rg := stgRig(t, 1, stgBytes, withProfile(func(p *v1alpha1.PlatformProfileSpec) {
		p.Health = &v1alpha1.HealthThresholds{AgentTimeout: dur(20 * time.Second)}
	}))
	in := stgUntil(rg, 1)[0]
	rg.restartController()
	startStep(rg, "md", startTick) // the agent registers again and reports; the new controller's first pass
	startStep(rg, "md", startTick)
	if got := stgProgressing(rg); !strings.Contains(got, in.Name+": staging: ") {
		t.Fatalf("Progressing's message %q after the restart names no staging; the case proves nothing", got)
	}
	ag := rg.agentOf(in.Spec.AllocationRef.Name).agent
	ag.Silence(true)
	alloc, _ := rg.allocation(in.Spec.AllocationRef.Name)
	_, last, _ := rg.backend.latest(alloc.UID)
	stgStepTo(rg, last.Add(30*time.Second))
	if rg.clock.Now().Sub(rg.r.mem.started) >= agentGrace {
		t.Fatalf("%s since the controller's start, not within its grace; the case proves nothing", rg.clock.Now().Sub(rg.r.mem.started))
	}
	if c := startStatus(rg.instance(in.Name).Status.Conditions, v1alpha1.ConditionAgentUnreachable); c != "False" {
		t.Fatalf("AgentUnreachable = %q, want False within the restart grace; the case proves nothing", c)
	}
	if got, want := stgProgressing(rg), "1 Instances live, 0 ready, 1 desired"; got != want {
		t.Fatalf("Progressing's message with a report 30 s old and an agentTimeout of 20 s %q, want %q", got, want)
	}
}

// TestProgressingShowsNoNoteFromAPreviousAgentInstance: the kept report, fresh and showing the staging in progress, is
// from an agent instance other than the one the Instance is registered with now, and is not named. A second execution
// of the same job would end the Instance Requeued first (running), so the new instance here runs another job, with no
// higher restart count, and the Instance stays starting.
func TestProgressingShowsNoNoteFromAPreviousAgentInstance(t *testing.T) {
	rg := stgRig(t, 1, stgBytes)
	in := stgUntil(rg, 1)[0]
	startStep(rg, "md", startTick)
	if got := stgProgressing(rg); !strings.Contains(got, in.Name+": staging: ") {
		t.Fatalf("Progressing's message %q while the agent reports names no staging; the case proves nothing", got)
	}
	ra := rg.agentOf(in.Spec.AllocationRef.Name)
	ra.agent.Silence(true)
	alloc, _ := rg.allocation(in.Spec.AllocationRef.Name)
	old := rg.instance(in.Name).Status.Agent.AgentInstanceID
	newID, err := agentapi.NewAgentInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rg.backend.Register(rg.ctx, agentapi.Caller{Namespace: rigNS, Allocation: alloc.Name, AllocationUID: string(alloc.UID), AgentInstanceID: newID, JobID: "other-job"},
		agentapi.RegisterRequest{Node: "node-b", CPUArch: rigArch}); err != nil {
		t.Fatal(err)
	}
	cur := rg.instance(in.Name)
	cur.Status.Agent.AgentInstanceID, cur.Status.Agent.JobID = newID, "other-job"
	if err := rg.c.Status().Update(rg.ctx, cur); err != nil {
		t.Fatal(err)
	}
	rg.clock.Advance(startTick)
	rg.Step()
	rep, at, from := rg.backend.latest(alloc.UID)
	ir := instanceReportOf(rep, string(in.UID))
	if ir == nil || ir.Staging == nil || ir.Staging.Phase != agentapi.StagingInProgress || from != old || rg.clock.Now().Sub(at) >= 2*time.Minute {
		t.Fatalf("the kept report %+v from %q at %s, want the previous agent's staging in progress, fresh; the case proves nothing", ir, from, at)
	}
	if st := rg.instance(in.Name).Status; st.Phase != v1alpha1.InstanceStarting || st.Agent.AgentInstanceID != newID {
		t.Fatalf("the Instance is %s registered with %q, want starting with the new agent instance; the case proves nothing", st.Phase, st.Agent.AgentInstanceID)
	}
	if got, want := stgProgressing(rg), "1 Instances live, 0 ready, 1 desired"; got != want {
		t.Fatalf("Progressing's message with the previous agent instance's report %q, want %q", got, want)
	}
}

// TestProgressingTimesARestagingFromItsRestart: a failed staging takes the whole-Instance rung, and the agent stages
// again. The note counts from the restart, not from the start instruction, and says so.
func TestProgressingTimesARestagingFromItsRestart(t *testing.T) {
	rg := newRig(t)
	rg.engine = func(string) afake.Engine {
		return afake.Engine{StagingDuration: 10 * time.Minute, StagingError: "no space left on " + stgPath, StagingProgress: stgBytes}
	}
	rg.create(mdSpec("md"))
	in := stgUntil(rg, 1)[0]
	var restart time.Time
	startUntil(rg, "md", 30*time.Minute, "a whole-Instance restart and the agent staging again", func() bool {
		cur := rg.instance(in.Name)
		r := cur.Status.Restarts
		if len(r) != 1 || r[0].Part != v1alpha1.PartInstance || !stgReports(rg, *cur) {
			return false
		}
		restart = r[0].Time.Time
		return true
	})
	if !restart.After(in.Status.StartInstructionTime.Time) {
		t.Fatalf("the restart at %s is not after the start instruction at %s; the case proves nothing", restart, in.Status.StartInstructionTime)
	}
	stgStepTo(rg, restart.Add(90*time.Second))
	want := "1 Instances live, 0 ready, 1 desired; " + in.Name + ": staging: checkpoint 6.1 GiB of 15.2 GiB downloaded, 1m30s since the restart"
	if got := stgProgressing(rg); got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
}

// TestProgressingsNoteWritesNothingToTheInstance: the note's time moves at every pass, and the deployment's message with
// it, while the Instance's resourceVersion does not: the note is no write of the Instance's.
func TestProgressingsNoteWritesNothingToTheInstance(t *testing.T) {
	rg := stgRig(t, 1, stgBytes)
	in := stgUntil(rg, 1)[0]
	startStep(rg, "md", startTick) // TunnelConnected and AgentUnreachable settle
	startStep(rg, "md", startTick)
	rv, msg := rg.instance(in.Name).ResourceVersion, stgProgressing(rg)
	rg.clock.Advance(15 * time.Second)
	rg.Step()
	rv2, msg2 := rg.instance(in.Name).ResourceVersion, stgProgressing(rg)
	if msg == msg2 || !strings.Contains(msg, in.Name+": staging: ") || !strings.Contains(msg2, in.Name+": staging: ") {
		t.Fatalf("Progressing's messages %q then %q, want two different staging notes; the case proves nothing", msg, msg2)
	}
	if rv != rv2 {
		t.Fatalf("the Instance's resourceVersion moved from %s to %s while only the note's time changed", rv, rv2)
	}
}

// TestProgressingNamesAStagingInstanceOfTwoWorkers: an Instance of two workers stages once for both, and is named.
func TestProgressingNamesAStagingInstanceOfTwoWorkers(t *testing.T) {
	rg, _ := twoWorkersRigWith(t, afake.Engine{StagingDuration: time.Hour, StagingProgress: stgBytes}, nil)
	in := stgUntil(rg, 1)[0]
	if !several(&in) {
		t.Fatal("the Instance runs one worker; the case proves nothing")
	}
	stgStepTo(rg, in.Status.StartInstructionTime.Add(3*time.Minute))
	want := "1 Instances live, 0 ready, 1 desired; " + in.Name + ": staging: checkpoint 6.1 GiB of 15.2 GiB downloaded, 3m0s since the start instruction"
	if got := stgProgressing(rg); got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
}

// TestProgressingNamesAtMostFiveStagingInstances: seven Instances staging: the first five, in the Instances' order, are
// named, and the other two counted.
func TestProgressingNamesAtMostFiveStagingInstances(t *testing.T) {
	rg := stgRig(t, 7, stgBytes)
	ins := stgUntil(rg, 7)
	at := ins[0].Status.StartInstructionTime.Time
	for _, in := range ins {
		if in.Status.StartInstructionTime.After(at) {
			at = in.Status.StartInstructionTime.Time
		}
	}
	stgStepTo(rg, at.Add(2*time.Minute))
	var notes []string
	for _, in := range ins[:5] {
		notes = append(notes, in.Name+": staging: checkpoint 6.1 GiB of 15.2 GiB downloaded, "+rg.clock.Now().Sub(in.Status.StartInstructionTime.Time).String()+" since the start instruction")
	}
	want := "7 Instances live, 0 ready, 7 desired; " + strings.Join(notes, "; ") + "; 2 more Instances staging"
	if got := stgProgressing(rg); got != want {
		t.Fatalf("Progressing's message\n got %q\nwant %q", got, want)
	}
	for _, in := range ins[5:] {
		if !stgReports(rg, in) {
			t.Fatalf("Instance %s's agent no longer reports its staging; the case proves nothing", in.Name)
		}
	}
}
