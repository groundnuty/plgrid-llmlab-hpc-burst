package lifecycle

// The fair-share cap's rows from the Gemini Carbon review of #867 (HBEP-7, Fair yielding; its Test plan row), on the
// handover timeline of handover_test.go (the primary ready at 08:01:10, its replacement made at 09:19:30 and ready at
// 09:20:30, the natural drain start 09:50:20).

import (
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// fsNotDrainedBy fails unless the Instance is still ready at every step up to by.
func fsNotDrainedBy(t *testing.T, rg *rig, name string, by time.Time, why string) {
	t.Helper()
	hoStepTo(rg, by, time.Minute, func() {
		if ph := hoPhase(rg, name); ph != v1alpha1.InstanceReady {
			t.Fatalf("at %s Instance %s is %s: %s", rg.clock.Now().Format(time.TimeOnly), name, ph, why)
		}
	})
}

// Step 1 end to end: an empty warm Allocation first. Three primaries are made; the count drops to 2 at 08:10 and to 1
// at 08:20, so two empty warm Allocations are kept, idle since about 08:10 and 08:20. With the cap at 3 GPUs, the
// overlap (09:19:40) makes us 1 over: the warm Allocation idle longest is released with the cap's cause, the other is
// kept, and the primary is not drained.
func TestFairShareRigReleasesTheEmptyWarmAllocationFirst(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	md := mdSpec(hoMD)
	md.Spec.Instances = 3
	md.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{ReleaseForFairShare: true}
	rg.create(md)
	hoStepTo(rg, hoT(8, 5, 0), 10*time.Second, nil)
	if n := rg.readyCount(hoMD); n != 3 {
		t.Fatalf("%d ready at 08:05, want 3", n)
	}
	emptied := func() map[string]bool {
		out := map[string]bool{}
		for _, in := range rg.instances(hoMD) {
			if ended(&in) {
				out[in.Spec.AllocationRef.Name] = true
			}
		}
		return out
	}
	rg.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 2 })
	hoStepTo(rg, hoT(8, 10, 0), 10*time.Second, nil)
	first := emptied()
	rg.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 1 })
	hoStepTo(rg, hoT(8, 20, 0), 10*time.Second, nil)
	var older, newer string
	for a := range emptied() {
		if first[a] {
			older = a
		} else {
			newer = a
		}
	}
	if older == "" || newer == "" || allocReleased(rg, older) || allocReleased(rg, newer) {
		t.Fatalf("warm Allocations older %q newer %q (released %v %v): the row needs two kept", older, newer, allocReleased(rg, older), allocReleased(rg, newer))
	}
	var primary string
	for _, in := range rg.liveInstances(hoMD) {
		primary = in.Name
	}
	fsArm(rg, 3, "60m")
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	fsNotDrainedBy(t, rg, primary, hoT(9, 30, 0), "an empty warm Allocation goes first")
	if !allocReleased(rg, older) {
		t.Fatalf("the warm Allocation idle longest, %s, is not released", older)
	}
	if a, ok := rg.allocation(older); ok && a.Annotations[v1alpha1.AnnotationReleaseCause] != fsLitCause {
		t.Errorf("release cause %q, want %q", a.Annotations[v1alpha1.AnnotationReleaseCause], fsLitCause)
	}
	if allocReleased(rg, newer) {
		t.Errorf("the newer warm Allocation %s was released too: one GPU over takes one step", newer)
	}
}

// A marked Allocation is never warm capacity: under ReleaseWhenIdle (its idle limit 2 h) without releaseForFairShare,
// the primary drained early leaves its marked Allocation running and empty; a primary needed then gets a new job, never
// that Allocation.
func TestFairShareRigAMarkedAllocationIsNeverWarm(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	rg.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) {
		m.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionReleaseWhenIdle, IdleLimit: dur(2 * time.Hour)}
	})
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	alloc := p.Spec.AllocationRef.Name
	hoStepTo(rg, hoT(9, 25, 0), 10*time.Second, nil)
	a, ok := rg.allocation(alloc)
	if !ok || a.Annotations[v1alpha1.AnnotationFairShareStep] == "" || allocReleased(rg, alloc) {
		t.Fatalf("the drained primary's Allocation %s: found %v, mark %q, released %v; want it marked and kept by its idle limit", alloc, ok, a.Annotations[v1alpha1.AnnotationFairShareStep], allocReleased(rg, alloc))
	}
	jobs := rg.submissions()
	rg.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 2 })
	// Every Instance is read, ended ones included: one placed on the marked Allocation could be drained again, and end,
	// before a check of the live ones alone.
	hoStepTo(rg, hoT(9, 27, 0), 10*time.Second, func() {
		for _, in := range rg.instances(hoMD) {
			if in.Name != p.Name && in.Spec.AllocationRef.Name == alloc {
				t.Fatalf("Instance %s was placed on the marked Allocation %s", in.Name, alloc)
			}
		}
	})
	if rg.submissions() <= jobs {
		t.Errorf("%d submissions, want a new job for the new primary", rg.submissions())
	}
}

// A step cut short whose replacement stops serving is abandoned, never resumed: the controller dies right after it
// marks the primary's Allocation; while it is down the replacement's job ends; the restarted controller clears the mark
// and leaves the primary serving.
func TestFairShareRigResumeAbandonsWhenTheReplacementNoLongerServes(t *testing.T) {
	k := &hoKiller{}
	rg := newRig(t, withMaxTime(4*time.Hour), withInterceptors(k.funcs()))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	alloc := p.Spec.AllocationRef.Name
	k.arm(func(op string, obj client.Object) bool {
		a, ok := obj.(*v1alpha1.Allocation)
		return ok && op == "update" && a.Name == alloc && a.Annotations[v1alpha1.AnnotationFairShareStep] != ""
	})
	if !k.stepTo(rg, hoT(9, 25, 0), 10*time.Second) {
		t.Fatal("the controller never marked the primary's Allocation")
	}
	repl := hoRepl(rg, p.Name)
	if len(repl) != 1 {
		t.Fatalf("replacements %v at the death, want one", repl)
	}
	ra, _ := rg.allocation(repl[0].Spec.AllocationRef.Name)
	rg.batch.CancelExternally(allocJobID(ra))
	k.revive(rg)
	for range 2 {
		rg.clock.Advance(10 * time.Second)
		rg.Step()
	}
	if ph := hoPhase(rg, p.Name); ph != v1alpha1.InstanceReady {
		t.Fatalf("the primary is %s after the restart: its replacement no longer serves, so the step is abandoned", ph)
	}
	if a, _ := rg.allocation(alloc); a.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
		t.Errorf("Allocation %s keeps the mark %q, want it cleared with the step abandoned", alloc, a.Annotations[v1alpha1.AnnotationFairShareStep])
	}
}

// Unknown never caps, end to end: the platform's privateData lists jobs, or is absent, or the read fails: the Provider's
// ContentionUnknown names the cause, and the overlap's primary drains at its natural drain start, not before.
func TestFairShareRigUnknownNeverCaps(t *testing.T) {
	for _, c := range []struct {
		name   string
		pd     []string
		fail   bool
		reason string
	}{
		{"privateData lists jobs", []string{"jobs"}, false, v1alpha1.ReasonJobsHidden},
		{"privateData absent", nil, false, v1alpha1.ReasonPrivateDataUnknown},
		{"the read fails", []string{"none"}, true, v1alpha1.ReasonReadFailed},
	} {
		t.Run(c.name, func(t *testing.T) {
			rg := newRig(t, withMaxTime(4*time.Hour))
			p := hoStart(rg, nil)
			fsArm(rg, 1, "60m")
			rg.prov.PrivateData = c.pd
			if c.fail {
				rg.batch.FailPendingReads(errors.New("injected: the pending-queue read fails"))
			}
			fsOptIn(rg, hoMD, true)
			rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
			fsNotDrainedBy(t, rg, p.Name, hoT(9, 49, 0), "unknown contention never applies the cap")
			var prov v1alpha1.Provider
			if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProvider}, &prov); err != nil {
				t.Fatal(err)
			}
			var got string
			for _, cond := range prov.Status.Conditions {
				if cond.Type == v1alpha1.ConditionContentionUnknown && cond.Status == "True" {
					got = cond.Reason
				}
			}
			if got != c.reason {
				t.Errorf("ContentionUnknown's reason %q, want %q", got, c.reason)
			}
		})
	}
}

// The same login: (ii) a GPU job of the Provider's own login pending 2 h is never another user's, so with one GPU over
// nothing drains; (i) a running GPU job of the login that is not one of our Allocations is never counted, so 2 GPUs of
// ours under a cap of 2 drain nothing. Case (i) can't fail on the lifecycle rig by any plausible code: the count reads
// Allocations alone; it is kept as the Test plan's case, and the listing side is #858's.
func TestFairShareRigTheSameLogin(t *testing.T) {
	t.Run("a pending job of our own login", func(t *testing.T) {
		rg := newRig(t, withMaxTime(4*time.Hour))
		p := hoStart(rg, nil)
		fsArm(rg, 1, "60m")
		fsOptIn(rg, hoMD, true)
		rg.batch.SetPending(pfake.PendingSince(pfake.FakeLogin, 1, "Priority", hoT(7, 30, 0)))
		fsNotDrainedBy(t, rg, p.Name, hoT(9, 49, 0), "our own login's job is never another user's")
	})
	t.Run("a running job of the login that is not ours", func(t *testing.T) {
		rg := newRig(t, withMaxTime(4*time.Hour))
		p := hoStart(rg, nil)
		fsArm(rg, 2, "60m")
		fsOptIn(rg, hoMD, true)
		rg.batch.AddOutsideJob("outside", rigPartition, 1, 10*time.Hour)
		rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
		fsNotDrainedBy(t, rg, p.Name, hoT(9, 49, 0), "a job that is not one of our Allocations is not counted")
	})
}

// No holds: deployment q's job queues (10 h) while md's primary drains early: the cap neither cancels nor holds q's
// queued job, and its submission is unchanged.
func TestFairShareRigNoHolds(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	rg.batch.Enqueue(pfake.Script{QueueWait: 10 * time.Hour})
	rg.create(mdSpec("q"))
	hoStepTo(rg, hoT(8, 5, 0), 10*time.Second, nil)
	qa, ok := rg.allocation(rg.instances("q")[0].Spec.AllocationRef.Name)
	if !ok || qa.Status.AtProvider.Phase != v1alpha1.AllocationPending {
		t.Fatalf("q's Allocation %+v, want its job pending", qa.Status.AtProvider)
	}
	qjob, qsubmit := allocJobID(qa), qa.Status.AtProvider.SubmitTime.DeepCopy()
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	fsOptIn(rg, "q", true)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	hoStepTo(rg, hoT(9, 25, 0), 10*time.Second, nil)
	if n := len(fsEvents(rg, eventReplaced, v1alpha1.EventReasonEarlyHandover)); n != 1 {
		t.Fatalf("%d EarlyHandover events, want md's one", n)
	}
	if n := allocCount(rg.batch, "scancel", qjob); n != 0 {
		t.Errorf("q's queued job was cancelled %d times", n)
	}
	got, _ := rg.allocation(qa.Name)
	if got.Status.AtProvider.Phase != v1alpha1.AllocationPending || allocJobID(got) != qjob || qsubmit == nil || !got.Status.AtProvider.SubmitTime.Equal(qsubmit) {
		t.Errorf("q's Allocation %+v, want its job %s still pending, submitted at %v", got.Status.AtProvider, qjob, qsubmit)
	}
	_ = p
}

// A step in progress across a restart: two deployments, each with a ready overlap, 2 GPUs over a cap of 2. b's primary,
// the nearer drain, drains early with requests in flight until 09:45; the controller restarts at 09:40, mid-drain; a's
// primary is not drained while b's marked job runs; once it has left Running, a's primary drains early too.
func TestFairShareRigAStepInProgressAcrossARestart(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	var mu sync.Mutex
	var bFirst string
	rg.engine = func(alloc string) afake.Engine {
		mu.Lock()
		if bFirst == "" {
			bFirst = alloc // b's primary's Allocation, made first
		}
		busy := alloc == bFirst
		mu.Unlock()
		if !busy {
			return afake.Engine{}
		}
		return afake.Engine{Health: func(now time.Time, proc afake.Process) agentapi.Health {
			h := afake.DefaultHealth(now, proc)
			if !now.Before(hoT(9, 30, 0)) && now.Before(hoT(9, 45, 0)) {
				h.RunningRequests, h.GeneratedTokens = agentapi.Int64(4), agentapi.Int64(now.Unix())
			}
			return h
		}}
	}
	fsArm(rg, 2, "60m")
	pa, pb := fsTwoDeployments(t, rg)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	hoStepTo(rg, hoT(9, 37, 0), 10*time.Second, nil)
	if ph := hoPhase(rg, pb); ph != v1alpha1.InstanceDraining {
		t.Fatalf("b's primary is %s at 09:37, want draining early, its requests still in flight", ph)
	}
	hoStepTo(rg, hoT(9, 40, 0), 10*time.Second, nil)
	rg.restartController()
	fsNotDrainedBy(t, rg, pa, hoT(9, 44, 0), "a step is in progress while b's marked job runs, across the restart")
	// a's natural drain start is 09:55:20: a drain of a's primary by 09:50 is the cap's next step. The Instance is
	// deleted soon after it ends, so its drain is read while it exists.
	var aMarked bool
	hoStepTo(rg, hoT(9, 50, 0), 10*time.Second, func() {
		var in v1alpha1.Instance
		if rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: pa}, &in) == nil && in.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
			aMarked = true
		}
	})
	if !aMarked {
		t.Errorf("a's primary was not drained early by 09:50, after b's job left Running: want the next step taken")
	}
}

// The other deployment's pass requeues the step's owner: a's pass, which picks b's step, enqueues b, and b's pass from
// that queue drains b's primary.
func TestFairShareRigTheOwnerIsRequeued(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	fsArm(rg, 3, "60m")
	_, pb := fsTwoDeployments(t, rg)
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	rg.clock.Advance(40 * time.Second)
	if err := rg.prov.Sync(rg.ctx); err != nil {
		t.Fatal(err)
	}
	rg.syncAgents()
	// Recorded during a's pass alone: the agents' reports enqueue their deployments too, but not inside a pass.
	var mu sync.Mutex
	var queued []string
	rg.backend.Enqueue = func(k types.NamespacedName) {
		mu.Lock()
		defer mu.Unlock()
		queued = append(queued, k.String())
	}
	if _, err := rg.r.Reconcile(rg.ctx, reqOf("a")); err != nil {
		t.Fatal(err)
	}
	rg.backend.Enqueue = nil
	mu.Lock()
	got := append([]string(nil), queued...)
	mu.Unlock()
	sort.Strings(got)
	if want := []string{rigNS + "/b"}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("a's pass enqueued %v, want %v", got, want)
	}
	if _, err := rg.r.Reconcile(rg.ctx, reqOf("b")); err != nil {
		t.Fatal(err)
	}
	if ph := hoPhase(rg, pb); ph != v1alpha1.InstanceDraining && ph != v1alpha1.InstanceEnded {
		t.Errorf("b's primary is %s after its requeued pass, want it drained early", ph)
	}
}

// A Provider the deployment no longer allows still gets its step: md drops the rig's Provider from spec.providers after
// its overlap is ready; its pass still decides on that Provider, where its Allocations run, and drains its primary early.
// Otherwise every other pass would pick md's step and act on nothing.
func TestFairShareRigAProviderNoLongerAllowedStillTakesItsStep(t *testing.T) {
	rg := newRig(t, withMaxTime(4*time.Hour))
	p := hoStart(rg, nil)
	fsArm(rg, 1, "60m")
	fsOptIn(rg, hoMD, true)
	hoStepTo(rg, hoT(9, 22, 0), 10*time.Second, nil)
	if r := hoRepl(rg, p.Name); len(r) != 1 || rg.instance(r[0].Name).Status.Phase != v1alpha1.InstanceReady {
		t.Fatalf("replacements %v at 09:22, want one ready", r)
	}
	rg.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Providers.Names = []string{"another-provider"} })
	rg.batch.SetPending(pfake.PendingSince("other-login", 1, "Priority", hoT(8, 0, 0)))
	var drained bool
	hoStepTo(rg, hoT(9, 30, 0), 10*time.Second, func() {
		var in v1alpha1.Instance
		if rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: p.Name}, &in) == nil && in.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
			drained = true
		}
	})
	if !drained {
		t.Errorf("the primary on a Provider md no longer allows was never drained early")
	}
}

func reqOf(md string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: md}}
}
