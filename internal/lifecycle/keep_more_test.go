package lifecycle

// Keep on failure's remaining Test plan cases (HBEP-7, Keep on failure), on the rig; see keep_test.go for the fixture.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// A failed replacement too close to its primary: on the handover timeline the replacement's job starts at 09:19:40, its
// drain start 11:09:40 is 1 h 19 min 20 s after its primary's (09:50:20), less than the lead an Instance needs (the
// 2 h 10 min drain window, the 30 min handover margin and the 1 h start timeout: 3 h 40 min). It fails qualification:
// its Allocation is released at once, not kept, since warm placement could never place the replacement's retry on it.
func TestKeepOnFailureAReplacementTooCloseToItsPrimary(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = twoFirstOK(func() afake.Engine { return failingQualify(0) })
	p := hoStart(k.rig, nil)
	k.batch.Enqueue(pfake.Script{}) // the replacement's job starts at once; every later one waits
	k.queueEverythingLater()
	var repl, alloc string
	hoStepTo(k.rig, hoT(9, 25, 0), 10*time.Second, func() {
		for _, in := range k.instances(hoMD) {
			if in.Name != p.Name && ended(&in) && repl == "" {
				repl, alloc = in.Name, in.Spec.AllocationRef.Name
			}
		}
	})
	if repl == "" {
		t.Fatal("the replacement never failed by 09:25")
	}
	if r := k.instance(repl).Status.EndReason; r != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("the replacement ended %q, want QualificationFailed", r)
	}
	if cause, gone := k.released(alloc); !gone || !strings.Contains(cause, "failed: QualificationFailed") || k.mark(alloc) != "" {
		t.Errorf("the replacement's Allocation %s: released %v, cause %q, mark %q; want released at once, unmarked", alloc, gone, cause, k.mark(alloc))
	}
}

// Never kept: a VerificationFailed for a workload that doesn't fit (the engine resolves a 4096-token context the spec
// does not set), which stops its class, has its Allocation released at once.
func TestKeepOnFailureNeverKeptAShapeThatDoesNotFit(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = func(string) afake.Engine { return afake.Engine{Verify: afake.VerifyMaxModelLen("4096")} }
	md := mdSpec(hoMD)
	md.Spec.Source.Served.Flags = nil
	k.create(md)
	k.startedJobs(1)
	k.queueEverythingLater()
	alloc := k.instances(hoMD)[0].Spec.AllocationRef.Name
	startUntil(k.rig, hoMD, 10*time.Minute, "the Instance ended", func() bool { return ended(&k.instances(hoMD)[0]) })
	if r := k.instances(hoMD)[0].Status.EndReason; r != v1alpha1.ReasonVerificationFailed {
		t.Fatalf("the Instance ended %q, want VerificationFailed", r)
	}
	if _, gone := k.released(alloc); !gone || k.mark(alloc) != "" {
		t.Errorf("Allocation %s released %v, mark %q: a fault of the spec is never kept", alloc, gone, k.mark(alloc))
	}
}

// The idle limit is the failure's: the second Instance's engine stages for 15 min, so it fails qualification at about
// 08:16, and its retry on the kept Allocation stages 15 min too. 10 min after the failure the count drops to 1 and the
// retry, not ready yet, drains cleanly. The kept Allocation is still released 1 h after the failure, naming idleLimit,
// not 1 h after the retry's end.
func TestKeepOnFailureTheIdleLimitIsTheFailures(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = twoFirstOK(func() afake.Engine {
		e := failingQualify(1)
		e.StagingDuration = 15 * time.Minute
		return e
	})
	md := mdSpec(hoMD)
	md.Spec.Instances = 2
	k.create(md)
	k.startedJobs(2)
	k.queueEverythingLater()
	var failed, alloc string
	startUntil(k.rig, hoMD, 30*time.Minute, "the second Instance failed", func() bool {
		for _, in := range k.instances(hoMD) {
			if ended(&in) {
				failed, alloc = in.Name, in.Spec.AllocationRef.Name
			}
		}
		return failed != ""
	})
	at := k.instance(failed).Status.EndTime.Time
	hoStepTo(k.rig, at.Add(10*time.Minute), time.Minute, nil)
	on := k.onAlloc(alloc, failed)
	if len(on) != 1 || k.instance(on[0]).Status.Phase == v1alpha1.InstanceReady || ended(k.instance(on[0])) {
		t.Fatalf("Instances on the kept Allocation 10 min after the failure: %v, want one retry, staging", on)
	}
	retry := on[0]
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 1 })
	startUntil(k.rig, hoMD, 5*time.Minute, "the retry drained", func() bool { return ended(k.instance(retry)) })
	if in := k.instance(retry); in.Status.EndReason != v1alpha1.ReasonDrained || in.Status.ReadyTime != nil {
		t.Fatalf("the retry ended %q, ready %v: want drained before ready", in.Status.EndReason, in.Status.ReadyTime)
	}
	hoStepTo(k.rig, at.Add(59*time.Minute), time.Minute, func() {
		if _, gone := k.released(alloc); gone {
			t.Fatalf("Allocation %s released at %s, before 1 h after the failure", alloc, k.clock.Now().Format(time.TimeOnly))
		}
	})
	hoStepTo(k.rig, at.Add(61*time.Minute), 10*time.Second, nil)
	if cause, gone := k.released(alloc); !gone || !strings.Contains(cause, "keepOnFailure's idleLimit (1h0m0s)") {
		t.Errorf("released %v with cause %q, want released 1 h after the failure (%s), naming idleLimit", gone, cause, at.Format(time.TimeOnly))
	}
}

// A no-overlap successor: on a one-slot QOS the primary drains at its drain start (09:50:20) with a stream in flight and
// ends; its successor's Allocation is made after, and the successor fails its checkpoint's rehash twice (a staging or node
// fault that stops no class, and no crash-loop hold). With the predecessor gone no drain-start lead applies, so the
// Allocation is kept, and the deployment's next Instance is placed on it: with the one slot held, nothing else could be
// submitted.
func TestKeepOnFailureANoOverlapSuccessor(t *testing.T) {
	rg := noOverlapRig(t, oneSlotOpts(withBatchConfig(func(c *pfake.Config) { c.MaxSubmitPerUser, c.MaxGPUsPerUser = 1, 1 }))...)
	var mu sync.Mutex
	first := ""
	rg.engine = func(alloc string) afake.Engine {
		mu.Lock()
		defer mu.Unlock()
		if first == "" || first == alloc {
			first = alloc
			return streamEngine(noStreamFrom, noStreamTo)
		}
		return afake.Engine{Verify: afake.VerifyChangedFile("model.safetensors")}
	}
	var prov v1alpha1.Provider
	if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProvider}, &prov); err != nil {
		t.Fatal(err)
	}
	prov.Spec.KeepOnFailure = &v1alpha1.KeepOnFailure{}
	if err := rg.c.Update(rg.ctx, &prov); err != nil {
		t.Fatal(err)
	}
	p := noOverlapStart(rg)
	// Everything is read while it exists: the retry fails its rehash too (one engine per Allocation), so the kept
	// Allocation is released after it, and the tombstones go with it.
	var succ, alloc, mark string
	var succIn *v1alpha1.Instance
	var retried bool
	hoStepTo(rg, hoT(11, 0, 0), 10*time.Second, func() {
		for _, in := range rg.instances(hoMD) {
			if succ == "" && in.Name != p.Name && ended(&in) {
				succ, alloc, succIn = in.Name, in.Spec.AllocationRef.Name, in.DeepCopy()
				if a, ok := rg.allocation(alloc); ok && !allocReleased(rg, alloc) {
					mark = a.Annotations[v1alpha1.AnnotationKeptAfterFailure]
				}
			}
			if succ != "" && in.Name != succ && in.Name != p.Name && in.Spec.AllocationRef.Name == alloc {
				retried = true
			}
		}
	})
	if succ == "" {
		t.Fatal("no successor failed by 11:00")
	}
	if succIn.Status.EndReason != v1alpha1.ReasonVerificationFailed || succIn.Annotations[v1alpha1.AnnotationPredecessor] != p.Name {
		t.Fatalf("the successor %s ended %q, predecessor %q; want VerificationFailed, replacing %s", succ, succIn.Status.EndReason, succIn.Annotations[v1alpha1.AnnotationPredecessor], p.Name)
	}
	if mark == "" {
		t.Fatalf("the successor's Allocation %s was not kept: no mark when it failed", alloc)
	}
	if !retried {
		t.Error("no retry was placed on the kept Allocation")
	}
}

// The clear is level-triggered: the retry becomes ready while the write clearing the mark fails once; the next pass
// clears it, so a stale mark never releases the recovered Allocation at idleLimit.
func TestKeepOnFailureAFailedClearIsRetried(t *testing.T) {
	var failClear atomic.Int32
	log := newCauseLog()
	f := log.funcs()
	prevUpdate := f.Update
	f.Update = func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if a, ok := obj.(*v1alpha1.Allocation); ok && a.Annotations[v1alpha1.AnnotationKeptAfterFailure] == "" {
			var stored v1alpha1.Allocation
			if cl.Get(ctx, client.ObjectKeyFromObject(a), &stored) == nil && stored.Annotations[v1alpha1.AnnotationKeptAfterFailure] != "" && failClear.Add(-1) >= 0 {
				return errors.New("injected: the write clearing the kept-after-failure mark fails")
			}
		}
		if prevUpdate != nil {
			return prevUpdate(ctx, cl, obj, opts...)
		}
		return cl.Update(ctx, obj, opts...)
	}
	rg := newRig(t, withMaxTime(4*time.Hour), withInterceptors(f))
	k := &kfRig{rig: rg, log: log}
	k.arm(nil, nil)
	failClear.Store(1)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(1) }, nil)
	var readyAt time.Time
	startUntil(k.rig, hoMD, 10*time.Minute, "the retry ready", func() bool {
		for _, n := range k.onAlloc(alloc, failed) {
			if in := k.instance(n); in.Status.Phase == v1alpha1.InstanceReady {
				readyAt = in.Status.ReadyTime.Time
				return true
			}
		}
		return false
	})
	if failClear.Load() >= 0 {
		t.Fatal("the clear's write was never attempted: the row needs it to fail once")
	}
	k.run(30*time.Second, startTick)
	if m := k.mark(alloc); m != "" {
		t.Errorf("the mark is %q after the retry became ready at %s and the failed clear, want it cleared by a later pass", m, readyAt.Format(time.TimeOnly))
	}
	_ = interceptor.Funcs{}
}

// The setting removed (HBEP-7, Keep on failure, The mark, as amended by #872): a kept Allocation (the ID held, so nothing
// is placed) whose Provider then drops keepOnFailure follows its own retention at once, and its mark is cleared. Under
// ReleaseWhenIdle with a 5 min idle limit it is released then, idle for longer than that; under Keep it stays, unmarked.
func TestKeepOnFailureTheSettingRemoved(t *testing.T) {
	for _, c := range []struct {
		name    string
		policy  *v1alpha1.RetentionPolicy
		release bool
	}{
		{"ReleaseWhenIdle, 5 min", &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionReleaseWhenIdle, IdleLimit: dur(5 * time.Minute)}, true},
		{"Keep", nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			k := newKfRig(t)
			k.arm(nil, nil)
			k.engine = func(string) afake.Engine { return failingQualify(0) }
			md := mdSpec(hoMD)
			md.Spec.RetentionPolicy = c.policy
			k.create(md)
			k.startedJobs(1)
			k.queueEverythingLater()
			startUntil(k.rig, hoMD, 10*time.Minute, "the Instance failed", func() bool { return ended(&k.instances(hoMD)[0]) })
			in := k.instances(hoMD)[0]
			alloc, at := in.Spec.AllocationRef.Name, in.Status.EndTime.Time
			hoStepTo(k.rig, at.Add(10*time.Minute), time.Minute, nil)
			if _, gone := k.released(alloc); gone || k.mark(alloc) == "" {
				t.Fatalf("10 min after the failure Allocation %s is released %v, mark %q; want it kept (the idle limit is 1 h)", alloc, gone, k.mark(alloc))
			}
			var p v1alpha1.Provider
			if err := k.c.Get(k.ctx, client.ObjectKey{Name: rigProvider}, &p); err != nil {
				t.Fatal(err)
			}
			p.Spec.KeepOnFailure = nil
			if err := k.c.Update(k.ctx, &p); err != nil {
				t.Fatal(err)
			}
			k.run(30*time.Second, startTick)
			cause, gone := k.released(alloc)
			switch {
			case c.release && (!gone || !strings.Contains(cause, "released when idle")):
				t.Errorf("released %v with cause %q, want released by its own idle limit at once", gone, cause)
			case !c.release && (gone || k.mark(alloc) != ""):
				t.Errorf("released %v, mark %q: under Keep it stays, its mark cleared", gone, k.mark(alloc))
			}
		})
	}
}
