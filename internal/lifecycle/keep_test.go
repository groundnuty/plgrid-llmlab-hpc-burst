package lifecycle

// Keep on failure (HBEP-7, Keep on failure; its Test plan row), on the rig. A Provider with keepOnFailure (idleLimit 1 h,
// maxRetries 1 unless a row says), a profile with no maxIdle, and a fake Slurm whose queue makes every later job wait
// 10 h, so a retry on the kept Allocation (no new submission) can't be mistaken for a new job that starts at once. Most
// rows run two Instances with the first ready, so the crash-loop hold (#837), which holds a deployment ID only while no
// Instance of it is ready, never holds the retry; the idle-limit rows use the hold on purpose. Every release is checked
// by the delete and the cause the store held, never by the mark alone.

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const (
	kfLitKept = "hpcburst.groundnuty.github.io/kept-after-failure"
)

type kfRig struct {
	*rig
	log *causeLog
}

func newKfRig(t *testing.T, opts ...rigOption) *kfRig {
	log := newCauseLog()
	rg := newRig(t, append([]rigOption{withMaxTime(4 * time.Hour), withInterceptors(log.funcs())}, opts...)...)
	return &kfRig{rig: rg, log: log}
}

// arm gives the rig's Provider keepOnFailure (nil values: the defaults).
func (k *kfRig) arm(idle *time.Duration, maxRetries *int32) {
	k.t.Helper()
	var p v1alpha1.Provider
	if err := k.c.Get(k.ctx, client.ObjectKey{Name: rigProvider}, &p); err != nil {
		k.t.Fatal(err)
	}
	kf := &v1alpha1.KeepOnFailure{MaxRetries: maxRetries}
	if idle != nil {
		kf.IdleLimit = dur(*idle)
	}
	p.Spec.KeepOnFailure = kf
	if err := k.c.Update(k.ctx, &p); err != nil {
		k.t.Fatal(err)
	}
}

// startedJobs waits until n of md's Allocations have a started job, so the queue scripts that follow apply only to
// later submissions.
func (k *kfRig) startedJobs(n int) {
	k.t.Helper()
	startUntil(k.rig, hoMD, 5*time.Minute, fmt.Sprintf("%d started jobs", n), func() bool {
		started := 0
		for _, a := range k.allocations(hoMD) {
			if a.Status.AtProvider.StartTime != nil {
				started++
			}
		}
		return started >= n
	})
}

// queueEverythingLater makes every job submitted from now wait 10 h in the queue.
func (k *kfRig) queueEverythingLater() {
	for range 8 {
		k.batch.Enqueue(pfake.Script{QueueWait: 10 * time.Hour})
	}
}

// failingQualify fails the health check of qualification; failTimes, when above 0, fails only that many qualifications
// of the engine (each start of an Instance on its Allocation qualifies once), then passes.
func failingQualify(failTimes int) afake.Engine {
	var mu sync.Mutex
	n := 0
	return afake.Engine{Qualify: func(i agentapi.DesiredInstance, r agentapi.QualifyRequest) agentapi.QualifyResult {
		q := afake.DefaultQualify(i, r)
		mu.Lock()
		n++
		fail := failTimes <= 0 || n <= failTimes
		mu.Unlock()
		if fail {
			for c := range q.Checks {
				if q.Checks[c].Name == agentapi.CheckHealth {
					q.Checks[c].Passed = false
				}
			}
		}
		return q
	}}
}

// twoFirstOK is an engine per Allocation: the first Allocation's runs well; every other one's is rest().
func twoFirstOK(rest func() afake.Engine) func(string) afake.Engine {
	var mu sync.Mutex
	first := ""
	engines := map[string]afake.Engine{}
	return func(alloc string) afake.Engine {
		mu.Lock()
		defer mu.Unlock()
		if first == "" {
			first = alloc
		}
		if alloc == first {
			return afake.Engine{}
		}
		if e, ok := engines[alloc]; ok {
			return e
		}
		e := rest()
		engines[alloc] = e
		return e
	}
}

// startTwo makes deployment md with two Instances, the first Allocation's engine sound and the second's rest(); it steps
// until the first is ready and the second has failed, and returns the failed Instance and its Allocation.
func (k *kfRig) startTwo(rest func() afake.Engine, mod func(*v1alpha1.ModelDeployment)) (failed, alloc string) {
	k.t.Helper()
	k.engine = twoFirstOK(rest)
	md := mdSpec(hoMD)
	md.Spec.Instances = 2
	if mod != nil {
		mod(md)
	}
	k.create(md)
	k.startedJobs(2)
	k.queueEverythingLater()
	startUntil(k.rig, hoMD, 10*time.Minute, "one ready and one failed", func() bool {
		for _, in := range k.instances(hoMD) {
			if ended(&in) {
				failed, alloc = in.Name, in.Spec.AllocationRef.Name
			}
		}
		return failed != "" && k.readyCount(hoMD) == 1
	})
	return failed, alloc
}

func (k *kfRig) mark(alloc string) string {
	a, ok := k.allocation(alloc)
	if !ok {
		return ""
	}
	return a.Annotations[kfLitKept]
}

func (k *kfRig) released(alloc string) (string, bool) {
	cause, deleted := k.log.deletedWith(alloc)
	return cause, deleted && allocReleased(k.rig, alloc)
}

// onAlloc lists every Instance ever placed on the Allocation but skip, ended ones included.
func (k *kfRig) onAlloc(alloc, skip string) []string {
	var out []string
	for _, in := range k.instances(hoMD) {
		if in.Name != skip && in.Spec.AllocationRef.Name == alloc {
			out = append(out, in.Name)
		}
	}
	return out
}

// Kept and retried, and success clears the mark: the second Instance fails qualification with its job running; its
// Allocation is not deleted and carries the mark with QualificationFailed, and the deployment's next Instance is placed on
// it with no new submission. That retry passes and becomes ready: the mark is cleared; when the retry later drains
// cleanly (the count lowered to 1), its Allocation follows its retention (Keep: kept), and the first failure's tombstone
// does not release it.
func TestKeepOnFailureKeptRetriedAndCleared(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(1) }, nil)
	if _, gone := k.released(alloc); gone {
		t.Fatalf("Allocation %s was released at the failure, want it kept", alloc)
	}
	if m := k.mark(alloc); !strings.Contains(m, `"reason":"QualificationFailed"`) {
		t.Fatalf("the mark is %q, want one with reason QualificationFailed", m)
	}
	jobs := k.submissions()
	startUntil(k.rig, hoMD, 10*time.Minute, "the retry ready on the kept Allocation", func() bool {
		for _, n := range k.onAlloc(alloc, failed) {
			if k.instance(n).Status.Phase == v1alpha1.InstanceReady {
				return true
			}
		}
		return false
	})
	if k.submissions() != jobs {
		t.Errorf("%d submissions, want %d: the retry goes on the kept Allocation", k.submissions(), jobs)
	}
	if m := k.mark(alloc); m != "" {
		t.Errorf("the mark is %q after the retry became ready, want it cleared", m)
	}
	retry := k.onAlloc(alloc, failed)[0]
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 1 })
	startUntil(k.rig, hoMD, 5*time.Minute, "one Instance drained", func() bool { return k.readyCount(hoMD) == 1 && len(k.liveInstances(hoMD)) == 1 })
	k.run(5*time.Minute, startTick)
	if ended(k.instance(retry)) {
		if _, gone := k.released(alloc); gone {
			t.Errorf("Allocation %s was released after its retry drained cleanly: the first failure's tombstone must not release it", alloc)
		}
	}
}

// One retry: the retry fails too; the Allocation is released at once, its cause naming maxRetries, and a new Allocation
// is submitted.
func TestKeepOnFailureOneRetry(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(0) }, nil)
	jobs := k.submissions()
	startUntil(k.rig, hoMD, 10*time.Minute, "the kept Allocation released", func() bool { _, gone := k.released(alloc); return gone })
	if on := k.onAlloc(alloc, failed); len(on) != 1 || !ended(k.instance(on[0])) || k.instance(on[0]).Status.EndReason != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("Instances placed on the kept Allocation: %v, want one retry that failed qualification", on)
	}
	if cause, _ := k.released(alloc); !strings.Contains(cause, "keepOnFailure's maxRetries (1)") {
		t.Errorf("release cause %q, want it to name maxRetries", cause)
	}
	startUntil(k.rig, hoMD, 2*time.Minute, "a new submission", func() bool { return k.submissions() > jobs })
}

// heldStart makes deployment md with one Instance whose first start fails qualification on an engine that always fails,
// so the crash-loop hold holds its ID and nothing is placed; it returns the failed Instance, its Allocation and its end.
func (k *kfRig) heldStart() (failed, alloc string, at time.Time) {
	k.t.Helper()
	k.engine = func(string) afake.Engine { return failingQualify(0) }
	k.create(mdSpec(hoMD))
	k.startedJobs(1)
	k.queueEverythingLater()
	startUntil(k.rig, hoMD, 10*time.Minute, "the Instance failed", func() bool { return ended(&k.instances(hoMD)[0]) })
	in := k.instances(hoMD)[0]
	return in.Name, in.Spec.AllocationRef.Name, in.Status.EndTime.Time
}

// The idle limit: the deployment's ID is held (#837), so nothing is placed; the kept Allocation is released 1 h after the
// failure, its cause naming idleLimit. With the hold lifted 40 min after the failure by a new serving spec, the new ID's
// Instance is placed on it instead, with no new submission.
func TestKeepOnFailureTheIdleLimit(t *testing.T) {
	t.Run("nothing placed", func(t *testing.T) {
		k := newKfRig(t)
		k.arm(nil, nil)
		_, alloc, at := k.heldStart()
		hoStepTo(k.rig, at.Add(59*time.Minute), time.Minute, func() {
			if _, gone := k.released(alloc); gone {
				t.Fatalf("Allocation %s released at %s, before the idle limit", alloc, k.clock.Now().Format(time.TimeOnly))
			}
		})
		hoStepTo(k.rig, at.Add(61*time.Minute), 10*time.Second, nil)
		cause, gone := k.released(alloc)
		if !gone || !strings.Contains(cause, "keepOnFailure's idleLimit (1h0m0s)") {
			t.Errorf("released %v with cause %q, want released at the idle limit, naming it", gone, cause)
		}
	})
	t.Run("the hold lifted at 40 min", func(t *testing.T) {
		k := newKfRig(t)
		k.arm(nil, nil)
		failed, alloc, at := k.heldStart()
		hoStepTo(k.rig, at.Add(40*time.Minute), time.Minute, nil)
		jobs := k.submissions()
		k.engine = func(string) afake.Engine { return afake.Engine{} }
		k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) {
			m.Spec.Source.Served.Flags = append(m.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "dtype", Value: "bfloat16"})
		})
		hoStepTo(k.rig, at.Add(45*time.Minute), 10*time.Second, nil)
		if on := k.onAlloc(alloc, failed); len(on) != 1 {
			t.Fatalf("Instances placed on the kept Allocation after the new spec: %v, want the new ID's one", on)
		}
		if k.submissions() != jobs {
			t.Errorf("%d submissions, want %d: the new ID's Instance goes on the kept Allocation", k.submissions(), jobs)
		}
	})
}

// maxIdle wins: on a profile with maxIdle 30 min, a kept Allocation with nothing placed (the ID held) is released at
// 30 min, naming maxIdle.
func TestKeepOnFailureMaxIdleWins(t *testing.T) {
	k := newKfRig(t, withProfile(func(s *v1alpha1.PlatformProfileSpec) { s.MaxIdle = dur(30 * time.Minute) }))
	k.arm(nil, nil)
	_, alloc, at := k.heldStart()
	hoStepTo(k.rig, at.Add(29*time.Minute), time.Minute, func() {
		if _, gone := k.released(alloc); gone {
			t.Fatalf("Allocation %s released at %s, before maxIdle", alloc, k.clock.Now().Format(time.TimeOnly))
		}
	})
	hoStepTo(k.rig, at.Add(31*time.Minute), 10*time.Second, nil)
	if cause, gone := k.released(alloc); !gone || !strings.Contains(cause, "maxIdle") {
		t.Errorf("released %v with cause %q, want released at maxIdle, naming it", gone, cause)
	}
}

// Not set: on a Provider without keepOnFailure, a QualificationFailed Instance's Allocation is released at once.
func TestKeepOnFailureNotSet(t *testing.T) {
	k := newKfRig(t)
	_, alloc := k.startTwo(func() afake.Engine { return failingQualify(0) }, nil)
	if cause, gone := k.released(alloc); !gone || !strings.Contains(cause, "failed: QualificationFailed") || k.mark(alloc) != "" {
		t.Errorf("released %v, cause %q, mark %q: want released at once, unmarked", gone, cause, k.mark(alloc))
	}
}

// Never kept: an Instance whose job still runs but that ends with RegistrationTimeout has its Allocation released at once.
func TestKeepOnFailureNeverKeptRegistrationTimeout(t *testing.T) {
	k := newKfRig(t, startApplyShim())
	k.arm(nil, nil)
	k.noAgents = true
	k.create(mdSpec(hoMD))
	k.startedJobs(1)
	k.queueEverythingLater()
	alloc := k.instances(hoMD)[0].Spec.AllocationRef.Name
	startUntil(k.rig, hoMD, 30*time.Minute, "the Instance ended", func() bool { return ended(&k.instances(hoMD)[0]) })
	if r := k.instances(hoMD)[0].Status.EndReason; r != v1alpha1.ReasonRegistrationTimeout {
		t.Fatalf("the Instance ended %q, want RegistrationTimeout", r)
	}
	if _, gone := k.released(alloc); !gone || k.mark(alloc) != "" {
		t.Errorf("Allocation %s released %v, mark %q: a RegistrationTimeout is never kept", alloc, gone, k.mark(alloc))
	}
}

// Never kept: a requeued job's Instance fails Requeued, and its Allocation is released at once.
func TestKeepOnFailureNeverKeptRequeued(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = twoFirstOK(func() afake.Engine { return afake.Engine{} })
	md := mdSpec(hoMD)
	md.Spec.Instances = 2
	k.create(md)
	startUntil(k.rig, hoMD, 5*time.Minute, "two ready", func() bool { return k.readyCount(hoMD) == 2 })
	k.queueEverythingLater()
	in := k.liveInstances(hoMD)[1]
	a, _ := k.allocation(in.Spec.AllocationRef.Name)
	k.batch.Requeue(allocJobID(a))
	startUntil(k.rig, hoMD, 5*time.Minute, "the requeued Instance ended", func() bool { return ended(k.instance(in.Name)) })
	if _, gone := k.released(a.Name); !gone || k.mark(a.Name) != "" {
		t.Errorf("Allocation %s released %v, mark %q: a Requeued job is never kept", a.Name, gone, k.mark(a.Name))
	}
}

// Lease too short: a failure whose Allocation's lease left is at or below warm placement's threshold keeps nothing, and
// the deployment's next Instance goes on a new Allocation. The second Instance's engine starts 1 h 50 min late and then
// fails qualification: its lease left is then about 2 h 9 min, below the threshold of 2 h 11 min 40 s (twice the 50 s
// start-to-ready time the first Instance measured, plus the 2 h 10 min drain window).
func TestKeepOnFailureLeaseTooShort(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	failed, alloc := k.startTwo(func() afake.Engine {
		e := failingQualify(0)
		e.StartDelay = time.Hour + 50*time.Minute
		return e
	}, func(m *v1alpha1.ModelDeployment) {})
	_ = failed
	if cause, gone := k.released(alloc); !gone || k.mark(alloc) != "" {
		t.Errorf("Allocation %s released %v (cause %q), mark %q: with too short a lease it is released at once", alloc, gone, cause, k.mark(alloc))
	}
}

// The streak: the first failure and the failed retry both count, and when the deployment's next Instance, on a new
// Allocation, fails too, the class pauses with RestartLoop at that third failure.
func TestKeepOnFailureTheStreak(t *testing.T) {
	k := newKfRig(t, withProfile(func(s *v1alpha1.PlatformProfileSpec) {
		s.Restart = &v1alpha1.RestartPolicy{Window: dur(4 * time.Hour)}
	}))
	k.arm(nil, nil)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(0) }, nil)
	startUntil(k.rig, hoMD, 10*time.Minute, "the kept Allocation released after the retry", func() bool { _, gone := k.released(alloc); return gone })
	// The third start goes on a new Allocation, which queues 10 h: the test lets it start now.
	for _, a := range k.allocations(hoMD) {
		if a.Name != alloc && a.Status.AtProvider.Phase == v1alpha1.AllocationPending {
			k.batch.SetTimeLimit(allocJobID(&a), 4*time.Hour)
		}
	}
	_ = failed
	startUntil(k.rig, hoMD, 30*time.Minute, "RestartLoop", func() bool {
		return k.condition(hoMD, v1alpha1.ConditionDegraded).Reason == v1alpha1.ReasonRestartLoop
	})
}

// A restart: with maxRetries 2, the first failure is kept, the first retry fails (kept again), the controller restarts,
// and the second retry fails: the Allocation is released then, read from the mark's UIDs.
func TestKeepOnFailureARestartCountsFromTheMark(t *testing.T) {
	k := newKfRig(t)
	two := int32(2)
	k.arm(nil, &two)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(0) }, nil)
	startUntil(k.rig, hoMD, 10*time.Minute, "the first retry failed", func() bool {
		for _, n := range k.onAlloc(alloc, failed) {
			if ended(k.instance(n)) {
				return true
			}
		}
		return false
	})
	if _, gone := k.released(alloc); gone {
		t.Fatalf("Allocation %s released after one failed retry, want it kept (maxRetries 2)", alloc)
	}
	if m := k.mark(alloc); strings.Count(m, "uid") == 0 || strings.Count(m, ",") < 2 {
		t.Logf("the mark after the first retry: %s", m)
	}
	k.restartController()
	startUntil(k.rig, hoMD, 10*time.Minute, "the kept Allocation released", func() bool { _, gone := k.released(alloc); return gone })
	if n := len(k.onAlloc(alloc, failed)); n != 2 {
		t.Errorf("%d retries placed on the kept Allocation, want 2 (maxRetries 2), not a third", n)
	}
	if cause, _ := k.released(alloc); !strings.Contains(cause, "keepOnFailure's maxRetries (2)") {
		t.Errorf("release cause %q, want it to name maxRetries (2)", cause)
	}
}
