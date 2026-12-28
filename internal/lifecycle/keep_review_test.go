package lifecycle

// Keep on failure's rows from the Gemini Carbon review of #844 (HBEP-7, Keep on failure).

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// writeMark puts a kept-after-failure mark on the Allocation, as a pass that was cut short, or a clear that failed,
// would leave it.
func (k *kfRig) writeMark(alloc string, m keptMark) {
	k.t.Helper()
	a, ok := k.allocation(alloc)
	if !ok {
		k.t.Fatalf("no Allocation %s", alloc)
	}
	if a.Annotations == nil {
		a.Annotations = map[string]string{}
	}
	a.Annotations[v1alpha1.AnnotationKeptAfterFailure] = m.encode()
	if err := k.c.Update(k.ctx, a); err != nil {
		k.t.Fatal(err)
	}
}

// A stranded mark is superseded: the retry became ready and later drained, but its Allocation still carries the mark (a
// clear that failed and was not retried before the retry left ready). The retry's ReadyTime, after the mark's first
// failure, supersedes it: the mark is cleared, and the recovered Allocation, under Keep, is not released at the idle limit.
func TestKeepOnFailureAStrandedMarkIsSuperseded(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	failed, alloc := k.startTwo(func() afake.Engine { return failingQualify(1) }, nil)
	a, _ := k.allocation(alloc)
	stale, ok := keptMarkOf(a)
	if !ok {
		t.Fatal("the failure left no mark: the row needs one")
	}
	var retry string
	startUntil(k.rig, hoMD, 10*time.Minute, "the retry ready", func() bool {
		for _, n := range k.onAlloc(alloc, failed) {
			if k.instance(n).Status.Phase == v1alpha1.InstanceReady {
				retry = n
				return true
			}
		}
		return false
	})
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 0 })
	startUntil(k.rig, hoMD, 5*time.Minute, "the retry drained", func() bool { return ended(k.instance(retry)) })
	k.writeMark(alloc, stale)
	k.run(30*time.Second, startTick)
	if m := k.mark(alloc); m != "" {
		t.Errorf("the stranded mark %q stays, want it superseded by the retry's ready and cleared", m)
	}
	hoStepTo(k.rig, stale.Since.Add(61*time.Minute), time.Minute, nil)
	if cause, gone := k.released(alloc); gone {
		t.Errorf("the recovered Allocation %s was released (%q): a superseded mark holds nothing, and under Keep it stays", alloc, cause)
	}
}

// A phantom failure is dropped: a mark lists an Instance that then ends cleanly (a pass cut short between the mark and the
// end, the next pass draining it instead). The clean end is dropped from the mark, which is then cleared, so it holds
// nothing: under Keep the Allocation is not released at the idle limit.
func TestKeepOnFailureAPhantomFailureIsDropped(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = twoFirstOK(func() afake.Engine { return afake.Engine{} })
	md := mdSpec(hoMD)
	md.Spec.Instances = 2
	k.create(md)
	startUntil(k.rig, hoMD, 5*time.Minute, "two ready", func() bool { return k.readyCount(hoMD) == 2 })
	k.queueEverythingLater()
	in := k.liveInstances(hoMD)[1]
	alloc := in.Spec.AllocationRef.Name
	since := k.clock.Now().UTC().Truncate(time.Second)
	// A ready Instance listed in the mark, as a cut-short pass leaves it; its ReadyTime is before the mark's time, and it is
	// listed, so it supersedes nothing.
	k.writeMark(alloc, keptMark{Reason: v1alpha1.ReasonQualificationFailed, Since: since, UIDs: []types.UID{in.UID}})
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 0 })
	startUntil(k.rig, hoMD, 5*time.Minute, "the listed Instance drained", func() bool { return ended(k.instance(in.Name)) })
	k.run(30*time.Second, startTick)
	if m := k.mark(alloc); m != "" {
		t.Errorf("the mark %q still lists the Instance that ended cleanly, want it dropped and the mark cleared", m)
	}
	hoStepTo(k.rig, since.Add(61*time.Minute), time.Minute, nil)
	if cause, gone := k.released(alloc); gone {
		t.Errorf("Allocation %s was released (%q) for a failure that never happened", alloc, cause)
	}
}

// The tombstone's retried release keeps a cause already written (keep on failure's bound writes its cause before the end);
// otherwise it names the failure. On literal views.
func TestKeepOnFailureTheTombstonesCause(t *testing.T) {
	retry := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "i2", UID: "u2"}}
	retry.Status.Phase, retry.Status.EndReason = v1alpha1.InstanceEnded, v1alpha1.ReasonQualificationFailed
	written := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a", Annotations: map[string]string{
		v1alpha1.AnnotationReleaseCause: "keepOnFailure's maxRetries (1) on prov-k"}}}
	if got := failureReleaseCause(retry, written); got != "keepOnFailure's maxRetries (1) on prov-k" {
		t.Errorf("cause %q, want the bound's cause already written kept", got)
	}
	plain := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
	if got := failureReleaseCause(retry, plain); !strings.Contains(got, "failed: QualificationFailed") {
		t.Errorf("cause %q with none written, want the failure's", got)
	}
}

// The supersede rule on literal views: only a retry supersedes a mark. A live unlisted ready Instance does; an ended one
// does only if it was created after the listed failures and became ready strictly after the mark's first failure; one that
// was ready on the Allocation before the failure, even in the same second, never does.
func TestKeepOnFailureOnlyARetrySupersedesAMark(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	inst := func(name string, created, ready time.Time, end bool) *v1alpha1.Instance {
		in := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("u-" + name), CreationTimestamp: metav1.NewTime(created)}}
		in.Spec.AllocationRef.Name = "a"
		if !ready.IsZero() {
			r := metav1.NewTime(ready)
			in.Status.ReadyTime = &r
		}
		in.Status.Phase = v1alpha1.InstanceReady
		if end {
			in.Status.Phase, in.Status.EndReason = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained
		}
		return in
	}
	failed := inst("failed", t0.Add(-20*time.Minute), time.Time{}, true)
	failed.Status.EndReason = v1alpha1.ReasonQualificationFailed
	m := keptMark{Reason: v1alpha1.ReasonQualificationFailed, Since: t0, UIDs: []types.UID{failed.UID}}
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
	for _, c := range []struct {
		name  string
		other *v1alpha1.Instance
		want  bool
	}{
		{"a live retry, ready", inst("retry", t0.Add(time.Minute), t0.Add(2*time.Minute), false), true},
		{"an ended retry, ready after the failure", inst("retry", t0.Add(time.Minute), t0.Add(2*time.Minute), true), true},
		{"an earlier Instance, ready in the failure's second", inst("earlier", t0.Add(-time.Hour), t0, true), false},
		{"an earlier Instance, ready after the mark by a skewed clock", inst("earlier", t0.Add(-time.Hour), t0.Add(time.Minute), true), false},
		{"a retry not ready yet", inst("retry", t0.Add(time.Minute), time.Time{}, false), false},
	} {
		p := &pass{insts: []*v1alpha1.Instance{failed, c.other}}
		if got := p.keptMarkSuperseded(a, m); got != c.want {
			t.Errorf("%s: superseded %v, want %v", c.name, got, c.want)
		}
	}
	// With the failed Instance's record gone, only the ready time tells: one ready in the failure's own second does not
	// supersede the mark.
	p := &pass{insts: []*v1alpha1.Instance{inst("earlier", t0.Add(-time.Hour), t0, true)}}
	if p.keptMarkSuperseded(a, m) {
		t.Error("an Instance ready in the failure's second, the failed one's record gone: superseded, want not")
	}
}

// The window predicate on literal views, as step 7 will judge once the failing primary has ended: a 10 h window from
// 08:00 with no end time, the default 30 min start-to-ready time. With 5 min of the window left the retry is ruled out,
// with 8 h left it is not; another live Instance rules it out (no second Instance at any time); before the window starts,
// or with no window, nothing is ruled out.
func TestKeepOnFailureTheWindowPredicate(t *testing.T) {
	start := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)
	win := v1alpha1.Duration("10h")
	md := &v1alpha1.ModelDeployment{Spec: v1alpha1.ModelDeploymentSpec{ServingWindow: &win}}
	md.Status.ServingWindow = &v1alpha1.ServingWindowStatus{Start: &metav1.Time{Time: start}}
	failing := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "p", UID: "u-p"}}
	failing.Status.Phase = v1alpha1.InstanceReady
	leasing := failing.DeepCopy()
	leasing.Status.ReadyTime = &metav1.Time{Time: start}
	leasing.Status.LeaseEnd = &metav1.Time{Time: start.Add(2*time.Hour + 10*time.Minute)}
	other := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "o", UID: "u-o"}}
	other.Status.Phase = v1alpha1.InstanceDraining
	for _, c := range []struct {
		name  string
		md    *v1alpha1.ModelDeployment
		insts []*v1alpha1.Instance
		now   time.Time
		want  bool
	}{
		{"5 min of the window left", md, []*v1alpha1.Instance{failing}, start.Add(10*time.Hour - 5*time.Minute), true},
		{"8 h of the window left", md, []*v1alpha1.Instance{failing}, start.Add(2 * time.Hour), false},
		{"another live Instance", md, []*v1alpha1.Instance{failing, other}, start.Add(2 * time.Hour), true},
		{"not windowed", &v1alpha1.ModelDeployment{}, []*v1alpha1.Instance{failing}, start.Add(10*time.Hour - 5*time.Minute), false},
		// The failing primary's own lease ends in 10 min; it no longer bounds the window once it has ended, so the 8 h left
		// to start + servingWindow is what step 7 judges.
		{"8 h left, the failing primary's own lease ending in 10 min", md, []*v1alpha1.Instance{leasing}, start.Add(2 * time.Hour), false},
	} {
		p := &pass{md: c.md, insts: c.insts, now: c.now}
		if got := p.keepWindowExcluded(c.insts[0]); got != c.want {
			t.Errorf("%s: excluded %v, want %v", c.name, got, c.want)
		}
	}
	notStarted := md.DeepCopy()
	notStarted.Status.ServingWindow = nil
	p := &pass{md: notStarted, insts: []*v1alpha1.Instance{failing}, now: start}
	if p.keepWindowExcluded(failing) {
		t.Error("before the window starts a failed primary is replaced: want no exclusion")
	}
}

// A listed Instance that ends cleanly later in the same pass counts for nothing in that pass's retention: the mark lists
// the second Instance, which is still staging (not ready), with a first failure 2 h ago (past the 1 h idle limit); the
// count drops to 1 and the scale-down ends that Instance cleanly after the pass's clear has run. Its Allocation, under
// Keep, is not released for the idle limit by a phantom failure.
func TestKeepOnFailureAPhantomEndedInTheSamePassHoldsNothing(t *testing.T) {
	k := newKfRig(t)
	k.arm(nil, nil)
	k.engine = twoFirstOK(func() afake.Engine { return afake.Engine{StagingDuration: 3 * time.Hour} })
	md := mdSpec(hoMD)
	md.Spec.Instances = 2
	k.create(md)
	startUntil(k.rig, hoMD, 5*time.Minute, "one ready", func() bool { return k.readyCount(hoMD) == 1 && len(k.liveInstances(hoMD)) == 2 })
	k.queueEverythingLater()
	var staging v1alpha1.Instance
	for _, in := range k.liveInstances(hoMD) {
		if in.Status.Phase != v1alpha1.InstanceReady {
			staging = in
		}
	}
	alloc := staging.Spec.AllocationRef.Name
	k.writeMark(alloc, keptMark{Reason: v1alpha1.ReasonQualificationFailed, Since: k.clock.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second), UIDs: []types.UID{staging.UID}})
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 1 })
	startUntil(k.rig, hoMD, 5*time.Minute, "the staging Instance ended", func() bool { return ended(k.instance(staging.Name)) })
	if r := k.instance(staging.Name).Status.EndReason; !cleanEnd(r) {
		t.Fatalf("the staging Instance ended %q, want a clean end", r)
	}
	k.run(time.Minute, startTick)
	if cause, gone := k.released(alloc); gone {
		t.Errorf("Allocation %s was released (%q) for a phantom failure: an Instance that ended cleanly counts for nothing", alloc, cause)
	}
}

// A kept Allocation whose lease then runs out gets no retry: the only Instance fails qualification at about 08:01 with
// nearly 4 h of lease left, above warm placement's threshold (twice the 30 min default start-to-ready time, nothing being
// measured yet, plus the 2 h 10 min drain window: 3 h 10 min), so its Allocation is kept, and the crash-loop hold holds the
// ID, so nothing is placed. At 09:30, 2 h 30 min of lease left, below the threshold, a new serving spec lifts the hold:
// the new ID's Instance goes on a new Allocation, never on the kept one (idleLimit 2 h, so it is still kept then).
func TestKeepOnFailureAKeptAllocationWhoseLeaseRunsOutGetsNoRetry(t *testing.T) {
	k := newKfRig(t)
	two := 2 * time.Hour
	k.arm(&two, nil)
	k.engine = func(string) afake.Engine { return failingQualify(0) }
	k.create(mdSpec(hoMD))
	k.startedJobs(1)
	k.queueEverythingLater()
	startUntil(k.rig, hoMD, 10*time.Minute, "the Instance failed", func() bool { return ended(&k.instances(hoMD)[0]) })
	failed := k.instances(hoMD)[0]
	alloc := failed.Spec.AllocationRef.Name
	if _, gone := k.released(alloc); gone || k.mark(alloc) == "" {
		t.Fatalf("Allocation %s released %v, mark %q at the failure; want it kept (lease nearly 4 h)", alloc, gone, k.mark(alloc))
	}
	hoStepTo(k.rig, hoT(9, 30, 0), 5*time.Minute, nil)
	if _, gone := k.released(alloc); gone || k.mark(alloc) == "" {
		t.Fatalf("Allocation %s released %v, mark %q at 09:30; want it still kept (idleLimit 2 h)", alloc, gone, k.mark(alloc))
	}
	jobs := k.submissions()
	k.engine = func(string) afake.Engine { return afake.Engine{} }
	k.mutateMD(hoMD, func(m *v1alpha1.ModelDeployment) {
		m.Spec.Source.Served.Flags = append(m.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "dtype", Value: "bfloat16"})
	})
	k.run(2*time.Minute, startTick)
	if on := k.onAlloc(alloc, failed.Name); len(on) != 0 {
		t.Errorf("Instances %v were placed on the kept Allocation with 2 h 30 min of lease left, below the threshold", on)
	}
	if k.submissions() <= jobs {
		t.Errorf("%d submissions, was %d: the new ID's Instance goes on a new Allocation", k.submissions(), jobs)
	}
}
