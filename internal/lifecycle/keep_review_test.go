package lifecycle

// Keep on failure's rows from the Gemini Carbon review of #844 (HBEP-7, Keep on failure).

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// The tombstone's release keeps keep on failure's bound: when a retry's failure hit maxRetries and the end's own release
// failed, the tombstone releases with the maxRetries cause, or with a cause already written; otherwise the failure's.
// On literal views.
func TestKeepOnFailureTheTombstonesCause(t *testing.T) {
	prov := &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "prov-k"}, Spec: v1alpha1.ProviderSpec{KeepOnFailure: &v1alpha1.KeepOnFailure{}}}
	pv := &providerView{name: "prov-k", prov: prov}
	first := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "i1", UID: "u1", Labels: map[string]string{v1alpha1.LabelProvider: "prov-k"}}}
	retry := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "i2", UID: "u2", Labels: map[string]string{v1alpha1.LabelProvider: "prov-k"}}}
	for _, in := range []*v1alpha1.Instance{first, retry} {
		in.Spec.AllocationRef.Name = "a"
		in.Status.Phase, in.Status.EndReason = v1alpha1.InstanceEnded, v1alpha1.ReasonQualificationFailed
	}
	since := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	marked := func() *v1alpha1.Allocation {
		return &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a", Annotations: map[string]string{
			v1alpha1.AnnotationKeptAfterFailure: keptMark{Reason: v1alpha1.ReasonQualificationFailed, Since: since, UIDs: []types.UID{"u1"}}.encode()}}}
	}
	p := &pass{insts: []*v1alpha1.Instance{first, retry}, pvByName: map[string]*providerView{"prov-k": pv}}
	if got := p.failureReleaseCause(retry, marked()); got != "keepOnFailure's maxRetries (1) on prov-k" {
		t.Errorf("the failed retry's tombstone cause %q, want maxRetries", got)
	}
	written := marked()
	written.Annotations[v1alpha1.AnnotationReleaseCause] = "an earlier cause"
	if got := p.failureReleaseCause(retry, written); got != "an earlier cause" {
		t.Errorf("cause %q, want the one already written kept", got)
	}
	plain := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
	if got := p.failureReleaseCause(retry, plain); !strings.Contains(got, "failed: QualificationFailed") {
		t.Errorf("cause %q on an unmarked Allocation, want the failure's", got)
	}
	_ = client.ObjectKey{}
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
