package lifecycle

// The fair-share cap's decision (HBEP-7, Fair yielding; its Test plan row), on literal views: fairShareStep and
// fairShareOf, with no controller around them. A Provider with fairShare of 8 GPUs, 60 min and 24 h. Every count,
// time and expected step is written out by hand.

import (
	"testing"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

var fsNow = time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

const fsProv = "prov-fs"

type fsFix struct{ v fsView }

func newFsFix() *fsFix {
	return &fsFix{v: fsView{mds: map[string]*v1alpha1.ModelDeployment{}, opUIDs: map[types.UID]bool{}}}
}

// md adds a deployment ns/name whose retention sets releaseForFairShare (rff) and the given mode.
func (f *fsFix) md(name string, rff bool, mode v1alpha1.RetentionMode) {
	f.v.mds["ns/"+name] = &v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
		Spec: v1alpha1.ModelDeploymentSpec{RetentionPolicy: &v1alpha1.RetentionPolicy{Mode: mode, ReleaseForFairShare: rff}}}
}

// alloc adds a Running Allocation of deployment md on the Provider with gpus GPUs, idle since idle (zero: none).
func (f *fsFix) alloc(name, md string, gpus int32, idle time.Time) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name),
		Labels: map[string]string{v1alpha1.LabelModelDeployment: md}, Annotations: map[string]string{}}}
	a.Spec.ModelDeploymentRef = &v1alpha1.ObjectReference{Name: md}
	a.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: "Provider", Name: fsProv}
	a.Spec.ForProvider.Batch = &v1alpha1.BatchParameters{GPUs: gpus}
	a.Status.AtProvider.Phase = v1alpha1.AllocationRunning
	start := metav1.NewTime(fsNow.Add(-30 * time.Hour))
	a.Status.AtProvider.StartTime = &start
	if !idle.IsZero() {
		a.Annotations[v1alpha1.AnnotationIdleSince] = idle.UTC().Format(time.RFC3339)
	}
	f.v.allocs = append(f.v.allocs, a)
	return a
}

// inst adds a live Instance of md on alloc, in phase, naming pred as its predecessor ("" for none), whose lease ends at
// leaseEnd (zero: none).
func (f *fsFix) inst(name, md, alloc string, phase v1alpha1.InstancePhase, pred string, leaseEnd time.Time) *v1alpha1.Instance {
	in := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name),
		Labels: map[string]string{v1alpha1.LabelModelDeployment: md, v1alpha1.LabelProvider: fsProv}, Annotations: map[string]string{}}}
	in.Spec.AllocationRef = v1alpha1.ObjectReference{Name: alloc}
	in.Status.Phase = phase
	if pred != "" {
		in.Annotations[v1alpha1.AnnotationPredecessor] = pred
	}
	if !leaseEnd.IsZero() {
		t := metav1.NewTime(leaseEnd)
		in.Status.LeaseEnd = &t
	}
	f.v.insts = append(f.v.insts, in)
	return in
}

var fsCap8 = fsCap{max: 8, within: 24 * time.Hour, waiting: 1, oldest: fsNow.Add(-61 * time.Minute)}

// drainStartOf is the fixtures' drain rule: the lease end minus 2 h 10 min.
func fsDrainStart(in *v1alpha1.Instance, _ *v1alpha1.ModelDeployment) (time.Time, bool) {
	if in.Status.LeaseEnd == nil {
		return time.Time{}, false
	}
	return in.Status.LeaseEnd.Add(-(2*time.Hour + 10*time.Minute)), true
}

func (f *fsFix) step() fsStep { return fairShareStep(f.v, fsProv, fsCap8, fsNow, fsDrainStart) }

// handoverPair adds a ready primary of md on its own 1-GPU Allocation, draining naturally in drainIn, with a ready
// replacement on another 1-GPU Allocation.
func (f *fsFix) handoverPair(md, primary string, drainIn time.Duration) {
	f.alloc("a-"+primary, md, 1, time.Time{})
	f.inst(primary, md, "a-"+primary, v1alpha1.InstanceReady, "", fsNow.Add(drainIn+2*time.Hour+10*time.Minute))
	f.alloc("a-"+primary+"-r", md, 1, time.Time{})
	f.inst(primary+"-r", md, "a-"+primary+"-r", v1alpha1.InstanceReady, primary, fsNow.Add(72*time.Hour))
}

// fill adds n GPUs of a deployment the cap can't free, so the count is what a case needs.
func (f *fsFix) fill(n int32) {
	f.md("filler", false, v1alpha1.RetentionKeep)
	f.alloc("a-filler", "filler", n, time.Time{})
	f.inst("i-filler", "filler", "a-filler", v1alpha1.InstanceReady, "", fsNow.Add(72*time.Hour))
}

// One over, nearest drain first: 9 running GPUs, two primaries with ready replacements, natural drains 10 h and 20 h away,
// both of releaseForFairShare deployments: the one draining in 10 h is the step. It fails newest first and draining both.
func TestFairShareOneOverNearestDrainFirst(t *testing.T) {
	f := newFsFix()
	f.md("a", true, v1alpha1.RetentionKeep)
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("a", "p-far", 20*time.Hour)
	f.handoverPair("b", "p-near", 10*time.Hour)
	f.fill(5) // 4 + 5 = 9
	s := f.step()
	if s.running != 9 || s.over != 1 {
		t.Fatalf("running %d over %d, want 9 and 1", s.running, s.over)
	}
	if s.kind != fsHandover || s.inst == nil || s.inst.Name != "p-near" || s.owner != "ns/b" {
		t.Fatalf("step %v on %v owned by %s, want the early handover of p-near, b's", s.kind, s.inst, s.owner)
	}
	if want := fsNow.Add(10 * time.Hour); !s.drainStart.Equal(want) {
		t.Errorf("drain start %v, want %v", s.drainStart, want)
	}
	if s.unfreeable["ns/filler"] != 5 || len(s.unfreeable) != 1 {
		t.Errorf("unfreeable %v, want filler's 5 alone", s.unfreeable)
	}
}

// At or below the cap, no step: 8 GPUs with the same candidates.
func TestFairShareAtTheCapTakesNoStep(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("b", "p-near", 10*time.Hour)
	f.fill(6) // 2 + 6 = 8
	if s := f.step(); s.kind != fsNone || s.running != 8 {
		t.Errorf("step %v at %d GPUs, want none at 8", s.kind, s.running)
	}
}

// Outside the window: the only ready overlap's natural drain is 30 h away: no step, we stay over. Exactly 24 h away is
// within it.
func TestFairShareOutsideTheWindowTakesNoStep(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("b", "p", 30*time.Hour)
	f.fill(7)
	if s := f.step(); s.kind != fsNone || s.over != 1 {
		t.Errorf("step %v, over %d: want none, still 1 over", s.kind, s.over)
	}
	g := newFsFix()
	g.md("b", true, v1alpha1.RetentionKeep)
	g.handoverPair("b", "p", 24*time.Hour)
	g.fill(7)
	if s := g.step(); s.kind != fsHandover {
		t.Errorf("step %v with the drain exactly 24 h away, want the early handover", s.kind)
	}
}

// An empty warm Allocation first: at 9 GPUs with an empty warm Allocation and a ready overlap, releaseForFairShare set:
// the warm Allocation is the step, the one idle longest. It fails draining a serving Instance while a releasable idle
// Allocation is held.
func TestFairShareAnEmptyWarmAllocationFirst(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("b", "p", 10*time.Hour)
	f.alloc("a-warm-new", "b", 1, fsNow.Add(-10*time.Minute))
	f.alloc("a-warm-old", "b", 1, fsNow.Add(-50*time.Minute))
	f.fill(5) // 2 + 2 + 5 = 9
	s := f.step()
	if s.kind != fsRelease || s.alloc.Name != "a-warm-old" || s.owner != "ns/b" {
		t.Fatalf("step %v on %v, want the release of a-warm-old, idle longest", s.kind, s.alloc)
	}
}

// Kept warm: an empty Allocation an Operation marked kept warm is never the cap's step, even with releaseForFairShare;
// an unfinished Operation's target is not either.
func TestFairShareKeptWarmAndOperationTargetsAreNeverSteps(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	kw := f.alloc("a-kept", "b", 1, fsNow.Add(-50*time.Minute))
	kw.Annotations[v1alpha1.AnnotationKeptWarm] = "an Operation's mark"
	op := f.alloc("a-op", "b", 1, fsNow.Add(-40*time.Minute))
	f.v.opUIDs[op.UID] = true
	f.fill(7)
	if s := f.step(); s.kind != fsNone {
		t.Errorf("step %v on %v, want none: kept warm and an Operation's target are left alone", s.kind, s.alloc)
	}
}

// Not opted in: a deployment under Keep without releaseForFairShare is never a step, released or drained early, and its
// GPUs are reported as unfreeable. ReleaseWhenIdle is freeable by an early handover, but its empty Allocation is not
// released by the cap (its own idle limit does that).
func TestFairShareNotOptedInIsNeverAStep(t *testing.T) {
	f := newFsFix()
	f.md("keep", false, v1alpha1.RetentionKeep)
	f.handoverPair("keep", "p", 10*time.Hour)
	f.alloc("a-keep-warm", "keep", 1, fsNow.Add(-50*time.Minute))
	f.fill(6) // 3 + 6 = 9
	s := f.step()
	if s.kind != fsNone {
		t.Errorf("step %v on %v %v, want none for a Keep deployment", s.kind, s.alloc, s.inst)
	}
	if s.unfreeable["ns/keep"] != 3 {
		t.Errorf("unfreeable %v, want keep's 3", s.unfreeable)
	}
	g := newFsFix()
	g.md("idle", false, v1alpha1.RetentionReleaseWhenIdle)
	g.alloc("a-idle-warm", "idle", 1, fsNow.Add(-50*time.Minute))
	g.handoverPair("idle", "p", 10*time.Hour)
	g.fill(6)
	if s := g.step(); s.kind != fsHandover || s.inst.Name != "p" {
		t.Errorf("ReleaseWhenIdle: step %v on %v %v, want the early handover of p, not the warm release", s.kind, s.alloc, s.inst)
	}
}

// A step in progress: a marked Allocation whose job is still Running, deleted or not, stops every further step on the
// Provider; once its job has left Running, the next step may be taken.
func TestFairShareAStepInProgressStopsTheNext(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("b", "p", 10*time.Hour)
	marked := f.alloc("a-marked", "b", 1, time.Time{})
	marked.Annotations[v1alpha1.AnnotationFairShareStep] = fsProv + " at earlier"
	del := metav1.NewTime(fsNow.Add(-time.Minute))
	marked.DeletionTimestamp = &del
	f.fill(7) // 2 + 1 + 7 = 10
	if s := f.step(); s.kind != fsInProgress || s.alloc.Name != "a-marked" {
		t.Fatalf("step %v on %v, want in progress on a-marked", s.kind, s.alloc)
	}
	marked.Status.AtProvider.Phase = v1alpha1.AllocationEnded // its job has left Running
	if s := f.step(); s.kind != fsHandover {
		t.Errorf("step %v once the marked job left Running, want the next step (the handover)", s.kind)
	}
}

// The count is our Allocations' Running jobs alone: a pending job of ours takes no GPU, and nothing that is not one of
// our Allocations is in the snapshot at all (a job of the Provider's login that is not this controller's is never an
// Allocation, so the lifecycle side can't count it; the pending-queue read's own rows cover the listing side).
func TestFairShareCountsOurRunningJobsOnly(t *testing.T) {
	f := newFsFix()
	f.md("b", true, v1alpha1.RetentionKeep)
	f.handoverPair("b", "p", 10*time.Hour)
	f.fill(6)
	pend := f.alloc("a-pending", "b", 4, time.Time{})
	pend.Status.AtProvider.Phase = v1alpha1.AllocationPending
	other := f.alloc("a-other-provider", "b", 4, time.Time{})
	other.Spec.ProviderConfigReference.Name = "another"
	if s := f.step(); s.running != 8 || s.kind != fsNone {
		t.Errorf("running %d, step %v: want 8 (the pending job and another Provider's not counted) and no step", s.running, s.kind)
	}
}

// fairShareOf: in force only while the last good read, fresh, shows a waiter for longer than othersWaitAfter (strictly),
// ContentionUnknown is not True, and the setting reads; a stale read that would put it in force stands aside.
func TestFairShareInForceBoundaries(t *testing.T) {
	read := func(waiting int32, oldestAgo, readAgo time.Duration) *v1alpha1.Contention {
		c := &v1alpha1.Contention{OthersWaiting: waiting, ReadTime: metav1.NewTime(fsNow.Add(-readAgo))}
		if oldestAgo >= 0 {
			t := metav1.NewTime(fsNow.Add(-oldestAgo))
			c.OldestWaitingSince = &t
		}
		return c
	}
	pv := func(fs *v1alpha1.FairShare, cont *v1alpha1.Contention, unknown bool) *providerView {
		p := &v1alpha1.Provider{Spec: v1alpha1.ProviderSpec{FairShare: fs}}
		p.Status.Contention = cont
		if unknown {
			p.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionContentionUnknown, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonReadFailed}}
		}
		return &providerView{prov: p}
	}
	fs := &v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "60m"}
	for _, c := range []struct {
		name          string
		pv            *providerView
		inForce, stal bool
	}{
		{"61 min waited, read now", pv(fs, read(1, 61*time.Minute, 0), false), true, false},
		{"exactly 60 min waited: not longer", pv(fs, read(1, 60*time.Minute, 0), false), false, false},
		{"59 min waited", pv(fs, read(1, 59*time.Minute, 0), false), false, false},
		{"nobody waiting", pv(fs, read(0, -1, 0), false), false, false},
		{"a waiter with no time", pv(fs, read(1, -1, 0), false), false, false},
		{"read exactly 3 min ago: fresh", pv(fs, read(1, 61*time.Minute, 3*time.Minute), false), true, false},
		{"read 3 min 1 s ago: stale, stands aside", pv(fs, read(1, 61*time.Minute, 3*time.Minute+time.Second), false), false, true},
		{"ContentionUnknown True", pv(fs, read(1, 61*time.Minute, 0), true), false, false},
		{"no read yet", pv(fs, nil, false), false, false},
		{"no fairShare", pv(nil, read(1, 61*time.Minute, 0), false), false, false},
		{"a zero wait (CEL refuses it; the controller does not trust it)", pv(&v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "0s"}, read(1, 61*time.Minute, 0), false), false, false},
	} {
		if _, in, st := fairShareOf(c.pv, fsNow); in != c.inForce || st != c.stal {
			t.Errorf("%s: in force %v, stale %v; want %v, %v", c.name, in, st, c.inForce, c.stal)
		}
	}
	if c, _, _ := fairShareOf(pv(fs, read(1, 61*time.Minute, 0), false), fsNow); c.within != 24*time.Hour || c.max != 8 {
		t.Errorf("cap %+v, want the 24 h default window and 8 GPUs", c)
	}
}

// A replacement serves only on a Running, undeleted, unfailed Allocation, not ranked out and no unfinished Operation's
// target: otherwise its primary is not an early handover's candidate, and draining it would leave nothing serving.
func TestFairShareAReplacementMustServe(t *testing.T) {
	for _, c := range []struct {
		name  string
		spoil func(f *fsFix, r *v1alpha1.Instance, ra *v1alpha1.Allocation)
	}{
		{"its job ended", func(_ *fsFix, _ *v1alpha1.Instance, ra *v1alpha1.Allocation) {
			ra.Status.AtProvider.Phase = v1alpha1.AllocationEnded
		}},
		{"its Allocation is being deleted", func(_ *fsFix, _ *v1alpha1.Instance, ra *v1alpha1.Allocation) {
			d := metav1.NewTime(fsNow)
			ra.DeletionTimestamp = &d
		}},
		{"it is ranked out", func(_ *fsFix, r *v1alpha1.Instance, _ *v1alpha1.Allocation) {
			r.Annotations[annotationRankedOut] = "out"
		}},
		{"an Operation takes it", func(f *fsFix, r *v1alpha1.Instance, _ *v1alpha1.Allocation) { f.v.opUIDs[r.UID] = true }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFsFix()
			f.md("b", true, v1alpha1.RetentionKeep)
			f.handoverPair("b", "p", 10*time.Hour)
			f.fill(7)
			var r *v1alpha1.Instance
			var ra *v1alpha1.Allocation
			for _, in := range f.v.insts {
				if in.Name == "p-r" {
					r = in
				}
			}
			for _, a := range f.v.allocs {
				if a.Name == "a-p-r" {
					ra = a
				}
			}
			c.spoil(f, r, ra)
			if s := f.step(); s.kind == fsHandover {
				t.Errorf("the early handover of %s was chosen with a replacement that does not serve", s.inst.Name)
			}
		})
	}
}

// A windowed deployment (HBEP-7, The one-off serving window) counts toward the cap and is never drained early, even with
// a ready replacement whose drain start is inside earlyHandoverWithin (Fair yielding, Stated limits;
// fairShareWindowExcluded). It fails a cap that takes the windowed primary as its candidate.
func TestFairShareAWindowedDeploymentIsNeverAStep(t *testing.T) {
	f := newFsFix()
	f.md("win", true, v1alpha1.RetentionKeep)
	w := v1alpha1.Duration("10h")
	f.v.mds["ns/win"].Spec.ServingWindow = &w
	f.handoverPair("win", "p", 10*time.Hour)
	f.fill(7) // 2 + 7 = 9: one over
	s := f.step()
	if s.running != 9 || s.over != 1 {
		t.Fatalf("running %d over %d, want 9 and 1: a windowed deployment counts toward the cap", s.running, s.over)
	}
	if s.kind != fsNone {
		t.Errorf("step %v on %v %v, want none: a windowed primary is never an early handover's candidate", s.kind, s.alloc, s.inst)
	}
	f.v.mds["ns/win"].Spec.ServingWindow = nil
	if s := f.step(); s.kind != fsHandover || s.inst.Name != "p" {
		t.Errorf("the same deployment without a window: step %v on %v, want the early handover of p", s.kind, s.inst)
	}
}
