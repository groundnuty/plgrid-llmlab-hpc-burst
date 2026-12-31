package lifecycle

// A shared Allocation is never a fair-share step's target, though its GPUs count toward the Provider's total once
// (HBEP-259, phase 1, Phase 1 excludes, "the rule"; HBEP-7, Fair yielding: "neither step takes an Allocation with a share
// record, step 1 never releases it and step 2 never drains an Instance on it early, and its GPUs still count once"). On
// fairshare_test.go's literal views: a Provider with fairShare of 8 GPUs, 60 min and 24 h. Each shared Allocation carries
// a share record, literal JSON under the annotation's literal key (shKey), and is the one the step would take without
// the rule: idle longest, or its Instance's natural drain nearest. Every count is written out.

import (
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// fssRecord is a share record holding x1's and z1's claims, of deployments x and z.
const fssRecord = `[{"deployment":"x","instance":"x1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-x1"},` +
	`{"deployment":"z","instance":"z1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-z1"}]`

// TestASharedAllocationIsNeverAFairShareTarget, one row per step and per Instance on the shared Allocation.
func TestASharedAllocationIsNeverAFairShareTarget(t *testing.T) {
	t.Run("step 1: an empty shared Allocation idle longest is not released; the unshared one is", func(t *testing.T) {
		f := newFsFix()
		f.md("x", true, v1alpha1.RetentionKeep)
		f.md("u", true, v1alpha1.RetentionKeep)
		shared := f.alloc("a-shared", "x", 1, fsNow.Add(-5*time.Hour))
		shared.Annotations[shKey] = fssRecord
		f.alloc("a-u", "u", 1, fsNow.Add(-1*time.Hour))
		f.fill(7) // 1 + 1 + 7 = 9
		s := f.step()
		if s.running != 9 || s.over != 1 {
			t.Fatalf("running %d over %d, want 9 and 1: the shared Allocation's GPU counts", s.running, s.over)
		}
		if s.kind != fsRelease || s.alloc == nil || s.alloc.Name != "a-u" {
			t.Errorf("step %v on %v, want the release of a-u: a-shared, idle longer, carries a share record", s.kind, s.alloc)
		}
	})
	t.Run("step 1: the shared Allocation alone gives no step, and still counts", func(t *testing.T) {
		f := newFsFix()
		f.md("x", true, v1alpha1.RetentionKeep)
		shared := f.alloc("a-shared", "x", 1, fsNow.Add(-5*time.Hour))
		shared.Annotations[shKey] = fssRecord
		f.fill(8) // 1 + 8 = 9
		if s := f.step(); s.kind != fsNone || s.running != 9 || s.over != 1 {
			t.Errorf("step %v, running %d over %d; want no step at 9 running, 1 over", s.kind, s.running, s.over)
		}
	})
	t.Run("step 2: the creator's Instance on the shared Allocation is never drained early", func(t *testing.T) {
		f := newFsFix()
		f.md("x", true, v1alpha1.RetentionKeep)
		f.md("z", true, v1alpha1.RetentionKeep)
		f.md("b", true, v1alpha1.RetentionKeep)
		shared := f.alloc("a-x", "x", 1, time.Time{})
		shared.Annotations[shKey] = fssRecord
		f.inst("x1", "x", "a-x", v1alpha1.InstanceReady, "", fsNow.Add(5*time.Hour+2*time.Hour+10*time.Minute))
		f.inst("z1", "z", "a-x", v1alpha1.InstanceReady, "", fsNow.Add(30*time.Hour))
		f.alloc("a-x1-r", "x", 1, time.Time{})
		f.inst("x1-r", "x", "a-x1-r", v1alpha1.InstanceReady, "x1", fsNow.Add(72*time.Hour))
		f.handoverPair("b", "p-b", 10*time.Hour)
		f.fill(5) // 1 + 1 + 2 + 5 = 9: the shared Allocation's two Instances count its one GPU once
		s := f.step()
		if s.running != 9 || s.over != 1 {
			t.Fatalf("running %d over %d, want 9 and 1", s.running, s.over)
		}
		if s.kind != fsHandover || s.inst == nil || s.inst.Name != "p-b" {
			t.Errorf("step %v on %v, want the early handover of p-b: x1, draining 5 h away on the shared Allocation, is never a candidate", s.kind, s.inst)
		}
	})
	t.Run("step 2: a member's Instance on the creator's shared Allocation is never drained early", func(t *testing.T) {
		f := newFsFix()
		f.md("x", true, v1alpha1.RetentionKeep)
		f.md("z", true, v1alpha1.RetentionKeep)
		shared := f.alloc("a-x", "x", 1, time.Time{})
		shared.Annotations[shKey] = fssRecord
		f.inst("x1", "x", "a-x", v1alpha1.InstanceReady, "", fsNow.Add(30*time.Hour))
		f.inst("z1", "z", "a-x", v1alpha1.InstanceReady, "", fsNow.Add(5*time.Hour+2*time.Hour+10*time.Minute))
		f.alloc("a-z1-r", "z", 1, time.Time{})
		f.inst("z1-r", "z", "a-z1-r", v1alpha1.InstanceReady, "z1", fsNow.Add(72*time.Hour))
		f.fill(7) // 1 + 1 + 7 = 9
		if s := f.step(); s.kind != fsNone || s.running != 9 || s.over != 1 {
			t.Errorf("step %v on %v, running %d over %d; want no step at 9 running, 1 over: z1 is on a shared Allocation", s.kind, s.inst, s.running, s.over)
		}
	})
}
