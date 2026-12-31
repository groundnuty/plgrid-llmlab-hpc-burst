package lifecycle

// HBEP-259's phase 1, sharing on (PR D3 removed PR A's fail-closed refusal of every share): a ModelDeployment with
// spec.share is no longer answered "sharing is not enabled in this build". It is placed as a share group's member, on
// an Allocation marked shareable whose share record holds its claim, confirmed with its Instance's UID; and the
// controller's other checks of its spec run as for any deployment, each naming itself. The same spec without its share
// is the control, submitted as before. The share record is read back by encoding/json (psRecord).

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// sharedSpec is a deployment that keeps phase 1's admission rules for a share: one Instance, one GPU, resources with
// both values, hedgeWidth 1 and overAllocation 0 (mdSpec's).
func sharedSpec(name string) *v1alpha1.ModelDeployment {
	md := mdSpec(name)
	md.Spec.HedgeWidth = ptrTo(int32(1))
	md.Spec.Resources = memShare(i32(4), "60Gi")
	md.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"example-other"}}
	return md
}

func TestADeploymentWithAShareIsNoLongerRefused(t *testing.T) {
	const msg = "sharing is not enabled in this build"
	gpuMemory := withPartition(func(p *v1alpha1.PartitionProfile) { p.GPUMemory = ptrTo(resource.MustParse("80Gi")) })
	t.Run("a deployment with a share is placed, on a shareable Allocation with its confirmed claim", func(t *testing.T) {
		rg := psRig(t)
		rg.create(sharedSpec("md"))
		in := psPlace(rg, "md")
		if c := provisionDegraded(rg, "md"); strings.Contains(c.Message, msg) {
			t.Fatalf("Degraded = %s/%s %q: PR A's refusal is gone", c.Status, c.Reason, c.Message)
		}
		a := psAlloc(rg, in.Spec.AllocationRef.Name)
		if rec := psRecord(t, a); a.Annotations[apsShareable] != "true" || len(rec) != 1 || rec[0].Deployment != "md" || rec[0].Instance != in.Name || rec[0].UID != string(in.UID) {
			t.Fatalf("Allocation %s: shareable %q, record %+v; want it shareable, holding md's claim for %s confirmed with its UID", a.Name, a.Annotations[apsShareable], rec, in.Name)
		}
	})
	t.Run("its other checks run: a refused generation-config names itself", func(t *testing.T) {
		rg := newRig(t, gpuMemory)
		md := sharedSpec("md")
		md.Spec.Source.Served.Flags = append(md.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "generation-config", Value: "vllm"})
		rg.create(md)
		provisionSettle(rg)
		c := provisionDegraded(rg, "md")
		if c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, "generation-config") || strings.Contains(c.Message, msg) {
			t.Fatalf("Degraded = %s/%s %q, want SpecUnsupported naming generation-config, and nothing of %q", c.Status, c.Reason, c.Message, msg)
		}
		if n := len(rg.allocations("md")) + rg.submissions(); n != 0 {
			t.Fatalf("%d Allocations and submissions, want none", n)
		}
	})
	t.Run("the control: the same deployment without its share is submitted", func(t *testing.T) {
		rg := newRig(t)
		md := sharedSpec("md")
		md.Spec.Share = nil
		rg.create(md)
		provisionSettle(rg)
		if c := provisionDegraded(rg, "md"); c.Reason == v1alpha1.ReasonSpecUnsupported {
			t.Fatalf("Degraded = %s/%s %q, want the unshared spec accepted", c.Status, c.Reason, c.Message)
		}
		if rg.submissions() < 1 || len(rg.allocations("md")) < 1 {
			t.Fatalf("%d submissions and %d Allocations, want the unshared deployment submitted", rg.submissions(), len(rg.allocations("md")))
		}
	})
}
