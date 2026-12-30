package lifecycle

// HBEP-259's phase 1, fail-closed until sharing is built: the lifecycle controller answers a ModelDeployment with
// spec.share with its existing SpecUnsupported, "sharing is not enabled in this build", and provisions nothing for it,
// so a deployment that declares a share never runs unshared (on whole GPUs, its engine uncapped). The same spec
// without its share is the control: it is submitted, so the refusal is the share's.

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

func TestADeploymentWithAShareIsRefusedAndNothingIsProvisioned(t *testing.T) {
	const msg = "sharing is not enabled in this build"
	t.Run("a deployment with a share", func(t *testing.T) {
		rg := newRig(t)
		rg.create(sharedSpec("md"))
		provisionSettle(rg)
		c := provisionDegraded(rg, "md")
		if c.Status != metav1.ConditionTrue || c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, msg) {
			t.Fatalf("Degraded = %s/%s %q, want True/SpecUnsupported saying %q", c.Status, c.Reason, c.Message, msg)
		}
		if n, a, s := len(rg.instances("md")), len(rg.allocations("md")), rg.submissions(); n+a+s != 0 {
			t.Fatalf("%d Instances, %d Allocations and %d submissions, want none", n, a, s)
		}
	})
	t.Run("refused before any other check: a share and a refused generation-config", func(t *testing.T) {
		rg := newRig(t)
		md := sharedSpec("md")
		md.Spec.Source.Served.Flags = append(md.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "generation-config", Value: "vllm"})
		rg.create(md)
		provisionSettle(rg)
		c := provisionDegraded(rg, "md")
		if c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, msg) || strings.Contains(c.Message, "generation-config") {
			t.Fatalf("Degraded = %s/%s %q, want SpecUnsupported saying %q and nothing of generation-config", c.Status, c.Reason, c.Message, msg)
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
