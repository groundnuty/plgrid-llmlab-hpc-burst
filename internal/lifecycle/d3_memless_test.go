package lifecycle

// The reason a Ready Provider whose profile gives no memPerGpu leaves on a share deployment (the science agent's
// question on PR D3, #259 comment 8266329701): always a visible one.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// TestAProviderWithoutMemPerGPULeavesAVisibleReason (the science agent's question on PR D3's fold of shareFitsAProvider):
// md-s declares a share and spec.resources of 4 CPUs and 32Gi per GPU; the rig's Provider is Ready and its partition
// gives gpuMemory 80Gi but no memPerGpu, so its sizing errs without refusing the spec. Alone, the deployment is Degraded
// SpecUnsupported: no allowed Provider's partition fits its host share (the every-pass check, HostShareFits). Beside
// prov-b, whose partition fits the host share but gives no gpuMemory, it is Degraded ProviderUnavailable, naming the
// profile's missing field: never silent.
func TestAProviderWithoutMemPerGPULeavesAVisibleReason(t *testing.T) {
	noMem := withPartition(func(p *v1alpha1.PartitionProfile) {
		p.GPUMemory = ptrTo(resource.MustParse("80Gi"))
		p.MemPerGPU = nil
	})
	for _, tc := range []struct {
		name    string
		withB   bool
		reason  string
		message string
	}{
		{"the only Provider", false, v1alpha1.ReasonSpecUnsupported, "gives no memPerGpu"},
		{"beside a Provider that refuses the share", true, v1alpha1.ReasonProviderUnavailable, "memPerGpu for partition gpu-part"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := psRig(t, noMem)
			md := psShared("md-s", "24Gi", "md-other")
			if tc.withB {
				b := rg.addProvider("prov-b", "part-b", 48*time.Hour, nil, nil)
				if err := b.prov.Sync(rg.ctx); err != nil {
					t.Fatal(err)
				}
				md.Spec.Providers.Names = []string{rigProvider, "prov-b"}
			}
			rg.create(md)
			for range 3 {
				if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-s")); err != nil {
					t.Fatalf("reconcile md-s: %v", err)
				}
				rg.clock.Advance(time.Second)
			}
			c := rg.condition("md-s", v1alpha1.ConditionDegraded)
			if c.Status != metav1.ConditionTrue || c.Reason != tc.reason || !strings.Contains(c.Message, tc.message) {
				t.Errorf("md-s is Degraded %s/%s %q; want True/%s naming %q", c.Status, c.Reason, c.Message, tc.reason, tc.message)
			}
		})
	}
}
