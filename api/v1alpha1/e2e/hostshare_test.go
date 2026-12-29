package e2e

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The host share's admission rules (HBEP-4, open question 11; HBEP-11, the ModelDeployment's spec.resources; #834):
// at least one of cpusPerGpu and memPerGpu, cpusPerGpu at least 1, memPerGpu positive. Whether a value is above the
// partition's is the controller's check, since CEL can't see the profile.
func TestHostShareValidation(t *testing.T) {
	share := func(cpus *int32, mem string) func(*v1alpha1.ModelDeployment) {
		return func(md *v1alpha1.ModelDeployment) {
			md.Spec.Resources = &v1alpha1.HostShare{CPUsPerGPU: cpus}
			if mem != "" {
				q := resource.MustParse(mem)
				md.Spec.Resources.MemPerGPU = &q
			}
		}
	}
	runMDCases(t, []mdCase{
		{"an empty resources", share(nil, ""), "an empty resources lowers nothing"},
		{"memPerGpu 0", share(nil, "0"), "resources.memPerGpu must be positive"},
		{"cpusPerGpu 0", share(ptr.To[int32](0), ""), "cpusPerGpu"},
	}, []mdCase{
		{"cpusPerGpu 2 alone", share(ptr.To[int32](2), ""), ""},
		{"memPerGpu 32Gi alone", share(nil, "32Gi"), ""},
		{"both", share(ptr.To[int32](2), "120G"), ""},
		{"no resources", func(md *v1alpha1.ModelDeployment) { md.Spec.Resources = nil }, ""},
	})
}
