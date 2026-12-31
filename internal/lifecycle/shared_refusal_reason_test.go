package lifecycle

// The reason of a refusal mixed across Providers, for a deployment with a share (HBEP-259, phase 1, Validation by the
// controller: "a refusal is SpecUnsupported"; HBEP-7, Provisioning, a host share above the profile: "whether a fitting
// Provider is usable now (ProviderUnavailable, PartitionTooShort, a stopped or held class) keeps its own condition").
// A deployment with a share is SpecUnsupported when every usable Provider refused its spec, whatever the reasons mix,
// and no allowed Provider fits it at all (its host share within the partition, its share within the gpuMemory); a
// Provider that fits it but is not Ready keeps its own condition. A deployment without a share keeps #834's accounting
// exactly: a Provider fitting the host share leaves the refusal to it, refused or not.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

func TestAMixedRefusalOfAShareIsSpecUnsupported(t *testing.T) {
	const aWhy = "resources.cpusPerGpu 4 is above partition gpu-part's cpusPerGpu 2 on Provider a"
	const bWhy = "partition gpu-part of Provider b gives no gpuMemory, and sharing needs it (HBEP-259, phase 1, Validation by the controller)"
	gm := resource.MustParse("80Gi")
	// setup: Provider a gives 2 CPUs per GPU (aCPUs) and Provider b 8; each gives gpuMemory 80Gi when its flag says so;
	// b is not Ready when bDown. refusals are the sizing's records, as targetOf leaves them.
	setup := func(shared bool, aCPUs int32, aGM, bGM, bDown bool, refusals map[string]string, hostRefused ...string) *pass {
		a, b := shareProvider("a", aCPUs), shareProvider("b", 8)
		if aGM {
			a.partition.GPUMemory = &gm
		}
		if bGM {
			b.partition.GPUMemory = &gm
		}
		if bDown {
			b.problem = "Provider b is not Ready"
		}
		p, _ := hostSharePass(memShare(i32(4), "32Gi"), []*providerView{a, b})
		p.r.Config.FrontConfigured = true
		p.plan.gpus, p.plan.workers = 1, 1
		if shared {
			p.md.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-other"}}
		}
		p.sizingRefused = refusals
		p.hostShareRefused = map[string]bool{}
		for _, n := range hostRefused {
			p.hostShareRefused[n] = true
		}
		return p
	}
	reasons := func(p *pass) string {
		var out []string
		for _, d := range p.degraded {
			out = append(out, d.reason)
		}
		return strings.Join(out, ",")
	}
	t.Run("a share refused by every usable Provider, for its host share and its gpuMemory: SpecUnsupported, naming the first", func(t *testing.T) {
		p := setup(true, 2, true, false, false, map[string]string{"a": aWhy, "b": bWhy}, "a")
		p.noProvider()
		if su := specUnsupported(p); len(su) != 1 || su[0] != aWhy || p.specErr != aWhy {
			t.Errorf("SpecUnsupported %v, specErr %q; want SpecUnsupported naming a's refusal, %q", su, p.specErr, aWhy)
		}
	})
	t.Run("a share whose fitting Provider is not Ready: that Provider's condition stands", func(t *testing.T) {
		p := setup(true, 2, true, true, true, map[string]string{"a": aWhy}, "a")
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v while b fits the spec and is only not Ready: b's own condition must stand", su)
		}
	})
	t.Run("a share refused for its gpuMemory alone while a Provider that fits it is not Ready: that Provider's condition stands", func(t *testing.T) {
		p := setup(true, 16, false, true, true, map[string]string{"a": "partition gpu-part of Provider a gives no gpuMemory, and sharing needs it (HBEP-259, phase 1, Validation by the controller)"})
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v while b fits the spec and is only not Ready: b's own condition must stand", su)
		}
	})
	t.Run("a share whose only Provider fitting its host share is not Ready and gives no gpuMemory: SpecUnsupported", func(t *testing.T) {
		p := setup(true, 2, true, false, true, map[string]string{"a": aWhy}, "a")
		p.noProvider()
		if su := specUnsupported(p); len(su) != 1 || su[0] != aWhy {
			t.Errorf("SpecUnsupported %v; want a's refusal: no allowed Provider fits the spec, b no more than a", su)
		}
	})
	t.Run("a share whose other allowed Provider has no partition to judge: SpecUnsupported", func(t *testing.T) {
		p := setup(true, 2, true, true, true, map[string]string{"a": aWhy}, "a")
		p.providers[1].partition.Name = "" // b allows no partition of the profile
		p.noProvider()
		if su := specUnsupported(p); len(su) != 1 || su[0] != aWhy {
			t.Errorf("SpecUnsupported %v; want a's refusal: b has no partition, so nothing fits there", su)
		}
	})
	t.Run("a share whose not-Ready Provider's sizing fails without refusing the spec: that Provider's condition stands", func(t *testing.T) {
		p := setup(true, 2, true, true, true, map[string]string{"a": aWhy}, "a")
		p.providers[1].partition.MemPerGPU = nil // b's profile gives no memPerGpu: its sizing errs, it refuses nothing of the spec
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v while b's sizing only errs: b's own condition must stand", su)
		}
	})
	t.Run("without a share, as before: b fitting the host share leaves the refusal to b, though b refuses the spec otherwise", func(t *testing.T) {
		p := setup(false, 2, false, false, false, map[string]string{"a": aWhy, "b": "8 GPUs on Provider b, whose nodes have 4"}, "a")
		p.plan.gpus = 8 // above the 4 GPUs of either Provider's nodes: b's sizing refuses the spec, though b fits the host share
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v for a deployment without a share; want #834's accounting unchanged", su)
		}
		if got := reasons(p); got != v1alpha1.ReasonProviderUnavailable {
			t.Errorf("Degraded reasons %v, want ProviderUnavailable alone, as before", got)
		}
	})
}

// TestAMixedRefusalOfAShareIsSpecUnsupportedThroughThePass: on the rig, over the fake Slurm, md-s declares a share of
// 24Gi and spec.resources of 4 CPUs and 32Gi per GPU, on two Providers, both Ready: the rig's, whose partition gives 2
// CPUs per GPU (its host share refused), and prov-b, whose partition fits the host share (16 CPUs) but gives no
// gpuMemory (its share refused). Every usable Provider refused the spec: md-s is Degraded SpecUnsupported, and nothing
// is provisioned.
func TestAMixedRefusalOfAShareIsSpecUnsupportedThroughThePass(t *testing.T) {
	rg := psRig(t, withPartition(func(p *v1alpha1.PartitionProfile) {
		p.GPUMemory = ptrTo(resource.MustParse("80Gi"))
		p.CPUsPerGPU = ptrTo(int32(2))
	}))
	b := rg.addProvider("prov-b", "part-b", 48*time.Hour, nil, nil)
	if err := b.prov.Sync(rg.ctx); err != nil {
		t.Fatalf("prov-b's first pass: %v", err)
	}
	md := psShared("md-s", "24Gi", "md-other")
	md.Spec.Providers.Names = []string{rigProvider, "prov-b"}
	rg.create(md)
	for range 3 {
		if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-s")); err != nil {
			t.Fatalf("reconcile md-s: %v", err)
		}
		rg.clock.Advance(time.Second)
	}
	c := rg.condition("md-s", v1alpha1.ConditionDegraded)
	if c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, "cpusPerGpu") {
		t.Errorf("md-s is Degraded %s %q; want SpecUnsupported, naming the first Provider's host share refusal", c.Reason, c.Message)
	}
	if n := len(rg.instances("md-s")) + len(rg.allocations("md-s")); n != 0 {
		t.Errorf("md-s has %d Instances and Allocations, want none", n)
	}
}
