package lifecycle

// The reason of a refusal mixed across Providers, for a deployment with a share (HBEP-259, phase 1, Validation by the
// controller: "a refusal is SpecUnsupported"; HBEP-7, Provisioning, a host share above the profile: "whether a fitting
// Provider is usable now (ProviderUnavailable, PartitionTooShort, a stopped or held class) keeps its own condition").
// Provider a refuses the host share (spec.resources' 4 CPUs per GPU above its partition's 2); Provider b's partition
// fits the host share. When b refused the spec too (for a share: no gpuMemory), every usable Provider refused the spec,
// so a deployment with a share is SpecUnsupported; when b can't take the Instance for its own reason (not Ready), b's
// condition stands. A deployment without a share keeps #834's accounting exactly: b fitting the host share leaves a's
// refusal to b, refused or not.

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
	setup := func(shared bool, bRefused bool) *pass {
		a, b := shareProvider("a", 2), shareProvider("b", 8)
		p, _ := hostSharePass(memShare(i32(4), ""), []*providerView{a, b})
		p.r.Config.FrontConfigured = true
		if shared {
			p.md.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-other"}}
		}
		p.sizingRefused = map[string]string{"a": aWhy}
		p.hostShareRefused = map[string]bool{"a": true}
		if bRefused {
			p.sizingRefused["b"] = bWhy
		} else {
			b.problem = "Provider b is not Ready"
		}
		return p
	}
	t.Run("a share refused by every usable Provider: SpecUnsupported, naming the first", func(t *testing.T) {
		p := setup(true, true)
		p.noProvider()
		if su := specUnsupported(p); len(su) != 1 || su[0] != aWhy || p.specErr != aWhy {
			t.Errorf("SpecUnsupported %v, specErr %q; want SpecUnsupported naming a's refusal, %q", su, p.specErr, aWhy)
		}
	})
	t.Run("a share whose fitting Provider is not Ready: that Provider's condition stands", func(t *testing.T) {
		p := setup(true, false)
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v while b fits and is only not Ready: b's own condition must stand", su)
		}
	})
	t.Run("without a share, as before: b fitting the host share leaves the refusal to b", func(t *testing.T) {
		p := setup(false, true)
		p.noProvider()
		if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
			t.Errorf("SpecUnsupported %v for a deployment without a share; want #834's accounting unchanged", su)
		}
		var reasons []string
		for _, d := range p.degraded {
			reasons = append(reasons, d.reason)
		}
		if strings.Join(reasons, ",") != v1alpha1.ReasonProviderUnavailable {
			t.Errorf("Degraded reasons %v, want ProviderUnavailable alone, as before", reasons)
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
