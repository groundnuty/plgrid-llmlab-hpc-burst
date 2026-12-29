package inventory_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/inventory"
)

// A deployment with spec.resources shows which of its allowed Providers' partitions fit it now, by the controller's
// own rule (v1alpha1.HostShareFits; HBEP-7, Provisioning; #834): one that fits, one whose partition gives fewer CPUs,
// one whose profile is missing and one whose profile doesn't describe its partition (both not known). A deployment without spec.resources shows no host share, in text or
// JSON.
func TestTheHostShareShowsWhichAllowedProvidersFit(t *testing.T) {
	partition := func(cpus int32) v1alpha1.PartitionProfile {
		mem := resource.MustParse("64Gi")
		return v1alpha1.PartitionProfile{Name: "gpu", CPUsPerGPU: &cpus, MemPerGPU: &mem}
	}
	big, small := profile("prof-big", nil), profile("prof-small", nil)
	big.Spec.Partitions = []v1alpha1.PartitionProfile{partition(4)}
	small.Spec.Partitions = []v1alpha1.PartitionProfile{partition(1)}
	pBig, pSmall, pLost := provider("p-big", "prof-big", nil), provider("p-small", "prof-small", nil), provider("p-lost", "prof-gone", nil)
	pOdd := provider("p-odd", "prof-big", nil) // its profile exists, but doesn't describe the partition it allows
	for _, p := range []*v1alpha1.Provider{pBig, pSmall, pLost} {
		p.Spec.AllowedPartitions = []string{"gpu"}
	}
	pOdd.Spec.AllowedPartitions = []string{"cpu"}
	shared := deployment(bare("team", "md-small"), 1, nil, true, 1)
	cpus := int32(2)
	shared.Spec.Resources = &v1alpha1.HostShare{CPUsPerGPU: &cpus}
	shared.Spec.Providers = v1alpha1.ProviderSelection{Names: []string{"p-small", "p-big", "p-lost", "p-odd"}}
	plain := deployment(bare("team", "md-plain"), 1, nil, true, 1)
	plain.Spec.Providers = v1alpha1.ProviderSelection{Names: []string{"p-big"}}

	inv, err := inventory.List(context.Background(), newReader(t, big, small, pBig, pSmall, pLost, pOdd, shared, plain), inventory.Options{Namespace: "team"}, t0)
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]inventory.DeploymentRow{}
	for _, d := range inv.ModelDeployments {
		rows[d.Name] = d
	}
	h := rows["md-small"].HostShare
	if h == nil || h.CPUsPerGPU == nil || *h.CPUsPerGPU != 2 || strings.Join(h.Fits, ",") != "p-big" || strings.Join(h.FitsNot, ",") != "p-small" || strings.Join(h.NotKnown, ",") != "p-lost,p-odd" {
		t.Fatalf("host share %+v", h)
	}
	if rows["md-plain"].HostShare != nil {
		t.Fatalf("a deployment without spec.resources shows %+v", rows["md-plain"].HostShare)
	}
	var b bytes.Buffer
	if err := inventory.WriteText(&b, inv); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "host share cpusPerGpu 2: fits p-big; not p-small; not known p-lost, p-odd") {
		t.Fatalf("text:\n%s", b.String())
	}
	if strings.Count(b.String(), "host share") != 1 {
		t.Fatalf("a host share line for a deployment without one:\n%s", b.String())
	}
	j, _ := json.Marshal(inv)
	if !strings.Contains(string(j), `"hostShare":{"cpusPerGpu":2,"fits":["p-big"],"fitsNot":["p-small"],"notKnown":["p-lost","p-odd"]}`) {
		t.Fatalf("json: %s", j)
	}
}
