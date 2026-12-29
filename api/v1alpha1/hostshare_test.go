package v1alpha1

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func q(s string) *resource.Quantity { v := resource.MustParse(s); return &v }
func i32p(v int32) *int32           { return &v }

// HostShareFits, the one rule the lifecycle controller and hpcburst inventory both judge a host share by: every value
// the share sets is at most the partition's, memory compared as exact quantities; a nil share fits; a partition
// without a value the share sets doesn't fit.
func TestHostShareFits(t *testing.T) {
	part := PartitionProfile{Name: "gpu", CPUsPerGPU: i32p(4), MemPerGPU: q("120G")}
	for _, tc := range []struct {
		name  string
		part  PartitionProfile
		share *HostShare
		fits  bool
		why   string
	}{
		{"no share", part, nil, true, ""},
		{"fewer CPUs", part, &HostShare{CPUsPerGPU: i32p(2)}, true, ""},
		{"equal CPUs", part, &HostShare{CPUsPerGPU: i32p(4)}, true, ""},
		{"more CPUs", part, &HostShare{CPUsPerGPU: i32p(5)}, false, "resources.cpusPerGpu 5 is above partition gpu's cpusPerGpu 4"},
		{"equal memory in another unit", part, &HostShare{MemPerGPU: q("120000M")}, true, ""},
		{"120Gi against 120G is above", part, &HostShare{MemPerGPU: q("120Gi")}, false, "resources.memPerGpu 120Gi is above partition gpu's memPerGpu 120G"},
		{"a partition without cpusPerGpu", PartitionProfile{Name: "gpu", MemPerGPU: q("1Gi")}, &HostShare{CPUsPerGPU: i32p(1)}, false, "partition gpu gives no cpusPerGpu"},
		{"a partition without memPerGpu", PartitionProfile{Name: "gpu", CPUsPerGPU: i32p(1)}, &HostShare{MemPerGPU: q("1Gi")}, false, "partition gpu gives no memPerGpu"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fits, why := HostShareFits(tc.part, tc.share)
			if fits != tc.fits || (tc.why != "" && !strings.Contains(why, tc.why)) {
				t.Fatalf("fits %v, %q; want %v, %q", fits, why, tc.fits, tc.why)
			}
		})
	}
}

// SelectedProviderNames and AllowedPartition, moved here from the lifecycle controller so hpcburst inventory reads
// the same Providers and partitions: names first in order, then selector matches by name; a Provider's first allowed
// partition as its profile describes it.
func TestProviderSelectionAndPartition(t *testing.T) {
	all := []Provider{ // listed out of order, so an unsorted selector match shows
		{ObjectMeta: metav1.ObjectMeta{Name: "c", Labels: map[string]string{"site": "x"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "d", Labels: map[string]string{"site": "x"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "b", Labels: map[string]string{"site": "x"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "a"}},
	}
	// The names in their given order (c before a), then the selector's other matches by name (b, d), never sorted
	// together with the names.
	got, err := SelectedProviderNames(ProviderSelection{Names: []string{"c", "a"}, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"site": "x"}}}, all)
	if err != nil || strings.Join(got, ",") != "c,a,b,d" {
		t.Fatalf("%v %v, want c,a,b,d", got, err)
	}
	// The first allowed partition, found among the profile's however they are ordered.
	prof := &PlatformProfile{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Spec: PlatformProfileSpec{Partitions: []PartitionProfile{
		{Name: "cpu", CPUsPerGPU: i32p(1)}, {Name: "gpu", CPUsPerGPU: i32p(4)}}}}
	prov := &Provider{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Spec: ProviderSpec{AllowedPartitions: []string{"gpu", "cpu"}}}
	if part, err := AllowedPartition(prov, prof); err != nil || part.Name != "gpu" || *part.CPUsPerGPU != 4 {
		t.Fatalf("%v %v, want gpu", part, err)
	}
	prov.Spec.AllowedPartitions = []string{"gh200"}
	if _, err := AllowedPartition(prov, prof); err == nil {
		t.Fatal("an undescribed partition was found")
	}
}
