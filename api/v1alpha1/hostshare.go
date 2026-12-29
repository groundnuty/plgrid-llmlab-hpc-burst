package v1alpha1

import (
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// HostShareFits says whether a partition gives at least a deployment's host share (HBEP-4, open question 11;
// HBEP-7, Provisioning): every value the share sets is at most the partition's. A nil share fits any partition, and
// a partition that doesn't give a value the share sets doesn't fit it. Memory is compared as exact quantities, so
// 120G against a partition's 120G fits whatever units each is written in. When it doesn't fit, why names the value
// and both sides. The lifecycle controller and hpcburst inventory both judge by it, so they can't disagree.
func HostShareFits(part PartitionProfile, share *HostShare) (fits bool, why string) {
	if share == nil {
		return true, ""
	}
	if share.CPUsPerGPU != nil {
		switch {
		case part.CPUsPerGPU == nil:
			return false, fmt.Sprintf("resources.cpusPerGpu %d, and partition %s gives no cpusPerGpu", *share.CPUsPerGPU, part.Name)
		case *share.CPUsPerGPU > *part.CPUsPerGPU:
			return false, fmt.Sprintf("resources.cpusPerGpu %d is above partition %s's cpusPerGpu %d", *share.CPUsPerGPU, part.Name, *part.CPUsPerGPU)
		}
	}
	if share.MemPerGPU != nil {
		switch {
		case part.MemPerGPU == nil:
			return false, fmt.Sprintf("resources.memPerGpu %s, and partition %s gives no memPerGpu", share.MemPerGPU.String(), part.Name)
		case share.MemPerGPU.Cmp(*part.MemPerGPU) > 0:
			return false, fmt.Sprintf("resources.memPerGpu %s is above partition %s's memPerGpu %s", share.MemPerGPU.String(), part.Name, part.MemPerGPU.String())
		}
	}
	return true, ""
}

// SelectedProviderNames is the Providers a deployment's spec.providers allows: those listed by name, in order, then
// those only the selector matches, by name (HBEP-7, What the controller reads). The lifecycle controller and
// hpcburst inventory both read it here.
func SelectedProviderNames(sel ProviderSelection, all []Provider) ([]string, error) {
	out := append([]string(nil), sel.Names...)
	seen := map[string]bool{}
	for _, n := range out {
		seen[n] = true
	}
	if sel.Selector != nil {
		s, err := metav1.LabelSelectorAsSelector(sel.Selector)
		if err != nil {
			return nil, fmt.Errorf("providers.selector: %w", err)
		}
		var matched []string
		for i := range all {
			p := &all[i]
			if !seen[p.Name] && s.Matches(labels.Set(p.Labels)) {
				matched = append(matched, p.Name)
				seen[p.Name] = true
			}
		}
		slices.Sort(matched)
		out = append(out, matched...)
	}
	return out, nil
}

// AllowedPartition is a Provider's one allowed partition, as its PlatformProfile describes it.
func AllowedPartition(p *Provider, prof *PlatformProfile) (PartitionProfile, error) {
	if len(p.Spec.AllowedPartitions) == 0 {
		return PartitionProfile{}, fmt.Errorf("Provider %s allows no partition", p.Name)
	}
	part := p.Spec.AllowedPartitions[0]
	idx := slices.IndexFunc(prof.Spec.Partitions, func(pp PartitionProfile) bool { return pp.Name == part })
	if idx < 0 {
		return PartitionProfile{}, fmt.Errorf("Provider %s allows partition %s, which PlatformProfile %s does not describe", p.Name, part, prof.Name)
	}
	return prof.Spec.Partitions[idx], nil
}
