package e2e

// HBEP-259's phase 1 in the profile and the reference key (HBEP-4, Platform profile schema and Expected performance,
// as amended 2026-12-29): a partition's gpuMemory; an expected-performance key's share and coTenancy, with the
// uniqueness rule extended to them; and the same key in a deployment's suspended references and reference misses.
// The typed fixtures here set only required fields and pointers left nil when unset, which the client omits, so the
// API server receives what a user's YAML with the same fields would hold and applies the same defaults.

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// sharedKey is the valid entry's key with a share and a co-tenancy.
func sharedKey(share string, coTenancy int32) v1alpha1.ReferenceKey {
	k := entry().ReferenceKey
	s := v1alpha1.ShareQuantity(share)
	k.Share, k.CoTenancy = &s, ptr.To(coTenancy)
	return k
}

// sharedEntry is the valid entry with a share and a co-tenancy.
func sharedEntry(share string, coTenancy int32) v1alpha1.ExpectedPerformance {
	e := entry()
	e.ReferenceKey = sharedKey(share, coTenancy)
	return e
}

// Rules platformprofiles:$.spec.expectedPerformance[].share#0, modeldeployments:$.status.suspendedReferences[].share#0
// and modeldeployments:$.status.referenceMisses[].share#0: a key's share is a positive quantity, at each place the key
// is held.
func TestReferenceKeyShareIsAPositiveQuantity(t *testing.T) {
	for _, site := range keySites() {
		t.Run(site.name, func(t *testing.T) {
			for _, share := range []string{"0", "-1Gi", "0Gi", "abc", "24 Gi", "24GB"} {
				t.Run("refuse "+share, func(t *testing.T) {
					requireRefused(t, site.try(t, sharedKey(share, 2)), msgRefShareQuantity)
				})
			}
			t.Run("refuse a share of 33 characters", func(t *testing.T) {
				requireRefused(t, site.try(t, sharedKey(strings.Repeat("1", 33), 2)), "share")
			})
			for _, share := range []string{"24Gi", "1", "25769803776", "24G", "0.5Gi"} {
				t.Run("accept "+share, func(t *testing.T) {
					must(t, site.try(t, sharedKey(share, 2)), "write a key with share "+share)
				})
			}
			t.Run("accept a whole-GPU key, with neither", func(t *testing.T) {
				must(t, site.try(t, entry().ReferenceKey), "write a whole-GPU key")
			})
		})
	}
}

// A key's co-tenancy counts the Instances on the device, itself included: 1 to 16.
func TestReferenceKeyCoTenancyBounds(t *testing.T) {
	for _, site := range keySites() {
		t.Run(site.name, func(t *testing.T) {
			requireRefused(t, site.try(t, sharedKey("24Gi", 0)), "coTenancy")
			requireRefused(t, site.try(t, sharedKey("24Gi", 17)), "coTenancy")
			must(t, site.try(t, sharedKey("24Gi", 1)), "co-tenancy 1")
			must(t, site.try(t, sharedKey("24Gi", 16)), "co-tenancy 16")
		})
	}
}

// TestExpectedPerformanceKeyIsUniqueWithShares (rule platformprofiles:$.spec#2, beside
// TestExpectedPerformanceKeyIsUnique): two entries that differ only in share or coTenancy are two keys; two identical
// ones are refused, and so are two whose shares are one quantity written two ways.
func TestExpectedPerformanceKeyIsUniqueWithShares(t *testing.T) {
	refused := []struct {
		name string
		a, b v1alpha1.ExpectedPerformance
	}{
		{"two entries with one share and co-tenancy", sharedEntry("24Gi", 2), func() v1alpha1.ExpectedPerformance {
			e := sharedEntry("24Gi", 2)
			e.TimePerOutputToken, e.Date = "25ms", "2026-11-12"
			return e
		}()},
		{"one share written as 24Gi and as 24576Mi", sharedEntry("24Gi", 2), sharedEntry("24576Mi", 2)},
		{"one share written as 1Gi and as 1073741824", sharedEntry("1Gi", 3), sharedEntry("1073741824", 3)},
	}
	for _, tc := range refused {
		t.Run("refuse "+tc.name, func(t *testing.T) {
			_, err := profileWith(t, tc.a, tc.b)
			requireRefused(t, err, msgUnique, msgUniqueWithSharing)
		})
	}
	accepted := []struct {
		name string
		a, b v1alpha1.ExpectedPerformance
	}{
		{"two entries that differ only in share", sharedEntry("24Gi", 2), sharedEntry("32Gi", 2)},
		{"two entries that differ only in coTenancy", sharedEntry("24Gi", 2), sharedEntry("24Gi", 3)},
		{"a shared entry and a whole-GPU entry of one key", sharedEntry("24Gi", 2), entry()},
		{"an entry with a co-tenancy alone and a whole-GPU entry", func() v1alpha1.ExpectedPerformance {
			e := entry()
			e.CoTenancy = ptr.To(int32(2))
			return e
		}(), entry()},
		{"an entry with a share alone and a whole-GPU entry", func() v1alpha1.ExpectedPerformance {
			e := entry()
			s := v1alpha1.ShareQuantity("24Gi")
			e.Share = &s
			return e
		}(), entry()},
	}
	for _, tc := range accepted {
		t.Run("accept "+tc.name, func(t *testing.T) {
			_, err := profileWith(t, tc.a, tc.b)
			must(t, err, "create "+tc.name)
		})
	}
	t.Run("accept 32 entries of 32 shares and co-tenancies", func(t *testing.T) {
		var es []v1alpha1.ExpectedPerformance
		for i := 1; i <= 32; i++ {
			es = append(es, sharedEntry(strings.Repeat("1", i%9+1)+"Mi", int32(i%16+1)))
		}
		_, err := profileWith(t, es...)
		must(t, err, "create 32 shared entries")
	})
	t.Run("refuse 32 shared entries whose last repeats the first", func(t *testing.T) {
		var es []v1alpha1.ExpectedPerformance
		for i := 1; i <= 31; i++ {
			es = append(es, sharedEntry(strings.Repeat("1", i%9+1)+"Mi", int32(i%16+1)))
		}
		es = append(es, es[0])
		_, err := profileWith(t, es...)
		requireRefused(t, err, msgUnique)
	})
}

// A shared entry, and a partition's gpuMemory, are stored as written.
func TestShareFieldsOfAProfileAreStoredAsWritten(t *testing.T) {
	p := newProfile(uniq("share"))
	q := resource.MustParse("80Gi")
	p.Spec.Partitions[0].GPUMemory = &q
	p.Spec.ExpectedPerformance = []v1alpha1.ExpectedPerformance{sharedEntry("24Gi", 2)}
	must(t, c.Create(bg(), p), "create a profile with a partition's gpuMemory and a shared entry")
	cleanup(t, p)
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("PlatformProfile"))
	u.SetName(p.Name)
	spec := storedSpec(t, u)
	parts, _, _ := unstructured.NestedSlice(spec, "partitions")
	if got := parts[0].(map[string]any)["gpuMemory"]; got != "80Gi" {
		t.Errorf("partitions[0].gpuMemory reads back %v, want 80Gi", got)
	}
	entries, _, _ := unstructured.NestedSlice(spec, "expectedPerformance")
	e := entries[0].(map[string]any)
	if e["share"] != "24Gi" || e["coTenancy"] != int64(2) {
		t.Errorf("the entry reads back share %v (%T) and coTenancy %v (%T), want 24Gi and 2", e["share"], e["share"], e["coTenancy"], e["coTenancy"])
	}
}
