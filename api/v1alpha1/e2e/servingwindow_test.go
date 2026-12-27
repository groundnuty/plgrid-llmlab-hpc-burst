package e2e

import (
	"testing"

	"k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The one-off serving window's validation (HBEP-7, The one-off serving window, The other fields; Test plan,
// Validation): instances 0 or 1 with servingWindow; a served source only; at least one minute; and the field's presence
// fixed after creation. The schema defaults of hedgeWidth and overAllocation (2 and 1), applied before validation, are
// not refused: a windowed deployment ignores them.
func TestServingWindowValidation(t *testing.T) {
	window := func(d string) func(*v1alpha1.ModelDeployment) {
		return func(md *v1alpha1.ModelDeployment) {
			md.Spec.ServingWindow = ptr.To(v1alpha1.Duration(d))
			md.Spec.Instances = 1
		}
	}
	managed := &v1alpha1.ManagedCatalogEntry{Platform: "example-managed", CatalogName: "example-model-27b"}
	runMDCases(t, []mdCase{
		{"instances 2 with a window", func(md *v1alpha1.ModelDeployment) { window("2h")(md); md.Spec.Instances = 2 }, "instances 0 or 1"},
		{"a window under one minute", window("59s"), "at least one minute"},
		{"a window on a managed catalog entry", func(md *v1alpha1.ModelDeployment) {
			window("2h")(md)
			md.Spec.Source = v1alpha1.ModelSource{Managed: managed}
			md.Spec.Workload = nil
		}, "served source only"},
	}, []mdCase{
		{"a window of one minute", window("1m"), ""},
		{"a window of two hours, instances 1, the schema defaults of hedgeWidth and overAllocation", func(md *v1alpha1.ModelDeployment) {
			window("2h")(md)
			md.Spec.HedgeWidth, md.Spec.OverAllocation = nil, nil
		}, ""},
		{"a window with instances 0", func(md *v1alpha1.ModelDeployment) { window("2h")(md); md.Spec.Instances = 0 }, ""},
	})

	ns := newNamespace(t)
	t.Run("the window can't be added to an existing deployment", func(t *testing.T) {
		md := newModelDeployment(ns, uniq("md"))
		md.Spec.Instances = 1
		must(t, c.Create(bg(), md), "create ModelDeployment")
		md.Spec.ServingWindow = ptr.To(v1alpha1.Duration("2h"))
		requireRefused(t, c.Update(bg(), md), "can't be added to or removed from an existing deployment")
	})
	t.Run("nor removed from one", func(t *testing.T) {
		md := newModelDeployment(ns, uniq("md"))
		md.Spec.Instances = 1
		md.Spec.ServingWindow = ptr.To(v1alpha1.Duration("2h"))
		must(t, c.Create(bg(), md), "create ModelDeployment")
		md.Spec.ServingWindow = nil
		requireRefused(t, c.Update(bg(), md), "can't be added to or removed from an existing deployment")
	})
	t.Run("its value may change", func(t *testing.T) {
		md := newModelDeployment(ns, uniq("md"))
		md.Spec.Instances = 1
		md.Spec.ServingWindow = ptr.To(v1alpha1.Duration("2h"))
		must(t, c.Create(bg(), md), "create ModelDeployment")
		md.Spec.ServingWindow = ptr.To(v1alpha1.Duration("10h"))
		must(t, c.Update(bg(), md), "raise the window")
	})
	t.Run("the defaults are applied, not refused", func(t *testing.T) {
		md := newModelDeployment(ns, uniq("md"))
		md.Spec.Instances = 1
		md.Spec.ServingWindow = ptr.To(v1alpha1.Duration("2h"))
		md.Spec.HedgeWidth, md.Spec.OverAllocation = nil, nil
		must(t, c.Create(bg(), md), "create ModelDeployment")
		if md.Spec.HedgeWidthCount() != 2 || md.Spec.OverAllocationCount() != 1 {
			t.Errorf("hedgeWidth %d, overAllocation %d after create, want the schema defaults 2 and 1", md.Spec.HedgeWidthCount(), md.Spec.OverAllocationCount())
		}
	})
}
