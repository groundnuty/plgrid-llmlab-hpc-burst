package lifecycle

// A joined replacement whose Allocation is gone holds no slot for one (HBEP-259, phase 1, The joined mark: "a joined
// Instance whose Allocation is gone never has an Allocation created for it under its name"; HBEP-7, Provisioning,
// Per-user limits: a replacement holds its own slot only for an Allocation that will be made). On the rig, over the fake
// Slurm, in host-dialed mode (a cap of 2 Allocations): md-y's primary holds one slot; md-z's replacement z2, joined to an
// Allocation by a UID no Allocation of its name carries, would hold the other if it held one for its own Allocation, and
// md-u's first primary would wait. Only md-y's and md-u's passes run, so z2 stays as stored.

import (
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// TestAGoneJoinedReplacementHoldsNoSlot: z2 names an Allocation that is gone (no Allocation of its name), or one of its
// name with another UID than its mark's (the Allocation it joined is gone and the name was used again: md-y's own). In
// both, md-y's Allocation holds 1 of the 2 slots, z2 holds none, and md-u's first primary is created: 1 + 1 = 2.
func TestAGoneJoinedReplacementHoldsNoSlot(t *testing.T) {
	for _, tc := range []struct {
		name string
		// on names the Allocation z2 names, given md-y's Allocation's name.
		on func(yAlloc string) string
	}{
		{"its Allocation is gone", func(string) string { return "md-z-gone1" }},
		{"an Allocation of its name with another UID", func(y string) string { return y }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := psRig(t, withHostDialed())
			rg.create(mdSpec("md-y"))
			yAlloc := psPlace(rg, "md-y").Spec.AllocationRef.Name
			rg.create(psShared("md-z", "24Gi", "md-x"))
			psHandInstance(rg, "z2", "md-z", tc.on(yAlloc),
				map[string]string{apsJoined: "uid-of-an-allocation-that-is-gone", v1alpha1.AnnotationPredecessor: "z1"},
				v1alpha1.InstanceStatus{Phase: v1alpha1.InstancePending})
			rg.create(mdSpec("md-u"))
			u := psPlace(rg, "md-u")
			if a := psAlloc(rg, u.Spec.AllocationRef.Name); a.Labels[v1alpha1.LabelModelDeployment] != "md-u" {
				t.Errorf("md-u's Instance is on %s, of %s; want its own new Allocation", a.Name, a.Labels[v1alpha1.LabelModelDeployment])
			}
			if n := rg.slotHolders(); n != 2 {
				t.Errorf("%d Allocations hold a slot, want 2: md-y's and md-u's", n)
			}
			if z2 := rg.instance("z2"); z2.Status.Phase != v1alpha1.InstancePending {
				t.Errorf("z2 is %s, want it pending as stored (no pass of md-z ran)", z2.Status.Phase)
			}
		})
	}
}
