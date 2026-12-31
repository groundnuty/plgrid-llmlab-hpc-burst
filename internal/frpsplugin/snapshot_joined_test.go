package frpsplugin

// The joined mark honoured by the tunnel admission's snapshot (HBEP-259, phase 1, The joined mark; #259 comment
// 8248992477): an Instance whose joined mark names an earlier Allocation of its Allocation's name is not admitted under
// today's Allocation of that name. Every value is written out.

import (
	"reflect"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

func TestASnapshotAdmitsAJoinedInstanceOnlyUnderTheAllocationItJoined(t *testing.T) {
	a := testAlloc("team-a", "alloc-a", "uid-today", v1alpha1.AllocationRunning)
	a.Annotations = map[string]string{"hpcburst.groundnuty.github.io/shares": "[]"}
	z0 := testInst("team-a", "z0", "uid-z0", "alloc-a", v1alpha1.InstanceReady)
	z0.Annotations = map[string]string{"hpcburst.groundnuty.github.io/joined": "uid-earlier"}
	z1 := testInst("team-a", "z1", "uid-z1", "alloc-a", v1alpha1.InstanceReady)
	z1.Annotations = map[string]string{"hpcburst.groundnuty.github.io/joined": "uid-today"}
	x1 := testInst("team-a", "x1", "uid-x1", "alloc-a", v1alpha1.InstanceReady)
	snap, _ := BuildSnapshot([]v1alpha1.Allocation{a}, []v1alpha1.Instance{z0, z1, x1}, credFiles{"uid-today": tokD}.read)
	if len(snap.Allocations) != 1 || !reflect.DeepEqual(snap.Allocations[0].Instances, []string{"uid-x1", "uid-z1"}) {
		t.Errorf("the snapshot is %+v; want alloc-a admitting x1 and z1, not z0, which joined uid-earlier", snap.Allocations)
	}
}
