package lifecycle

// Rows for the folds of PR D3's review round (HBEP-259, phase 1, Handover: One slot, One time, every member at once; The
// joined mark; Operational readiness 2). Every share record is literal JSON under the annotation's literal key (shKey);
// every expected count is written out.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// TestASharedAllocationCountsOneHandoverInAnExtrasUnits: md-x's x1 and md-z's z1, joined, are the chosen primaries on
// md-x's shareable alloc-x1, whose job is pending, on provider-a. The unit set another deployment's extra reads there
// holds one handover for alloc-x1, the one joint replacement its members will make (One slot), and no Allocation of z1's
// own in flight: z1's view holds the Allocation it joined, though it is labelled for md-x (The joined mark).
func TestASharedAllocationCountsOneHandoverInAnExtrasUnits(t *testing.T) {
	f := &unitFx{}
	f.md("md-x", nil)
	f.md("md-z", nil)
	f.inst("md-x", "x1", provA, "uid-x1", hoT(8, 0, 10), v1alpha1.InstancePending, nil)
	f.alloc("md-x", "x1", provA, false)
	a := f.objs[len(f.objs)-1].(*v1alpha1.Allocation)
	a.Annotations = map[string]string{apsShareable: "true", shKey: `[{"deployment":"md-x","instance":"x1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-x1"},` +
		`{"deployment":"md-z","instance":"z1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-z1"}]`}
	z1 := f.inst("md-z", "z1", provA, "uid-z1", hoT(8, 0, 20), v1alpha1.InstancePending, map[string]string{apsJoined: "auid-x1"})
	z1.Spec.AllocationRef.Name = "alloc-x1"
	f.md("md-u", nil)
	var handovers, owns []string
	for _, u := range unitsOf(t, f, provA, rigNS+"/md-u") {
		switch u.role {
		case roleHandover:
			handovers = append(handovers, string(u.uid))
		case roleOwn:
			owns = append(owns, string(u.uid))
		}
	}
	if len(handovers) != 1 || len(owns) != 0 {
		t.Errorf("handover units %v and own-Allocation units %v; want one handover for alloc-x1 and no own Allocation in flight", handovers, owns)
	}
}

// TestAMemberPlansFromTheSharedAllocationsOwnWait: md-z's z1 is on md-x's shared alloc-a, whose job waited 20 min in the
// queue, a wait the Provider has not recorded yet. md-z's pass plans from that wait, as md-x's does from its own
// Allocation's, so both reach the joint replacement's time together (One time, every member at once).
func TestAMemberPlansFromTheSharedAllocationsOwnWait(t *testing.T) {
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "[]")
	sub := metav1.NewTime(shT0.Add(-2*time.Hour - 20*time.Minute))
	a.Status.AtProvider.SubmitTime, a.Status.AtProvider.JobID = &sub, "9001"
	pv := keepOnFailureView()
	p := &pass{foreign: map[string]*v1alpha1.Allocation{"alloc-a": a}, allocs: map[string]*v1alpha1.Allocation{}}
	waits := p.planningWaits(pv)
	if len(waits) != 1 || waits[0].JobID != "9001" || waits[0].StartTime.Sub(waits[0].SubmitTime.Time) != 20*time.Minute {
		t.Errorf("md-z's planning waits are %+v; want alloc-a's own, job 9001, 20 min", waits)
	}
}

// TestACutShortJointReplacementStillClaimsForItsMembers (Operational readiness 2: a pass cut short between the
// Instance and its Allocation is finished by the next): md-x's joint replacement's Allocation create fails once, after
// its Instance x2 was created. The next pass makes the Allocation for x2 (ensureAllocation), under the share group's
// lock, so its create request still carries md-z's unconfirmed claim beside x2's confirmed one.
func TestACutShortJointReplacementStillClaimsForItsMembers(t *testing.T) {
	var armed atomic.Bool
	funcs := interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*v1alpha1.Allocation); ok && armed.CompareAndSwap(true, false) {
			return errors.New("the API server is unavailable")
		}
		return c.Create(ctx, obj, opts...)
	}}
	rg, alloc := jrGroup(t, withHostDialed(), withInterceptors(funcs))
	ds := jrDrainStart(t, rg, "md-x", alloc)
	armed.Store(true)
	var joint string
	for joint == "" {
		if rg.clock.Now().After(ds) {
			t.Fatalf("md-x made no joint replacement by its drain start")
		}
		rg.clock.Advance(time.Minute)
		jrPasses(rg, "md-x") // a failed pass is run again, as the work queue would
		joint = jrOther(rg, "md-x", alloc)
	}
	if armed.Load() {
		t.Fatalf("the joint replacement %s was made without its first create failing", joint)
	}
	var x2 types.UID
	for _, in := range rg.instances("md-x") {
		if in.Spec.AllocationRef.Name == joint {
			x2 = in.UID
		}
	}
	rec := psRecord(t, psAlloc(rg, joint))
	if len(rec) != 2 || rec[0].Deployment != "md-x" || rec[0].UID != string(x2) || rec[1].Deployment != "md-z" || rec[1].UID != "" || !strings.HasPrefix(rec[1].Instance, "md-z-") {
		t.Errorf("the joint replacement %s, made after its create was cut short: record %+v; want md-x's claim confirmed with its Instance's UID, then md-z's unconfirmed", joint, rec)
	}
}
