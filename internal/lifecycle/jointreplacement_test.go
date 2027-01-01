package lifecycle

// A shared Allocation's handover (HBEP-259, phase 1, Handover: One slot; One time, every member at once; HBEP-7,
// Provisioning, Per-user limits). On the rig, over the fake Slurm: md-x and md-z, each sharing 24Gi with the other,
// placed on one Allocation of an 8 h lease, its job started; its agent is registered by hand with the instances
// capability and runs nothing, and both Instances are made ready by hand, as its reports would make them, so they
// serve as primaries until a handover. Every share record is read back by encoding/json (psRecord); every expected
// count is written out.

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// jrGroup places md-x, then md-z, on one shareable Allocation and steps the rig until its job runs; the agent registers
// one GPU of 81,920 MiB with the instances capability, each deployment's pass runs twice, and both Instances are made
// ready. It returns the rig and the Allocation's name.
func jrGroup(t *testing.T, opts ...rigOption) (*rig, string) {
	t.Helper()
	rg := psRig(t, append([]rigOption{withMaxTime(8 * time.Hour)}, opts...)...)
	rg.noAgents = true
	rg.create(psShared("md-x", "24Gi", "md-z"))
	rg.create(psShared("md-z", "24Gi", "md-x"))
	alloc := psPlace(rg, "md-x").Spec.AllocationRef.Name
	if z1 := psPlace(rg, "md-z"); z1.Spec.AllocationRef.Name != alloc {
		t.Fatalf("md-z's Instance is on %s, want %s", z1.Spec.AllocationRef.Name, alloc)
	}
	rg.until(10*time.Minute, 10*time.Second, "the group's job runs", func() bool {
		return psAlloc(rg, alloc).Status.AtProvider.Phase == v1alpha1.AllocationRunning
	})
	jrRegister(t, rg, alloc)
	jrPasses(rg, "md-x", "md-z")
	jrPasses(rg, "md-x", "md-z")
	for _, md := range []string{"md-x", "md-z"} {
		in := sfOn(t, rg, md, alloc)
		rt := metav1.NewTime(rg.clock.Now())
		in.Status.Phase, in.Status.ReadyTime = v1alpha1.InstanceReady, &rt
		if err := rg.c.Status().Update(rg.ctx, in); err != nil {
			t.Fatalf("make %s ready: %v", in.Name, err)
		}
	}
	jrPasses(rg, "md-x", "md-z")
	return rg, alloc
}

// jrRegister registers the Allocation's agent by hand: one GPU of 81,920 MiB, with the instances capability.
func jrRegister(t *testing.T, rg *rig, alloc string) {
	t.Helper()
	a := psAlloc(rg, alloc)
	c := agentapi.Caller{Namespace: rigNS, Allocation: alloc, AllocationUID: string(a.UID), AgentInstanceID: sfAgent, JobID: a.Annotations[v1alpha1.AnnotationJobID]}
	if _, err := rg.backend.Register(rg.ctx, c, agentapi.RegisterRequest{Node: "node-1", CPUArch: rigArch,
		GPUs: []agentapi.GPU{{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920}}, Instances: true}); err != nil {
		t.Fatal(err)
	}
}

// jrPasses runs the Provider's pass, then the named deployments' passes, in that order (jrReconcile).
func jrPasses(rg *rig, names ...string) {
	rg.t.Helper()
	if err := rg.prov.Sync(rg.ctx); err != nil {
		rg.t.Fatalf("provider sync: %v", err)
	}
	jrReconcile(rg, names...)
}

// jrReconcile runs the named deployments' passes, in that order, each retried once after an error, as the work queue
// retries a pass (a write's conflict on the fake client).
func jrReconcile(rg *rig, names ...string) {
	rg.t.Helper()
	for _, n := range names {
		if _, err := rg.r.Reconcile(rg.ctx, psRequest(n)); err != nil {
			if _, err := rg.r.Reconcile(rg.ctx, psRequest(n)); err != nil {
				rg.t.Fatalf("reconcile %s at %s: %v", n, rg.clock.Now().Format(time.RFC3339), err)
			}
		}
	}
}

// jrStartToReady records the deployment's start-to-ready in the rig's class as d, measured an hour from now, so the one
// its ready Instance measures doesn't replace it.
func jrStartToReady(t *testing.T, rg *rig, md, d string) {
	t.Helper()
	m := rg.md(md)
	m.Status.StartToReady = []v1alpha1.ClassStartToReady{{AcceleratorClass: v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch},
		Duration: v1alpha1.Duration(d), Instance: "an-earlier-instance", MeasuredTime: metav1.NewTime(rg.clock.Now().Add(time.Hour))}}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
}

// jrDrainStart is the deployment's Instance's drain start on the Allocation: its lease end minus the default drain
// window, 2 h 10 min.
func jrDrainStart(t *testing.T, rg *rig, md, alloc string) time.Time {
	t.Helper()
	in := sfOn(t, rg, md, alloc)
	if in.Status.LeaseEnd == nil {
		t.Fatalf("%s's Instance %s has no lease end", md, in.Name)
	}
	return in.Status.LeaseEnd.Add(-(2*time.Hour + 10*time.Minute))
}

// jrOther is the Allocation of md other than alloc, "" for none.
func jrOther(rg *rig, md, alloc string) string {
	for _, a := range rg.allocations(md) {
		if a.Name != alloc {
			return a.Name
		}
	}
	return ""
}

// TestASharedAllocationReservesOneReplacementSlot (HBEP-259, phase 1, Handover: One slot): md-x's and md-z's primaries
// both serve past their drain start, each would reserve a replacement slot, and their shared Allocation reserves one.
// With a submit limit of 3, md-u's first primary is created: 1 Allocation + 1 reserved slot + md-u's = 3; two reserved
// slots would make 4. In host-dialed mode (a cap of 2) it waits: 1 + 1 = 2, SubmitLimitReached naming one more slot
// reserved, which a shared Allocation still reserves.
func TestASharedAllocationReservesOneReplacementSlot(t *testing.T) {
	t.Run("a submit limit of 3: md-u's primary is created", func(t *testing.T) {
		rg, _ := jrGroup(t, withProfile(func(s *v1alpha1.PlatformProfileSpec) {
			s.QOS = []v1alpha1.QOSProfile{{Name: "example-s3", MaxSubmitPerUser: i32(3)}}
		}), withProviderQOS("example-s3"))
		rg.create(mdSpec("md-u"))
		u := psPlace(rg, "md-u")
		if a := psAlloc(rg, u.Spec.AllocationRef.Name); a.Labels[v1alpha1.LabelModelDeployment] != "md-u" {
			t.Errorf("md-u's Instance is on %s, want its own Allocation", a.Name)
		}
	})
	t.Run("host-dialed, a cap of 2: md-u's primary waits for the one reserved slot", func(t *testing.T) {
		rg, _ := jrGroup(t, withHostDialed())
		rg.create(mdSpec("md-u"))
		for range 3 {
			jrPasses(rg, "md-u")
			rg.clock.Advance(time.Second)
		}
		waitsNaming(t, rg, "md-u", "")
		if c := rg.condition("md-u", v1alpha1.ConditionDegraded); !strings.Contains(c.Message, "1 more slots are reserved for the handovers of ") {
			t.Errorf("md-u is Degraded %q, want it to name the one slot the shared Allocation reserves", c.Message)
		}
	})
}

// TestTheJointReplacementClaimsForEveryMemberAtOnce (HBEP-259, phase 1, Handover: One time, every member at once), in
// host-dialed mode: md-z's start-to-ready is 3 h, md-x's the one measured on its ready Instance, seconds, so md-z's
// planned time is at least 3 h 30 min before its drain start (with the Provider's wait and the 30 min margin) and
// md-x's about 30 min before. Only md-x's passes
// run: it creates the joint replacement at md-z's earlier time, not its own; the create request carries md-x's new
// Instance's claim, confirmed with its UID, and an unconfirmed claim for md-z under a name md-x chose. Then md-z's pass
// creates its replacement on the joint replacement under that claim, with the joined mark, and confirms it, though
// the old and the new Allocations hold both slots: it needs none. Two Allocations hold a slot, never a third.
func TestTheJointReplacementClaimsForEveryMemberAtOnce(t *testing.T) {
	rg, alloc := jrGroup(t, withHostDialed())
	jrStartToReady(t, rg, "md-z", "3h")
	ds := jrDrainStart(t, rg, "md-x", alloc)
	var joint string
	for joint == "" {
		if rg.clock.Now().After(ds.Add(-2 * time.Hour)) {
			t.Fatalf("at %s md-x has made no joint replacement, past md-z's planned time", rg.clock.Now().Format(time.RFC3339))
		}
		rg.clock.Advance(time.Minute)
		jrPasses(rg, "md-x")
		joint = jrOther(rg, "md-x", alloc)
	}
	if latest := ds.Add(-(3*time.Hour + 30*time.Minute) + time.Minute); rg.clock.Now().After(latest) {
		t.Errorf("the joint replacement was made at %s, after %s: md-x waited for its own time, not the earliest member's",
			rg.clock.Now().Format(time.RFC3339), latest.Format(time.RFC3339))
	}
	var x2 *v1alpha1.Instance
	for _, in := range rg.instances("md-x") {
		if in.Spec.AllocationRef.Name == joint {
			x2 = &in
		}
	}
	if x2 == nil {
		t.Fatalf("md-x has no Instance on its joint replacement %s", joint)
	}
	a := psAlloc(rg, joint)
	rec := psRecord(t, a)
	if a.Annotations[apsShareable] != "true" || len(rec) != 2 || rec[0].Deployment != "md-x" || rec[0].Instance != x2.Name || rec[0].UID != string(x2.UID) ||
		rec[1].Deployment != "md-z" || rec[1].UID != "" || !strings.HasPrefix(rec[1].Instance, "md-z-") || rec[1].GPUMemory != "24Gi" {
		t.Fatalf("the joint replacement %s: shareable %q, record %+v; want md-x's claim confirmed with %s's UID, then md-z's unconfirmed under a name md-x chose",
			joint, a.Annotations[apsShareable], rec, x2.Name)
	}
	zName := rec[1].Instance
	jrReconcile(rg, "md-z") // before the joint replacement's job starts: no Provider pass between
	z2 := rg.instance(zName)
	if z2 == nil || z2.Spec.AllocationRef.Name != joint || z2.Annotations[apsJoined] != string(a.UID) || z2.Annotations[v1alpha1.AnnotationPredecessor] == "" {
		t.Fatalf("md-z's replacement under its claim: %+v; want Instance %s on %s, joined to it, naming its predecessor", z2, zName, joint)
	}
	if rec := psRecord(t, psAlloc(rg, joint)); len(rec) != 2 || rec[1].Instance != zName || rec[1].UID != string(z2.UID) {
		t.Errorf("the joint replacement's record %+v; want md-z's claim confirmed with %s's UID", rec, zName)
	}
	if n := len(rg.allocations("md-z")); n != 0 {
		t.Errorf("md-z has %d Allocations of its own, want none: it joined the joint replacement", n)
	}
	if n := rg.slotHolders(); n != 2 {
		t.Errorf("%d Allocations hold a slot, want 2: the old shared one and the joint replacement", n)
	}
}

// TestALateMemberHandsOverWithAPlannedGap (HBEP-259, phase 1, Handover: One slot, "a member whose confirm loses to the
// joint replacement's job start has no seat on it, so at host-dialed mode's cap of 2 ... it hands over with no-overlap
// mode's planned gap"): md-x makes the joint replacement, and its job starts before md-z's pass runs again. md-z has
// no seat (the job started) and no slot (the old and the new Allocations hold both): it makes no replacement and no
// Allocation, and its handover is no-overlap mode's planned gap, never ReplacementLate, through to its drain start; its
// own pass removes its unconfirmed claim on the started joint replacement, which can no longer be used.
func TestALateMemberHandsOverWithAPlannedGap(t *testing.T) {
	rg, alloc := jrGroup(t, withHostDialed())
	jrStartToReady(t, rg, "md-z", "1h") // md-z's ReplacementLate falls 1 h before its drain start
	ds := jrDrainStart(t, rg, "md-x", alloc)
	var joint string
	for joint == "" {
		if rg.clock.Now().After(ds) {
			t.Fatalf("md-x made no joint replacement by its drain start")
		}
		rg.clock.Advance(time.Minute)
		jrPasses(rg, "md-x")
		joint = jrOther(rg, "md-x", alloc)
	}
	for psAlloc(rg, joint).Status.AtProvider.Phase != v1alpha1.AllocationRunning {
		if rg.clock.Now().After(ds) {
			t.Fatalf("the joint replacement %s's job never started", joint)
		}
		rg.clock.Advance(10 * time.Second)
		jrPasses(rg, "md-x")
	}
	jrRegister(t, rg, joint)
	// Through md-z's ReplacementLate time, 1 h before its drain start, and 5 min past it (the joint replacement's own
	// Instance, never ready here, has not reached its start deadline yet).
	for !rg.clock.Now().After(ds.Add(-55 * time.Minute)) {
		jrPasses(rg, "md-x", "md-z")
		if c := rg.condition("md-z", v1alpha1.ConditionDegraded); c.Reason == v1alpha1.ReasonReplacementLate {
			t.Fatalf("at %s md-z is Degraded ReplacementLate (%q): a late member with no seat and no slot hands over with a planned gap", rg.clock.Now().Format(time.RFC3339), c.Message)
		}
		if n := len(rg.instances("md-z")); n != 1 {
			t.Fatalf("at %s md-z has %d Instances, want its primary alone", rg.clock.Now().Format(time.RFC3339), n)
		}
		if n := len(rg.allocations("md-z")) + rg.slotHolders(); n != 2 {
			t.Fatalf("at %s md-z's Allocations plus the slot holders are %d, want 0 + 2", rg.clock.Now().Format(time.RFC3339), n)
		}
		rg.clock.Advance(5 * time.Minute)
	}
	if got := strings.Join(psClaims(t, psAlloc(rg, joint)), ","); !strings.HasPrefix(got, "md-x/") || strings.Contains(got, "md-z/") {
		t.Errorf("the joint replacement's record holds %q; want md-x's claim alone: md-z's unconfirmed claim on a started job is removed by its own pass", got)
	}
}

// TestAHeldMemberGetsNoJointClaim (HBEP-259, phase 1, Cases: "A member is held (the crash-loop hold): it places
// nothing; the others serve on, and the joint replacement claims no room for it"): md-z's z1 serves on md-x's shared
// alloc-a beside x1. With an unlifted crash-loop hold record of md-z for z1's deployment ID in the Provider's class, z1
// is no member that will need a replacement (jointMembers), so its time doesn't set the joint replacement's and it gets
// no claim; with the hold lifted, or none, it is one. The hold record is literal JSON.
func TestAHeldMemberGetsNoJointClaim(t *testing.T) {
	const zID = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	for _, tc := range []struct {
		name   string
		lifted string // the hold record's lifted annotation, "" for none
		hold   bool
		want   int
	}{
		{"held: no member", "", true, 0},
		{"its hold lifted: a member", "an Instance of the held ID is ready at 2026-12-30T07:00:00Z", true, 1},
		{"no hold: a member", "", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mdx, mdz := psShared("md-x", "24Gi", "md-z"), psShared("md-z", "24Gi", "md-x")
			mdx.Namespace, mdx.UID, mdz.Namespace, mdz.UID = rigNS, newUID(), rigNS, newUID()
			x1, z1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("z1", mdz, "alloc-a", v1alpha1.InstanceReady)
			z1.Spec.DeploymentID = zID
			a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, `[`+sfClaim("md-x", "x1", 0, x1.UID)+`,`+sfClaim("md-z", "z1", 0, z1.UID)+`]`)
			a.Annotations[apsShareable] = "true"
			z1.Annotations = map[string]string{apsJoined: string(a.UID)}
			objs := []client.Object{mdx, mdz, a, x1, z1}
			if tc.hold {
				rec := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "hold-md-z", Namespace: rigNS,
					Labels:      map[string]string{"hpcburst.groundnuty.github.io/record": "crash-loop-hold", v1alpha1.LabelModelDeployment: "md-z"},
					Annotations: map[string]string{"hpcburst.groundnuty.github.io/model-deployment": "md-z"}}, Revision: 1,
					Data: runtime.RawExtension{Raw: []byte(`{"trigger":"RestartLoop","instance":"z0","instanceUID":"uid-z0","endTime":"2026-12-30T06:00:00Z",` +
						`"class":{"gpuModel":"` + rigGPU + `","cpuArch":"` + rigArch + `"},"deploymentID":"` + zID + `","firstStart":false}`)}}
				if tc.lifted != "" {
					rec.Annotations["hpcburst.groundnuty.github.io/crash-loop-hold-lifted"] = tc.lifted
				}
				objs = append(objs, rec)
			}
			f := newSfFix(t, objs...)
			p := f.pass("md-x", shT0)
			ms, err := p.jointMembers(p.allocNamed("alloc-a"), keepOnFailureView())
			if err != nil {
				t.Fatal(err)
			}
			if len(ms) != tc.want || (tc.want == 1 && ms[0].in.Name != "z1") {
				t.Errorf("%d joint members, want %d (z1)", len(ms), tc.want)
			}
		})
	}
}
