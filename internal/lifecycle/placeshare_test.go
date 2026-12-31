package lifecycle

// A share group's placement, behind the test-only switch (HBEP-259, phase 1, Placement: The group, Joining only before a
// job starts, The share record, An entry goes, The confirm, The joined mark; Validation by the controller; amended
// 2026-12-30). The rig runs the whole pass over the fake client and the fake Slurm; the fake-client rows run a pass's
// observe and step 6 alone, as PR C's rows do. Every share record a row seeds is JSON written here under the
// annotation's literal key (shKey), and every record a row reads is decoded here by encoding/json (psRecord): never
// through the codec or the code under test. The compare-and-swap races are placeshare_apiserver_test.go's, on a real API
// server.

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// psKeptWarm is the kept-warm mark's key, spelled out (HBEP-10, Kept warm).
const psKeptWarm = "hpcburst.groundnuty.github.io/kept-warm"

// psClaim is one claim of a share record as this file reads it back.
type psClaim struct {
	Deployment string `json:"deployment"`
	Instance   string `json:"instance"`
	GPUIndex   int32  `json:"gpuIndex"`
	GPUMemory  string `json:"gpuMemory"`
	CPUsPerGPU int32  `json:"cpusPerGpu"`
	MemPerGPU  string `json:"memPerGpu"`
	UID        string `json:"uid"`
}

// psRecord decodes a share record's annotation value; nil for none.
func psRecord(t *testing.T, a *v1alpha1.Allocation) []psClaim {
	t.Helper()
	v, ok := a.Annotations[shKey]
	if !ok {
		return nil
	}
	var out []psClaim
	if err := json.Unmarshal([]byte(v), &out); err != nil {
		t.Fatalf("Allocation %s's share record %q: %v", a.Name, v, err)
	}
	return out
}

// psClaims lists a record's claims as "deployment/instance" in order.
func psClaims(t *testing.T, a *v1alpha1.Allocation) []string {
	var out []string
	for _, c := range psRecord(t, a) {
		out = append(out, c.Deployment+"/"+c.Instance)
	}
	return out
}

// psRig is the rig with the switch on and an 80Gi GPU on its partition, its Provider Ready after one Provider pass.
func psRig(t *testing.T, opts ...rigOption) *rig {
	t.Helper()
	base := []rigOption{
		withConfig(func(c *Config) { c.sharing = true }),
		withPartition(func(p *v1alpha1.PartitionProfile) { p.GPUMemory = ptrTo(resource.MustParse("80Gi")) }),
	}
	rg := newRig(t, append(base, opts...)...)
	if err := rg.prov.Sync(rg.ctx); err != nil {
		t.Fatalf("the Provider's first pass: %v", err)
	}
	return rg
}

// psShared is a deployment with a share of gpuMemory naming with, its host share 4 CPUs and 32Gi.
func psShared(name, gpuMemory string, with ...string) *v1alpha1.ModelDeployment {
	md := sharedSpec(name)
	md.Spec.Share.GPUMemory = resource.MustParse(gpuMemory)
	md.Spec.Share.With = with
	md.Spec.Resources = memShare(i32(4), "32Gi")
	return md
}

func psRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: name}}
}

// psPlace runs the deployment's passes alone, with no Provider pass between them (so no job is submitted, and no
// Allocation's job starts), until it has a live Instance, at most five.
func psPlace(rg *rig, name string) *v1alpha1.Instance {
	rg.t.Helper()
	for range 5 {
		if _, err := rg.r.Reconcile(rg.ctx, psRequest(name)); err != nil {
			rg.t.Fatalf("reconcile %s: %v", name, err)
		}
		if live := rg.liveInstances(name); len(live) > 0 {
			return &live[0]
		}
		rg.clock.Advance(time.Second)
	}
	rg.t.Fatalf("%s placed no Instance in five passes; Degraded: %+v", name, rg.condition(name, v1alpha1.ConditionDegraded))
	return nil
}

// psAlloc reads an Allocation, failing when it is gone.
func psAlloc(rg *rig, name string) *v1alpha1.Allocation {
	rg.t.Helper()
	a, ok := rg.allocation(name)
	if !ok {
		rg.t.Fatalf("Allocation %s is gone", name)
	}
	return a
}

// psEdit changes an Allocation's metadata in the store.
func psEdit(rg *rig, name string, f func(*v1alpha1.Allocation)) {
	rg.t.Helper()
	a := psAlloc(rg, name)
	f(a)
	if err := rg.c.Update(rg.ctx, a); err != nil {
		rg.t.Fatalf("update Allocation %s: %v", name, err)
	}
}

// psAddClaim appends a claim, given as its JSON, to an Allocation's share record.
func psAddClaim(rg *rig, name, claim string) {
	rg.t.Helper()
	psEdit(rg, name, func(a *v1alpha1.Allocation) {
		a.Annotations[shKey] = strings.TrimSuffix(a.Annotations[shKey], "]") + "," + claim + "]"
	})
}

// psHandInstance stores an Instance of md on the Allocation, made by hand (no placement made it), with its status.
func psHandInstance(rg *rig, name, md, alloc string, annotations map[string]string, status v1alpha1.InstanceStatus) {
	rg.t.Helper()
	owner := rg.md(md)
	in := &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rigNS, Annotations: annotations, Finalizers: []string{v1alpha1.FinalizerDrain},
			Labels: map[string]string{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(md), v1alpha1.LabelProvider: rigProvider},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "ModelDeployment", Name: md,
				UID: owner.UID, Controller: ptrTo(true)}}},
		Spec: v1alpha1.InstanceSpec{AllocationRef: v1alpha1.ObjectReference{Name: alloc}},
	}
	rg.create(in)
	stored := rg.instance(name)
	stored.Status = status
	if err := rg.c.Status().Update(rg.ctx, stored); err != nil {
		rg.t.Fatalf("status of Instance %s: %v", name, err)
	}
}

// psEndedFailed is an ended Instance's status, failed (its release owed).
func psEndedFailed(at time.Time) v1alpha1.InstanceStatus {
	et := metav1.NewTime(at)
	return v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceEnded, EndReason: v1alpha1.ReasonQualificationFailed, EndTime: &et}
}

// TestAGroupIsPlacedOnOneAllocationInEitherOrder: md-x and md-z name each other; whichever is placed first creates one
// Allocation, its create request carrying the shareable mark and the creator's claim already confirmed with its
// Instance's UID, on the device at position 0; the other claims room on it and its Instance carries the joined mark; the
// record then holds two confirmed claims, and the group's job is submitted once. A claim never changes while its Instance
// lives: an edit of the creator's share after it is placed leaves its claim as it was written.
func TestAGroupIsPlacedOnOneAllocationInEitherOrder(t *testing.T) {
	for _, order := range [][2]string{{"md-x", "md-z"}, {"md-z", "md-x"}} {
		t.Run(order[0]+" then "+order[1], func(t *testing.T) {
			var created []map[string]string // each Allocation's annotations as its create request carried them
			rg := psRig(t, withInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if a, ok := obj.(*v1alpha1.Allocation); ok {
					created = append(created, maps.Clone(a.Annotations))
				}
				return c.Create(ctx, obj, opts...)
			}}))
			rg.batch.Enqueue(pfake.Script{QueueWait: 3 * time.Hour}) // the group's job waits in the queue while the test reads it
			rg.create(psShared("md-x", "24Gi", "md-z"))
			rg.create(psShared("md-z", "24Gi", "md-x"))
			first := psPlace(rg, order[0])
			second := psPlace(rg, order[1])
			if len(created) != 1 {
				t.Fatalf("%d Allocations created, want 1 for the group", len(created))
			}
			alloc := first.Spec.AllocationRef.Name
			a := psAlloc(rg, alloc)
			if created[0][apsShareable] != "true" {
				t.Errorf("the create request's annotations %v carry no shareable mark", created[0])
			}
			var atCreate []psClaim
			if err := json.Unmarshal([]byte(created[0][shKey]), &atCreate); err != nil {
				t.Fatalf("the create request's share record %q: %v", created[0][shKey], err)
			}
			want := psClaim{Deployment: order[0], Instance: first.Name, GPUIndex: 0, GPUMemory: "24Gi", CPUsPerGPU: 4, MemPerGPU: "32Gi", UID: string(first.UID)}
			if len(atCreate) != 1 || atCreate[0] != want {
				t.Errorf("the create request's record %+v, want the creator's confirmed claim alone, %+v", atCreate, want)
			}
			if second.Spec.AllocationRef.Name != alloc || second.Annotations[apsJoined] != string(a.UID) {
				t.Errorf("%s's Instance is on %s with joined mark %q, want it on %s marked %s", order[1], second.Spec.AllocationRef.Name, second.Annotations[apsJoined], alloc, a.UID)
			}
			if _, marked := first.Annotations[apsJoined]; marked {
				t.Errorf("the creator's Instance carries a joined mark: %v", first.Annotations)
			}
			got := psRecord(t, a)
			if len(got) != 2 || got[0].UID != string(first.UID) || got[1].Instance != second.Name || got[1].UID != string(second.UID) || got[1].GPUIndex != 0 {
				t.Errorf("the record %+v, want %s's claim and %s's, both confirmed, on position 0", got, first.Name, second.Name)
			}
			rg.run(time.Minute, 10*time.Second)
			if n := rg.submissions(); n != 1 {
				t.Errorf("%d submissions, want the group's one", n)
			}
			// A claim never changes while its Instance lives (#259, comment 8235032969, contract 2).
			rg.mutateMD(order[0], func(md *v1alpha1.ModelDeployment) { md.Spec.Share.GPUMemory = resource.MustParse("32Gi") })
			rg.run(20*time.Second, 10*time.Second)
			if c := psRecord(t, psAlloc(rg, alloc)); len(c) == 0 || c[0].Instance != first.Name || c[0].GPUMemory != "24Gi" {
				t.Errorf("after the creator's share became 32Gi its claim reads %+v, want %s at 24Gi as written", c, first.Name)
			}
		})
	}
}

// TestASharedDeploymentsJobIsSizedAtTheProfile: a deployment with a share asks for the job at the profile's per-GPU
// CPUs and memory (16 and 120Gi on the rig), not at its spec.resources (4 and 32Gi), which is what its Instance needs
// inside the job its group shares; the same spec.resources on an unshared deployment lowers its job, as before.
func TestASharedDeploymentsJobIsSizedAtTheProfile(t *testing.T) {
	rg := psRig(t)
	rg.create(psShared("md-x", "24Gi", "md-z"))
	unshared := mdSpec("md-u")
	unshared.Spec.Resources = memShare(i32(4), "32Gi")
	rg.create(unshared)
	for _, c := range []struct {
		md, mem string
		cpus    int32
	}{{"md-x", "120Gi", 16}, {"md-u", "32Gi", 4}} {
		in := psPlace(rg, c.md)
		b := psAlloc(rg, in.Spec.AllocationRef.Name).Spec.ForProvider.Batch
		if b.CPUsPerTask != c.cpus || b.Memory.String() != c.mem || b.GPUs != 1 {
			t.Errorf("%s's job asks for %d GPUs, %d CPUs and %s, want 1 GPU, %d CPUs and %s", c.md, b.GPUs, b.CPUsPerTask, b.Memory.String(), c.cpus, c.mem)
		}
	}
}

// TestTheControllersShareRefusals: against the profile (HBEP-259, phase 1, Validation by the controller), a share needs
// its partition's gpuMemory, a share above that gpuMemory minus a headroom of 5% is refused alone, and spec.resources
// above the profile is refused, never clamped; each is SpecUnsupported with nothing provisioned. A share at exactly 95%
// fits.
func TestTheControllersShareRefusals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		partition func(*v1alpha1.PartitionProfile)
		edit      func(*v1alpha1.ModelDeployment)
		why       string // "" when it is placed
		opts      []rigOption
		group     bool // md-x's group Allocation exists first, md-y naming it is the deployment judged
	}{
		{"a partition with no gpuMemory", func(p *v1alpha1.PartitionProfile) { p.GPUMemory = nil }, nil, "gives no gpuMemory", nil, false},
		{"a gpuMemory of 0", func(p *v1alpha1.PartitionProfile) { p.GPUMemory = ptrTo(resource.MustParse("0")) }, nil, "gives no gpuMemory", nil, false},
		{"a share above 95% of gpuMemory", nil, func(md *v1alpha1.ModelDeployment) { md.Spec.Share.GPUMemory = resource.MustParse("77Gi") }, "minus a headroom of 5%", nil, false},
		{"a share at exactly 95% of gpuMemory", nil, func(md *v1alpha1.ModelDeployment) { md.Spec.Share.GPUMemory = resource.MustParse("76Gi") }, "", nil, false},
		{"spec.resources above the profile", nil, func(md *v1alpha1.ModelDeployment) { md.Spec.Resources = memShare(i32(32), "32Gi") }, "is above partition", nil, false},
		{name: "spec.resources above the job its QOS caps", why: "is above the job Provider", opts: []rigOption{
			withProfile(func(s *v1alpha1.PlatformProfileSpec) {
				s.QOS = []v1alpha1.QOSProfile{{Name: "example-capped", MaxCPUsPerJob: i32(2)}}
			}),
			withProviderQOS("example-capped")}},
		{name: "no spec.resources, a group Allocation there", edit: func(md *v1alpha1.ModelDeployment) { md.Spec.Resources = nil }, why: "needs spec.resources", group: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opts []rigOption
			if tc.partition != nil {
				opts = append(opts, withPartition(func(p *v1alpha1.PartitionProfile) { tc.partition(p) }))
			}
			rg := psRig(t, append(opts, tc.opts...)...)
			if tc.why == "" {
				// A row that is placed keeps its job in the queue: the table judges placement, before any agent registers.
				// The rig's agent registers without the instances capability, which ends every claim once its job runs
				// (TestAMissingCapabilityEndsEveryClaim).
				rg.batch.Enqueue(pfake.Script{QueueWait: 3 * time.Hour})
			}
			judged, submitted := "md-x", 0
			if tc.group {
				rg.create(psShared("md-x", "24Gi", "md-y"))
				psPlace(rg, "md-x")
				judged = "md-y"
			}
			md := psShared(judged, "24Gi", "md-z", "md-x")
			if tc.edit != nil {
				tc.edit(md)
			}
			rg.create(md)
			provisionSettle(rg)
			if tc.group {
				submitted = 1 // md-x's own job
			}
			c := provisionDegraded(rg, judged)
			if tc.why == "" {
				if c.Reason == v1alpha1.ReasonSpecUnsupported || len(rg.allocations(judged)) != 1 {
					t.Fatalf("Degraded %s %q and %d Allocations, want it placed", c.Reason, c.Message, len(rg.allocations(judged)))
				}
				return
			}
			if c.Status != metav1.ConditionTrue || c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, tc.why) {
				t.Errorf("Degraded = %s/%s %q, want True/SpecUnsupported naming %q", c.Status, c.Reason, c.Message, tc.why)
			}
			if n := len(rg.instances(judged)) + len(rg.allocations(judged)) + rg.submissions() - submitted; n != 0 {
				t.Errorf("%d Instances, Allocations and submissions of %s, want none", n, judged)
			}
		})
	}
}

// TestAGroupIsMutual: a name not returned forms no group, so each runs alone on its own Allocation; a deployment's own
// name in its with is ignored; and a member that isn't named in turn by every deployment on an Allocation doesn't join it
// (the group is read as a clique).
func TestAGroupIsMutual(t *testing.T) {
	t.Run("a name not returned runs alone", func(t *testing.T) {
		rg := psRig(t)
		rg.create(psShared("md-x", "24Gi", "md-other"))
		rg.create(psShared("md-z", "24Gi", "md-x"))
		x1, z1 := psPlace(rg, "md-x"), psPlace(rg, "md-z")
		if x1.Spec.AllocationRef.Name == z1.Spec.AllocationRef.Name || z1.Annotations[apsJoined] != "" {
			t.Fatalf("md-z, which md-x doesn't name, joined md-x's Allocation %s", x1.Spec.AllocationRef.Name)
		}
		for _, in := range []*v1alpha1.Instance{x1, z1} {
			if got := psClaims(t, psAlloc(rg, in.Spec.AllocationRef.Name)); len(got) != 1 {
				t.Errorf("Allocation %s's record holds %v, want its creator's claim alone", in.Spec.AllocationRef.Name, got)
			}
		}
	})
	t.Run("its own name in with is ignored", func(t *testing.T) {
		rg := psRig(t)
		rg.create(psShared("md-x", "24Gi", "md-x", "md-z"))
		rg.create(psShared("md-z", "24Gi", "md-z", "md-x"))
		x1, z1 := psPlace(rg, "md-x"), psPlace(rg, "md-z")
		if z1.Spec.AllocationRef.Name != x1.Spec.AllocationRef.Name {
			t.Fatalf("md-z is on %s, md-x on %s: want one Allocation for the group", z1.Spec.AllocationRef.Name, x1.Spec.AllocationRef.Name)
		}
	})
	t.Run("a member not named in turn by every deployment on the Allocation doesn't join", func(t *testing.T) {
		rg := psRig(t)
		rg.create(psShared("md-x", "24Gi", "md-y", "md-z"))
		rg.create(psShared("md-y", "24Gi", "md-x", "md-z"))
		rg.create(psShared("md-z", "24Gi", "md-x")) // md-z doesn't name md-y
		x1 := psPlace(rg, "md-x")
		y1 := psPlace(rg, "md-y")
		z1 := psPlace(rg, "md-z")
		alloc := x1.Spec.AllocationRef.Name
		if y1.Spec.AllocationRef.Name != alloc {
			t.Fatalf("md-y is on %s, want md-x's %s", y1.Spec.AllocationRef.Name, alloc)
		}
		if z1.Spec.AllocationRef.Name == alloc {
			t.Errorf("md-z joined %s, where md-y, which it doesn't name, has a claim", alloc)
		}
		if got := strings.Join(psClaims(t, psAlloc(rg, alloc)), ","); got != "md-x/"+x1.Name+",md-y/"+y1.Name {
			t.Errorf("%s's record holds %s, want md-x's and md-y's claims", alloc, got)
		}
	})
}

// TestTwoMembersFromEmptyMakeOneAllocation: md-x's and md-z's passes run at once from nothing. md-x's pass holds the
// group's lock from its read of the group's Allocations through its two creates (it is held in its Instance's create),
// so md-z's pass waits for the lock, then reads md-x's Allocation and joins it: one Allocation, two confirmed claims.
func TestTwoMembersFromEmptyMakeOneAllocation(t *testing.T) {
	reached := make(chan string, 8)
	release := make(chan struct{})
	var hold atomic.Bool
	rg := psRig(t, withInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if in, ok := obj.(*v1alpha1.Instance); ok && hold.Load() {
			reached <- in.Labels[v1alpha1.LabelModelDeployment]
			<-release
		}
		return c.Create(ctx, obj, opts...)
	}}))
	for _, name := range []string{"md-x", "md-z"} {
		md := psShared(name, "24Gi", map[string]string{"md-x": "md-z", "md-z": "md-x"}[name])
		md.Spec.Instances = 0
		rg.create(md)
		// A pass with nothing to place resolves the deployment's identity first, so the two passes below race only in
		// placement.
		if _, err := rg.r.Reconcile(rg.ctx, psRequest(name)); err != nil {
			t.Fatal(err)
		}
		rg.mutateMD(name, func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 1 })
	}
	hold.Store(true)
	done := make(chan error, 2)
	run := func(name string) {
		_, err := rg.r.Reconcile(rg.ctx, psRequest(name))
		done <- err
	}
	go run("md-x")
	select {
	case who := <-reached:
		if who != v1alpha1.LabelValue("md-x") {
			t.Fatalf("the first Instance create is %s's, want md-x's", who)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("md-x's pass reached no Instance create")
	}
	go run("md-z")
	key := rigNS + "/md-x,md-z"
	deadline := time.Now().Add(30 * time.Second)
wait:
	for rg.r.groupLocks.waiters(key) != 1 {
		select {
		case who := <-reached:
			t.Errorf("%s's pass reached its Instance create while md-x's held the group's lock between its read and its create", who)
			break wait
		default:
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("md-z's pass neither waits for the group's lock nor creates an Instance")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatalf("a pass: %v", err)
		}
	}
	allocs := append(rg.allocations("md-x"), rg.allocations("md-z")...)
	if len(allocs) != 1 {
		t.Fatalf("%d Allocations for the group, want 1", len(allocs))
	}
	x, z := rg.liveInstances("md-x"), rg.liveInstances("md-z")
	if len(x) != 1 || len(z) != 1 {
		t.Fatalf("%d and %d live Instances, want one each", len(x), len(z))
	}
	got := psRecord(t, &allocs[0])
	if len(got) != 2 || got[0].UID != string(x[0].UID) || got[1].UID != string(z[0].UID) {
		t.Errorf("the record %+v, want md-x's and md-z's claims, each confirmed with its Instance's UID", got)
	}
}

// TestARestartBetweenAClaimAndItsInstancePlacesOnce: md-z's claim on md-x's Allocation is written, and its Instance's
// create fails; the next pass, after a controller restart or not, creates the Instance under the claim's name and confirms
// it: one claim and one Instance of md-z.
func TestARestartBetweenAClaimAndItsInstancePlacesOnce(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "a failed create is retried under its claim", true: "a controller restart between the claim and the create"}[restart], func(t *testing.T) {
			var fail atomic.Bool
			fail.Store(true)
			rg := psRig(t, withInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if in, ok := obj.(*v1alpha1.Instance); ok && in.Labels[v1alpha1.LabelModelDeployment] == v1alpha1.LabelValue("md-z") && fail.CompareAndSwap(true, false) {
					return errInjected
				}
				return c.Create(ctx, obj, opts...)
			}}))
			rg.create(psShared("md-x", "24Gi", "md-z"))
			rg.create(psShared("md-z", "24Gi", "md-x"))
			x1 := psPlace(rg, "md-x")
			alloc := x1.Spec.AllocationRef.Name
			if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-z")); err == nil || !strings.Contains(err.Error(), errInjected.Error()) {
				t.Fatalf("md-z's pass with its create failing returned %v, want the injected failure", err)
			}
			claims := psRecord(t, psAlloc(rg, alloc))
			if len(claims) != 2 || claims[1].Deployment != "md-z" || claims[1].UID != "" || len(rg.instances("md-z")) != 0 {
				t.Fatalf("after the failed create the record is %+v and md-z has %d Instances; want md-z's unconfirmed claim and no Instance", claims, len(rg.instances("md-z")))
			}
			claimed := claims[1].Instance
			if restart {
				rg.restartController()
			}
			z1 := psPlace(rg, "md-z")
			if z1.Name != claimed || z1.Spec.AllocationRef.Name != alloc {
				t.Errorf("md-z's Instance is %s on %s, want %s, its claim's name, on %s", z1.Name, z1.Spec.AllocationRef.Name, claimed, alloc)
			}
			var mine []psClaim
			for _, c := range psRecord(t, psAlloc(rg, alloc)) {
				if c.Deployment == "md-z" {
					mine = append(mine, c)
				}
			}
			if len(mine) != 1 || mine[0].Instance != z1.Name || mine[0].UID != string(z1.UID) || len(rg.instances("md-z")) != 1 {
				t.Errorf("md-z's claims %+v and %d Instances, want one claim, confirmed for %s, and one Instance", mine, len(rg.instances("md-z")), z1.Name)
			}
		})
	}
}

// TestAConfirmedClaimWhoseInstanceIsGoneIsSpent: md-z's claim on md-x's Allocation carries the UID of an Instance that no
// longer exists, so it is spent: md-z's next placement removes it and claims room afresh, under a new name, which it
// confirms; the spent claim is never reused.
func TestAConfirmedClaimWhoseInstanceIsGoneIsSpent(t *testing.T) {
	rg := psRig(t)
	rg.create(psShared("md-x", "24Gi", "md-z"))
	x1 := psPlace(rg, "md-x")
	alloc := x1.Spec.AllocationRef.Name
	psAddClaim(rg, alloc, `{"deployment":"md-z","instance":"md-z-spent","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"5bd0a1c2-0000-4000-8000-000000000001"}`)
	rg.create(psShared("md-z", "24Gi", "md-x"))
	z1 := psPlace(rg, "md-z")
	got := psRecord(t, psAlloc(rg, alloc))
	if len(got) != 2 || got[1].Instance != z1.Name || got[1].UID != string(z1.UID) || z1.Name == "md-z-spent" || z1.Spec.AllocationRef.Name != alloc {
		t.Errorf("the record %+v, md-z's Instance %s on %s; want the spent claim gone and %s's own claim, confirmed, on %s", got, z1.Name, z1.Spec.AllocationRef.Name, z1.Name, alloc)
	}
}

// TestUnusableClaimsAreRemoved (HBEP-259, phase 1, The share record: An entry goes): a claim that can no longer be used
// goes promptly: md-z's unconfirmed claim on a job that has started, by md-z's own pass; a gone deployment's claim, by any
// pass, a member's placement or the creator's pass that places nothing; but never a failed Instance's claim by another
// deployment's pass, while that Instance exists.
func TestUnusableClaimsAreRemoved(t *testing.T) {
	setup := func(t *testing.T) (*rig, string) {
		rg := psRig(t)
		rg.create(psShared("md-x", "24Gi", "md-z"))
		return rg, psPlace(rg, "md-x").Spec.AllocationRef.Name
	}
	t.Run("an unconfirmed claim on a started job, by its own pass", func(t *testing.T) {
		rg, alloc := setup(t)
		rg.until(10*time.Minute, 10*time.Second, "md-x's job runs", func() bool {
			return psAlloc(rg, alloc).Status.AtProvider.Phase == v1alpha1.AllocationRunning
		})
		psAddClaim(rg, alloc, `{"deployment":"md-z","instance":"md-z-early","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		rg.create(psShared("md-z", "24Gi", "md-x"))
		z1 := psPlace(rg, "md-z")
		for _, c := range psClaims(t, psAlloc(rg, alloc)) {
			if strings.HasPrefix(c, "md-z/") {
				t.Errorf("%s's record still holds %s", alloc, c)
			}
		}
		if z1.Spec.AllocationRef.Name == alloc {
			t.Errorf("md-z's Instance is on %s, whose job has started", alloc)
		}
	})
	t.Run("a gone deployment's claim, by any pass", func(t *testing.T) {
		rg, alloc := setup(t)
		psAddClaim(rg, alloc, `{"deployment":"md-gone","instance":"md-gone-0001","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		rg.create(psShared("md-z", "24Gi", "md-x"))
		z1 := psPlace(rg, "md-z")
		got := psClaims(t, psAlloc(rg, alloc))
		for _, c := range got {
			if strings.HasPrefix(c, "md-gone/") {
				t.Errorf("%s's record still holds the gone deployment's claim: %v", alloc, got)
			}
		}
		if z1.Spec.AllocationRef.Name != alloc {
			t.Errorf("md-z's Instance is on %s, want %s, freed of the gone deployment's claim", z1.Spec.AllocationRef.Name, alloc)
		}
	})
	t.Run("a gone deployment's claim, by the creator's pass that places nothing", func(t *testing.T) {
		rg, alloc := setup(t)
		psAddClaim(rg, alloc, `{"deployment":"md-gone","instance":"md-gone-0002","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-x")); err != nil {
			t.Fatalf("md-x's pass: %v", err)
		}
		if got := psClaims(t, psAlloc(rg, alloc)); len(got) != 1 || !strings.HasPrefix(got[0], "md-x/") {
			t.Errorf("%s's record holds %v after md-x's pass, want md-x's claim alone: a gone deployment's claim goes by any pass", alloc, got)
		}
	})
	t.Run("a group member that asks for no Instance, by a placing member's pass", func(t *testing.T) {
		rg := psRig(t)
		rg.create(psShared("md-x", "24Gi", "md-y", "md-z"))
		alloc := psPlace(rg, "md-x").Spec.AllocationRef.Name
		y := psShared("md-y", "24Gi", "md-x", "md-z")
		y.Spec.Instances = 0
		rg.create(y)
		psAddClaim(rg, alloc, `{"deployment":"md-y","instance":"md-y-0007","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		rg.create(psShared("md-z", "24Gi", "md-x", "md-y"))
		z1 := psPlace(rg, "md-z")
		for _, c := range psClaims(t, psAlloc(rg, alloc)) {
			if strings.HasPrefix(c, "md-y/") {
				t.Errorf("%s's record still holds %s after md-z's placement: md-y asks for no Instance", alloc, c)
			}
		}
		if z1.Spec.AllocationRef.Name != alloc {
			t.Errorf("md-z's Instance is on %s, want %s", z1.Spec.AllocationRef.Name, alloc)
		}
	})
	t.Run("the claim of a deployment that asks for no Instance, by any pass", func(t *testing.T) {
		rg, alloc := setup(t)
		md := psShared("md-y", "24Gi", "md-x")
		md.Spec.Instances = 0
		rg.create(md)
		psAddClaim(rg, alloc, `{"deployment":"md-y","instance":"md-y-0009","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-x")); err != nil {
			t.Fatalf("md-x's pass: %v", err)
		}
		if got := psClaims(t, psAlloc(rg, alloc)); len(got) != 1 || !strings.HasPrefix(got[0], "md-x/") {
			t.Errorf("%s's record holds %v after md-x's pass, want md-x's claim alone: md-y asks for no Instance", alloc, got)
		}
	})
	t.Run("a failed Instance's claim, never by another deployment's pass", func(t *testing.T) {
		rg, alloc := setup(t)
		md := psShared("md-y", "24Gi", "md-x")
		rg.create(md)
		psHandInstance(rg, "md-y-0001", "md-y", alloc, nil, psEndedFailed(rigStart))
		psAddClaim(rg, alloc, `{"deployment":"md-y","instance":"md-y-0001","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`)
		// md-y is deleted; its failed Instance stays, owing its release (the fake client keeps it: no collector runs).
		if err := rg.c.Delete(rg.ctx, rg.md("md-y")); err != nil {
			t.Fatal(err)
		}
		rg.create(psShared("md-z", "24Gi", "md-x"))
		psPlace(rg, "md-z")
		var found bool
		for _, c := range psClaims(t, psAlloc(rg, alloc)) {
			found = found || c == "md-y/md-y-0001"
		}
		if !found {
			t.Errorf("md-z's pass removed md-y's claim for its failed Instance md-y-0001: only md-y's own pass may")
		}
	})
}

// TestJoiningRefusesWhatTheRuleExcludes (HBEP-259, phase 1, Placement: Joining only before a job starts; the release
// gate; Validation by the controller): md-z doesn't join md-x's Allocation, and places on its own, when that Allocation
// carries a release cause, is marked kept warm, is being deleted, is one md-z may never place on again, is on a Provider
// md-z doesn't allow, has no room for md-z's share within 95% of the GPU's memory or for its host share within the job's
// request, or its job has started. At exactly 95% it joins, and so it does where its own Instance ended cleanly.
func TestJoiningRefusesWhatTheRuleExcludes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		zShare string
		zMem   string
		edit   func(rg *rig, alloc string)
		joins  bool
	}{
		{name: "a release cause", edit: func(rg *rig, alloc string) {
			psEdit(rg, alloc, func(a *v1alpha1.Allocation) { a.Annotations[apsReleaseCause] = "Instance x0 failed: StartTimeout" })
		}},
		{name: "a kept-warm mark", edit: func(rg *rig, alloc string) {
			psEdit(rg, alloc, func(a *v1alpha1.Allocation) { a.Annotations[psKeptWarm] = "operation example/op-1 0b1c" })
		}},
		{name: "deletion", edit: func(rg *rig, alloc string) {
			psEdit(rg, alloc, func(a *v1alpha1.Allocation) { a.Finalizers = append(a.Finalizers, "test.example/hold") })
			if err := rg.c.Delete(rg.ctx, psAlloc(rg, alloc)); err != nil {
				rg.t.Fatal(err)
			}
		}},
		{name: "never back", edit: func(rg *rig, alloc string) {
			psHandInstance(rg, "md-z-0000", "md-z", alloc, map[string]string{shEndedAlone: alloc}, psEndedFailed(rigStart))
		}},
		{name: "its own Instance ended cleanly there: it joins again", joins: true, edit: func(rg *rig, alloc string) {
			et := metav1.NewTime(rigStart)
			psHandInstance(rg, "md-z-0000", "md-z", alloc, nil, v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceEnded, EndReason: v1alpha1.ReasonDrained, EndTime: &et})
		}},
		{name: "another Provider", edit: func(rg *rig, alloc string) {
			psEdit(rg, alloc, func(a *v1alpha1.Allocation) { a.Labels[v1alpha1.LabelProvider] = "provider-other" })
		}},
		{name: "no room on the device", zShare: "60Gi"},
		{name: "exactly 95% of the device", zShare: "52Gi", joins: true},
		{name: "no room for the host share", zMem: "100Gi"},
		{name: "a started job", edit: func(rg *rig, alloc string) {
			a := psAlloc(rg, alloc)
			st := metav1.NewTime(rg.clock.Now())
			a.Status.AtProvider.Phase, a.Status.AtProvider.StartTime = v1alpha1.AllocationRunning, &st
			if err := rg.c.Status().Update(rg.ctx, a); err != nil {
				rg.t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := psRig(t)
			rg.create(psShared("md-x", "24Gi", "md-z"))
			alloc := psPlace(rg, "md-x").Spec.AllocationRef.Name
			z := psShared("md-z", "24Gi", "md-x")
			if tc.zShare != "" {
				z.Spec.Share.GPUMemory = resource.MustParse(tc.zShare)
			}
			if tc.zMem != "" {
				z.Spec.Resources = memShare(i32(4), tc.zMem)
			}
			rg.create(z)
			if tc.edit != nil {
				tc.edit(rg, alloc)
			}
			z1 := psPlace(rg, "md-z")
			var claimed bool
			if a, ok := rg.allocation(alloc); ok {
				for _, c := range psClaims(t, a) {
					claimed = claimed || strings.HasPrefix(c, "md-z/")
				}
			}
			if on := z1.Spec.AllocationRef.Name == alloc; on != tc.joins || claimed != tc.joins {
				t.Errorf("md-z's Instance on %s: %v, its claim there: %v; want %v", alloc, on, claimed, tc.joins)
			}
		})
	}
}

// TestAConfirmLosesToTheJobsStartAndTheMemberPlacesAlone: md-z claims room on md-x's Allocation, whose job starts before
// md-z's Instance is created; the confirm is refused, md-z's next pass ends the Instance Drained, owing nothing, and md-z
// places on its own new Allocation, shareable, with its own confirmed claim.
func TestAConfirmLosesToTheJobsStartAndTheMemberPlacesAlone(t *testing.T) {
	var rg *rig
	var alloc string
	var started atomic.Bool
	rg = psRig(t, withInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if in, ok := obj.(*v1alpha1.Instance); ok && in.Labels[v1alpha1.LabelModelDeployment] == v1alpha1.LabelValue("md-z") && started.CompareAndSwap(false, true) {
			var a v1alpha1.Allocation
			if err := c.Get(ctx, client.ObjectKey{Namespace: rigNS, Name: alloc}, &a); err != nil {
				return err
			}
			st := metav1.NewTime(rigStart)
			a.Status.AtProvider.Phase, a.Status.AtProvider.StartTime = v1alpha1.AllocationRunning, &st
			if err := c.Status().Update(ctx, &a); err != nil {
				return err
			}
		}
		return c.Create(ctx, obj, opts...)
	}}))
	rg.create(psShared("md-x", "24Gi", "md-z"))
	rg.create(psShared("md-z", "24Gi", "md-x"))
	alloc = psPlace(rg, "md-x").Spec.AllocationRef.Name
	z1 := psPlace(rg, "md-z")
	if z1.Spec.AllocationRef.Name != alloc || !started.Load() {
		t.Fatalf("md-z's first Instance is on %s (job started during its create: %v), want it on %s", z1.Spec.AllocationRef.Name, started.Load(), alloc)
	}
	for _, c := range psRecord(t, psAlloc(rg, alloc)) {
		if c.Instance == z1.Name && c.UID != "" {
			t.Fatalf("z1's claim carries the uid %s after the job started: the confirm landed", c.UID)
		}
	}
	z2 := psPlace(rg, "md-z") // the next pass: z1 ends, and md-z places again
	got := rg.instance(z1.Name)
	if got.Status.EndReason != v1alpha1.ReasonDrained || got.Status.StartInstructionTime != nil || got.Annotations[shEndedAlone] != "" {
		t.Errorf("z1 ended %q (instructed %v, ended-alone %q), want Drained, never instructed, unmarked", got.Status.EndReason, got.Status.StartInstructionTime != nil, got.Annotations[shEndedAlone])
	}
	if z2.Spec.AllocationRef.Name == alloc || z2.Annotations[apsJoined] != "" {
		t.Fatalf("md-z's next Instance is on %s (joined %q), want its own new Allocation", z2.Spec.AllocationRef.Name, z2.Annotations[apsJoined])
	}
	own := psAlloc(rg, z2.Spec.AllocationRef.Name)
	if c := psRecord(t, own); own.Annotations[apsShareable] != "true" || len(c) != 1 || c[0].Instance != z2.Name || c[0].UID != string(z2.UID) {
		t.Errorf("md-z's own Allocation: shareable %q, record %+v; want it shareable with z2's confirmed claim", own.Annotations[apsShareable], c)
	}
	if a := psAlloc(rg, alloc); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
		t.Errorf("md-x's Allocation: cause %q, deleting %v; the refused confirm released nothing", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
	}
}

// TestAnUnsharedDeploymentIsUnchanged (HBEP-259, phase 1: "Each rule below reduces to today's behaviour for a deployment
// that declares no share"): with the switch on or off, an unshared deployment's Allocation carries no share record and no
// shareable mark, its Instance no joined mark, its job is lowered by its host share as today, and no other deployment is
// read for it; with the switch off, a deployment with a share is refused as PR A refuses it, and nothing is provisioned.
func TestAnUnsharedDeploymentIsUnchanged(t *testing.T) {
	for _, sharing := range []bool{true, false} {
		t.Run(map[bool]string{true: "the switch on", false: "the switch off"}[sharing], func(t *testing.T) {
			var otherReads atomic.Int32
			opts := []rigOption{
				withPartition(func(p *v1alpha1.PartitionProfile) { p.GPUMemory = ptrTo(resource.MustParse("80Gi")) }),
				withConfig(func(c *Config) { c.sharing = sharing }),
				withInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*v1alpha1.ModelDeployment); ok && key.Name != "md-u" {
						otherReads.Add(1)
					}
					return c.Get(ctx, key, obj, opts...)
				}}),
			}
			rg := newRig(t, opts...)
			md := mdSpec("md-u")
			md.Spec.Resources = memShare(i32(4), "32Gi")
			rg.create(md)
			provisionSettle(rg)
			in := psPlace(rg, "md-u")
			a := psAlloc(rg, in.Spec.AllocationRef.Name)
			for _, k := range []string{shKey, apsShareable} {
				if _, ok := a.Annotations[k]; ok {
					t.Errorf("the unshared deployment's Allocation carries %s: %v", k, a.Annotations)
				}
			}
			if _, ok := in.Annotations[apsJoined]; ok {
				t.Errorf("the unshared deployment's Instance carries %s", apsJoined)
			}
			if b := a.Spec.ForProvider.Batch; b.CPUsPerTask != 4 || b.Memory.String() != "32Gi" {
				t.Errorf("its job asks for %d CPUs and %s, want 4 and 32Gi, lowered by its host share as today", b.CPUsPerTask, b.Memory.String())
			}
			if n := otherReads.Load(); n != 0 {
				t.Errorf("%d reads of other ModelDeployments for an unshared deployment, want none", n)
			}
			if sharing {
				return
			}
			rg.create(psShared("md-s", "24Gi", "md-u"))
			provisionSettle(rg)
			c := provisionDegraded(rg, "md-s")
			if c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, "sharing is not enabled in this build") {
				t.Errorf("with the switch off the shared deployment is Degraded %s %q, want PR A's refusal", c.Reason, c.Message)
			}
			if n := len(rg.instances("md-s")) + len(rg.allocations("md-s")); n != 0 {
				t.Errorf("with the switch off the shared deployment has %d Instances and Allocations, want none", n)
			}
		})
	}
}

// TestAJoinedInstanceNeverTakesTheNoRecordFallback (HBEP-259, phase 1, The joined mark): C's fallback reads a failed or
// record-less read of another deployment's Allocation as an unshared or a lost one. A joined Instance never takes it: a
// failed read of its Allocation fails the pass, so its drain finalizer and its owed release stay until a read succeeds;
// an Allocation of its name found with another UID is gone for it; and a pending joined Instance whose Allocation is gone
// ends Drained, with no Allocation created under its name.
func TestAJoinedInstanceNeverTakesTheNoRecordFallback(t *testing.T) {
	t.Run("the read fails: the pass fails, the finalizer and the debt stay", func(t *testing.T) {
		mdx, mdz := shMD("md-x"), shMD("md-z")
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady)
		z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstanceEnded)
		z1.Status.EndReason, z1.Finalizers = v1alpha1.ReasonQualificationFailed, []string{v1alpha1.FinalizerDrain}
		z1.Annotations = map[string]string{apsJoined: string(a.UID)}
		a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", string(z1.UID)) + `]`
		var gets []string
		failing := "alloc-a"
		f := newShFix(t, shGets(&gets, &failing), mdx, mdz, a, x1, z1)
		f.r.Config.sharing = true
		if _, err := f.passOf("md-z", shT0); err == nil || !strings.Contains(err.Error(), "alloc-a") {
			t.Fatalf("md-z's observe with alloc-a's read failing returned %v, want the failed read: z1 is joined to it", err)
		}
		if got := f.inst("z1"); len(got.Finalizers) != 1 {
			t.Fatalf("z1's finalizers %v after the failed pass, want its drain finalizer kept", got.Finalizers)
		}
		failing = ""
		p := f.pass("md-z", shT0)
		if !p.owesRelease(ownInst(t, p, "z1"), p.allocNamed("alloc-a")) {
			t.Fatalf("z1 owes no release once alloc-a reads: its debt was dropped")
		}
		if err := p.instances(); err != nil {
			t.Fatalf("md-z's pass with alloc-a read: %v", err)
		}
		// x1 lives, so z1 ends alone (C's two writes) and alloc-a stays: never a release decided on a guess.
		got := f.alloc("alloc-a")
		if got.Annotations[apsReleaseCause] != "" || !got.DeletionTimestamp.IsZero() {
			t.Errorf("alloc-a: cause %q, deleting %v; want it kept for x1", got.Annotations[apsReleaseCause], !got.DeletionTimestamp.IsZero())
		}
		if f.inst("z1").Annotations[shEndedAlone] != "alloc-a" {
			t.Errorf("z1 is not marked as ended alone on alloc-a: %v", f.inst("z1").Annotations)
		}
	})
	t.Run("an Allocation of its name with another UID is gone for it", func(t *testing.T) {
		mdx, mdz := shMD("md-x"), shMD("md-z")
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady)
		z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstanceReady)
		st := metav1.NewTime(shT0.Add(-time.Hour))
		z1.Status.StartInstructionTime = &st
		z1.Annotations = map[string]string{apsJoined: "0d0e0f10-0000-4000-8000-0000000000aa"} // the UID of an alloc-a that is gone
		a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", string(z1.UID)) + `]`
		f := newShFix(t, nil, mdx, mdz, a, x1, z1)
		f.r.Config.sharing = true
		p := f.pass("md-z", shT0)
		if err := p.instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if got := f.inst("z1"); got.Status.Phase != v1alpha1.InstanceEnded || got.Status.EndReason != v1alpha1.ReasonAllocationLost {
			t.Errorf("z1 is %q, reason %q; want ended AllocationLost: the alloc-a it joined is gone", got.Status.Phase, got.Status.EndReason)
		}
		if got := f.alloc("alloc-a"); got.Annotations[apsReleaseCause] != "" || !got.DeletionTimestamp.IsZero() || got.Annotations[shKey] != a.Annotations[shKey] {
			t.Errorf("the other alloc-a was touched: cause %q, deleting %v, record %s", got.Annotations[apsReleaseCause], !got.DeletionTimestamp.IsZero(), got.Annotations[shKey])
		}
	})
	t.Run("an older joined Instance of the same Allocation name doesn't take a live one's Allocation away", func(t *testing.T) {
		mdx, mdz := shMD("md-x"), shMD("md-z")
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationPending, "")
		a.Annotations[apsShareable] = "true"
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending)
		z0 := shInst("z0", mdz, "alloc-a", v1alpha1.InstanceEnded) // ended cleanly on an earlier alloc-a, gone since
		z0.Annotations = map[string]string{apsJoined: "0d0e0f10-0000-4000-8000-0000000000cc"}
		z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending)
		z1.Annotations = map[string]string{apsJoined: string(a.UID)}
		a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", string(z1.UID)) + `]`
		f := newShFix(t, nil, mdx, mdz, a, x1, z0, z1)
		f.r.Config.sharing = true
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if got := f.inst("z1"); got.Status.Phase != v1alpha1.InstancePending {
			t.Errorf("z1 is %q (reason %q), want it pending on the alloc-a it joined", got.Status.Phase, got.Status.EndReason)
		}
		var gone v1alpha1.Instance
		if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: rigNS, Name: "z0"}, &gone); err == nil {
			t.Errorf("z0 is still stored: the alloc-a it joined is gone, so its tombstone goes")
		}
	})
	t.Run("a pending joined Instance whose Allocation is gone ends Drained, no Allocation made under its name", func(t *testing.T) {
		rg := psRig(t)
		rg.create(psShared("md-z", "24Gi", "md-x"))
		psPlace(rg, "md-z") // its identity resolved and an Allocation of its own made, as any placement does
		psHandInstance(rg, "md-z-lost1", "md-z", "alloc-gone", map[string]string{apsJoined: "0d0e0f10-0000-4000-8000-0000000000bb"},
			v1alpha1.InstanceStatus{Phase: v1alpha1.InstancePending})
		if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-z")); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if got := rg.instance("md-z-lost1"); got.Status.Phase != v1alpha1.InstanceEnded || got.Status.EndReason != v1alpha1.ReasonDrained {
			t.Errorf("md-z-lost1 is %q, reason %q; want ended Drained", got.Status.Phase, got.Status.EndReason)
		}
		if _, ok := rg.allocation("alloc-gone"); ok {
			t.Errorf("an Allocation alloc-gone was created under the joined Instance's name")
		}
	})
}

// psRegister registers an agent for the Allocation with the fixture's Backend.
func psRegister(t *testing.T, f *shFix, a *v1alpha1.Allocation) {
	t.Helper()
	c := agentapi.Caller{Namespace: a.Namespace, Allocation: a.Name, AllocationUID: string(a.UID), AgentInstanceID: strings.Repeat("ab", 16)}
	if _, err := f.r.Backend.Register(context.Background(), c, agentapi.RegisterRequest{Node: "node-1"}); err != nil {
		t.Fatalf("register the agent of %s: %v", a.Name, err)
	}
}

// psRun sets an Allocation's job Running in the store.
func psRun(t *testing.T, f *shFix, name string) *v1alpha1.Allocation {
	t.Helper()
	a := f.alloc(name)
	st := metav1.NewTime(shT0.Add(-time.Minute))
	a.Status.AtProvider.Phase, a.Status.AtProvider.StartTime = v1alpha1.AllocationRunning, &st
	if err := f.c.Status().Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	return f.alloc(name)
}

// TestAnUnconfirmedInstanceIsConfirmedByTheNextPass (HBEP-259, phase 1, The confirm: the resume rule): md-z's Instance z1
// was created under its claim on md-x's pending alloc-a, and its pass stopped before the confirm. md-z's next pass confirms
// it, and only once that has landed is it instructed, when the job runs. When the job started first, the confirm is
// refused and z1 ends Drained, owing nothing. And pending never instructs an Instance whose claim lacks its UID.
func TestAnUnconfirmedInstanceIsConfirmedByTheNextPass(t *testing.T) {
	fixture := func(t *testing.T) *shFix {
		mdx, mdz := shMD("md-x"), shMD("md-z")
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationPending, "")
		a.Annotations[apsShareable] = "true"
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending)
		z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending)
		z1.Annotations = map[string]string{apsJoined: string(a.UID)}
		a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", "") + `]`
		f := newShFix(t, nil, mdx, mdz, a, x1, z1)
		f.r.Config.sharing = true
		return f
	}
	claimUID := func(t *testing.T, f *shFix) string {
		for _, c := range psRecord(t, f.alloc("alloc-a")) {
			if c.Instance == "z1" {
				return c.UID
			}
		}
		t.Fatal("z1's claim is gone")
		return ""
	}
	t.Run("confirmed by the next pass, then instructed once the job runs", func(t *testing.T) {
		f := fixture(t)
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		z1 := f.inst("z1")
		if got := claimUID(t, f); got != string(z1.UID) {
			t.Fatalf("z1's claim carries the uid %q after md-z's pass, want z1's %s", got, z1.UID)
		}
		if z1.Status.StartInstructionTime != nil {
			t.Fatalf("z1 was instructed while its job is pending")
		}
		psRegister(t, f, psRun(t, f, "alloc-a"))
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass once the job runs: %v", err)
		}
		if got := f.inst("z1"); got.Status.Phase != v1alpha1.InstanceStarting || got.Status.StartInstructionTime == nil {
			t.Errorf("z1 is %q, instructed %v; want it starting, instructed, once confirmed and the job runs", got.Status.Phase, got.Status.StartInstructionTime != nil)
		}
	})
	t.Run("the job started first: the confirm is refused and z1 ends Drained", func(t *testing.T) {
		f := fixture(t)
		psRegister(t, f, psRun(t, f, "alloc-a"))
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		z1 := f.inst("z1")
		if z1.Status.Phase != v1alpha1.InstanceEnded || z1.Status.EndReason != v1alpha1.ReasonDrained || z1.Status.StartInstructionTime != nil {
			t.Errorf("z1 is %q, reason %q, instructed %v; want ended Drained, never instructed", z1.Status.Phase, z1.Status.EndReason, z1.Status.StartInstructionTime != nil)
		}
		if z1.Annotations[shEndedAlone] != "" || len(z1.Finalizers) != 0 {
			t.Errorf("z1: ended-alone %q, finalizers %v; a refused confirm owes nothing", z1.Annotations[shEndedAlone], z1.Finalizers)
		}
		if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1" {
			t.Errorf("alloc-a's record holds %s, want md-x's claim alone: z1's unconfirmed claim goes with its end", got)
		}
		if a := f.alloc("alloc-a"); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
			t.Errorf("alloc-a: cause %q, deleting %v; a refused confirm releases nothing", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
		}
	})
	t.Run("on a failed Allocation the confirm is refused first: z1 ends Drained, not failed", func(t *testing.T) {
		f := fixture(t)
		a := f.alloc("alloc-a")
		a.Status.AtProvider.Phase, a.Status.AtProvider.Reason = v1alpha1.AllocationFailed, "NODE_FAIL"
		if err := f.c.Status().Update(context.Background(), a); err != nil {
			t.Fatal(err)
		}
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		z1 := f.inst("z1")
		if z1.Status.EndReason != v1alpha1.ReasonDrained || z1.Annotations[shEndedAlone] != "" {
			t.Errorf("z1 ended %q, ended-alone %q; want Drained and unmarked: an unconfirmed Instance's end is its refused confirm, owing nothing", z1.Status.EndReason, z1.Annotations[shEndedAlone])
		}
		if got := f.alloc("alloc-a"); got.Annotations[apsReleaseCause] != "" {
			t.Errorf("alloc-a carries the release cause %q from z1's end; a refused confirm releases nothing", got.Annotations[apsReleaseCause])
		}
	})
	t.Run("pending never instructs an Instance whose claim lacks its UID", func(t *testing.T) {
		f := fixture(t)
		psRegister(t, f, psRun(t, f, "alloc-a"))
		p := f.pass("md-z", shT0)
		if err := p.pending(ownInst(t, p, "z1"), p.allocNamed("alloc-a")); err != nil {
			t.Fatalf("pending: %v", err)
		}
		if got := f.inst("z1"); got.Status.StartInstructionTime != nil || got.Status.Phase != v1alpha1.InstancePending {
			t.Errorf("z1 is %q, instructed %v; want it pending, never instructed while unconfirmed", got.Status.Phase, got.Status.StartInstructionTime != nil)
		}
	})
}

// TestASharedDeploymentNeverPlacesOnWarmCapacity (HBEP-259, phase 1, Failures and release: No keeping and no warm
// placement): a Running Allocation of the deployment that hosts nothing, has lease left, fits and whose agent registered is
// warm capacity. An unshared deployment places its Instance there, as today; a deployment with a share never does, its own
// included, since a warm Allocation's job has started: it submits a new Allocation.
func TestASharedDeploymentNeverPlacesOnWarmCapacity(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "the control: an unshared deployment places on it", true: "a deployment with a share doesn't"}[shared], func(t *testing.T) {
			rg := psRig(t)
			md := mdSpec("md-x")
			if shared {
				md = psShared("md-x", "24Gi", "md-z")
			}
			md.Spec.Instances = 0
			rg.create(md)
			params := apsBatch()
			warm := &v1alpha1.Allocation{
				ObjectMeta: metav1.ObjectMeta{Name: "warm-1", Namespace: rigNS,
					Labels: map[string]string{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue("md-x"), v1alpha1.LabelProvider: rigProvider}},
				Spec: v1alpha1.AllocationSpec{ModelDeploymentRef: &v1alpha1.ObjectReference{Name: "md-x"},
					ForProvider: v1alpha1.AllocationParameters{Batch: &params}},
			}
			rg.create(warm)
			stored := psAlloc(rg, "warm-1")
			st, he := metav1.NewTime(rg.clock.Now().Add(-time.Hour)), metav1.NewTime(rg.clock.Now().Add(40*time.Hour))
			stored.Status.AtProvider.Phase, stored.Status.AtProvider.StartTime, stored.Status.AtProvider.HardEnd = v1alpha1.AllocationRunning, &st, &he
			if err := rg.c.Status().Update(rg.ctx, stored); err != nil {
				t.Fatal(err)
			}
			c := agentapi.Caller{Namespace: rigNS, Allocation: "warm-1", AllocationUID: string(stored.UID), AgentInstanceID: strings.Repeat("cd", 16)}
			if _, err := rg.backend.Register(rg.ctx, c, agentapi.RegisterRequest{Node: "node-1", CPUArch: rigArch}); err != nil {
				t.Fatal(err)
			}
			if _, err := rg.r.Reconcile(rg.ctx, psRequest("md-x")); err != nil { // its identity, with nothing to place
				t.Fatal(err)
			}
			rg.mutateMD("md-x", func(md *v1alpha1.ModelDeployment) { md.Spec.Instances = 1 })
			in := psPlace(rg, "md-x")
			if onWarm := in.Spec.AllocationRef.Name == "warm-1"; onWarm == shared {
				t.Errorf("the Instance is on %s (warm-1 is the warm Allocation); want it there only for the unshared deployment", in.Spec.AllocationRef.Name)
			}
		})
	}
}

// TestAShareableAllocationIsNeverKeptAfterAFailure (HBEP-259, phase 1, No keeping and no warm placement; HBEP-7, Keep on
// failure, as amended 2026-12-30): on keepOnFailure's Provider, md-y's y1 fails on md-y's own Allocation, the only
// Instance living there. Marked shareable, the Allocation is released at once for the failure, with no kept mark; the
// control, the same Allocation without the mark, is kept, as today.
func TestAShareableAllocationIsNeverKeptAfterAFailure(t *testing.T) {
	for _, shareable := range []bool{false, true} {
		t.Run(map[bool]string{false: "the control: unmarked, it is kept", true: "marked shareable, it is released"}[shareable], func(t *testing.T) {
			mdy := shMD("md-y")
			y1 := shInst("y1", mdy, "alloc-a", v1alpha1.InstanceStarting)
			a := shAlloc("alloc-a", "md-y", v1alpha1.AllocationRunning, `[`+apsClaimJSON("md-y", "y1", "24Gi", string(y1.UID))+`]`)
			if shareable {
				a.Annotations[apsShareable] = "true"
			}
			f := newShFix(t, nil, mdy, a, y1)
			f.r.Config.sharing = true
			p := f.pass("md-y", shT0)
			p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
			if err := p.fail(ownInst(t, p, "y1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
				t.Fatal(err)
			}
			got := f.alloc("alloc-a")
			if !shareable {
				if !got.DeletionTimestamp.IsZero() || got.Annotations[kfLitKept] == "" {
					t.Errorf("the unmarked Allocation: deleting %v, kept mark %q; want it kept after the failure", !got.DeletionTimestamp.IsZero(), got.Annotations[kfLitKept])
				}
				return
			}
			if got.DeletionTimestamp.IsZero() || got.Annotations[apsReleaseCause] != "Instance y1 failed: QualificationFailed" || got.Annotations[kfLitKept] != "" {
				t.Errorf("the shareable Allocation: deleting %v, cause %q, kept mark %q; want it released at once for y1's failure, unkept",
					!got.DeletionTimestamp.IsZero(), got.Annotations[apsReleaseCause], got.Annotations[kfLitKept])
			}
		})
	}
}

// TestTheHeadroomIsComputedWithoutOverflow: shares fit a device when they sum to at most 95% of its memory, rounded down
// to a byte (80Gi: 81,604,378,624 bytes); a sum too large for the product with 100 in 64 bits, a negative sum and a
// device of no memory never fit.
func TestTheHeadroomIsComputedWithoutOverflow(t *testing.T) {
	const gi = int64(1) << 30
	for _, tc := range []struct {
		name     string
		sum, mem int64
		fits     bool
	}{
		{"exactly 95% of 80Gi", 81604378624, 80 * gi, true},
		{"one byte over", 81604378625, 80 * gi, false},
		{"76Gi of 80Gi", 76 * gi, 80 * gi, true},
		{"a sum whose product with 100 overflows", int64(1) << 62, 80 * gi, false},
		{"a negative sum", -1, 80 * gi, false},
		{"a device of no memory", 1, 0, false},
	} {
		if got := withinHeadroom(tc.sum, tc.mem); got != tc.fits {
			t.Errorf("%s: withinHeadroom(%d, %d) = %v, want %v", tc.name, tc.sum, tc.mem, got, tc.fits)
		}
	}
}

// psUnconfirmed is md-z's z1, created under its claim on md-x's pending alloc-a and not confirmed, beside md-x's x1
// (live, or ended cleanly when x1Ended), over a fake client with the given interceptors and the switch on.
func psUnconfirmed(t *testing.T, funcs *interceptor.Funcs, x1Ended bool) (*shFix, *v1alpha1.Instance) {
	t.Helper()
	mdx, mdz := shMD("md-x"), shMD("md-z")
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationPending, "")
	a.Annotations[apsShareable] = "true"
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending)
	if x1Ended {
		x1 = shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
	}
	z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending)
	z1.Annotations = map[string]string{apsJoined: string(a.UID)}
	a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", "") + `]`
	f := newShFix(t, funcs, mdx, mdz, a, x1, z1)
	f.r.Config.sharing = true
	return f, z1
}

// TestARefusedConfirmOwesNothingAndConfirmsNothingItShouldNot (HBEP-259, phase 1, The confirm): with no co-tenant living
// on alloc-a, a refused confirm still releases nothing; a deployment shutting down never confirms its unconfirmed
// Instance (the shutdown ends it); and a refusal read after a conflict, whose Allocation the pass then reads newer than
// its view of the other Instances on it, ends the Instance without writing the idle anchor on that view.
func TestARefusedConfirmOwesNothingAndConfirmsNothingItShouldNot(t *testing.T) {
	t.Run("no co-tenant lives: the refused confirm releases nothing", func(t *testing.T) {
		f, _ := psUnconfirmed(t, nil, true)
		psRun(t, f, "alloc-a")
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if z1 := f.inst("z1"); z1.Status.EndReason != v1alpha1.ReasonDrained {
			t.Fatalf("z1 ended %q, want Drained", z1.Status.EndReason)
		}
		if a := f.alloc("alloc-a"); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
			t.Errorf("alloc-a: cause %q, deleting %v; a refused confirm releases nothing, with no co-tenant too", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
		}
	})
	t.Run("a deployment shutting down never confirms its Instance", func(t *testing.T) {
		var confirmed atomic.Bool
		var z1UID string
		f, z1 := psUnconfirmed(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if a, ok := obj.(*v1alpha1.Allocation); ok && z1UID != "" && strings.Contains(a.Annotations[shKey], z1UID) {
				confirmed.Store(true)
			}
			return c.Update(ctx, obj, opts...)
		}}, false)
		z1UID = string(z1.UID)
		p := f.pass("md-z", shT0)
		p.shutdown = true // as run sets it for a deployment that asks for no Instance
		if err := p.instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if confirmed.Load() {
			t.Errorf("a write of alloc-a carried z1's UID: the shutting-down deployment's Instance was confirmed")
		}
		if got := f.inst("z1"); got.Status.EndReason != v1alpha1.ReasonDrained {
			t.Errorf("z1 ended %q, want Drained by the shutdown", got.Status.EndReason)
		}
	})
	t.Run("a refusal read after a conflict writes no idle anchor on the older view", func(t *testing.T) {
		var injected atomic.Bool
		var z1UID string
		f, z1 := psUnconfirmed(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			a, ok := obj.(*v1alpha1.Allocation)
			if ok && z1UID != "" && strings.Contains(a.Annotations[shKey], z1UID) && injected.CompareAndSwap(false, true) {
				// Before z1's confirm lands: the job starts and md-y's Instance appears on alloc-a, after md-z's pass
				// read the Instances on it.
				var cur v1alpha1.Allocation
				if err := c.Get(ctx, client.ObjectKeyFromObject(a), &cur); err != nil {
					return err
				}
				st := metav1.NewTime(shT0)
				cur.Status.AtProvider.Phase, cur.Status.AtProvider.StartTime = v1alpha1.AllocationRunning, &st
				if err := c.Status().Update(ctx, &cur); err != nil {
					return err
				}
				if err := c.Create(ctx, shInst("y1", shMD("md-y"), "alloc-a", v1alpha1.InstanceReady)); err != nil {
					return err
				}
				return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("allocations").GroupResource(), a.Name, errInjected)
			}
			return c.Update(ctx, obj, opts...)
		}}, true)
		z1UID = string(z1.UID)
		if err := f.pass("md-z", shT0).instances(); err != nil {
			t.Fatalf("md-z's pass: %v", err)
		}
		if !injected.Load() {
			t.Fatal("z1's confirm was never written: the interleaving did not happen")
		}
		if got := f.inst("z1"); got.Status.EndReason != v1alpha1.ReasonDrained {
			t.Errorf("z1 ended %q, want Drained", got.Status.EndReason)
		}
		if v, ok := f.alloc("alloc-a").Annotations["hpcburst.groundnuty.github.io/idle-since"]; ok {
			t.Errorf("alloc-a carries idle-since %s, written while md-y's y1 lives on it", v)
		}
	})
}

// TestAClaimWhoseInstanceAppearedSinceTheListStays (HBEP-259, phase 1, An entry goes): md-y asks for no Instance, so its
// claims with no Instance go by any pass; but its Instance y1, live on alloc-a, is missing from the list md-x's pass read
// (created since), and its claim stays: it is read again before it is removed.
func TestAClaimWhoseInstanceAppearedSinceTheListStays(t *testing.T) {
	mdx, mdy := shMD("md-x"), shMD("md-y")
	mdy.Spec.Instances = 0
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady)
	y1 := shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady)
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning,
		`[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`,`+apsClaimJSON("md-y", "y1", "24Gi", string(y1.UID))+`]`)
	hide := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		err := c.List(ctx, list, opts...)
		if il, ok := list.(*v1alpha1.InstanceList); ok {
			var kept []v1alpha1.Instance
			for _, in := range il.Items {
				if in.Name != "y1" {
					kept = append(kept, in)
				}
			}
			il.Items = kept
		}
		return err
	}}
	f := newShFix(t, hide, mdx, mdy, a, x1, y1)
	f.r.Config.sharing = true
	if err := f.pass("md-x", shT0).cleanRecords(); err != nil {
		t.Fatalf("md-x's cleanup: %v", err)
	}
	if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1,md-y/y1" {
		t.Errorf("alloc-a's record holds %s, want y1's claim kept while y1 lives", got)
	}
}

// psUnconfirmedOn is psUnconfirmed with alloc-a in the given phase, x1 live, edit applied to z1, and extra objects.
func psUnconfirmedOn(t *testing.T, funcs *interceptor.Funcs, phase v1alpha1.AllocationPhase, x1Ended bool, edit func(z1 *v1alpha1.Instance), extra ...client.Object) (*shFix, *v1alpha1.Instance) {
	t.Helper()
	mdx, mdz := shMD("md-x"), shMD("md-z")
	a := shAlloc("alloc-a", "md-x", phase, "")
	a.Annotations[apsShareable] = "true"
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending)
	if x1Ended {
		x1 = shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
	}
	z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending)
	z1.Annotations = map[string]string{apsJoined: string(a.UID)}
	if edit != nil {
		edit(z1)
	}
	a.Annotations[shKey] = `[` + apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID)) + `,` + apsClaimJSON("md-z", "z1", "24Gi", "") + `]`
	f := newShFix(t, funcs, append([]client.Object{mdx, mdz, a, x1, z1}, extra...)...)
	f.r.Config.sharing = true
	return f, z1
}

// TestAnUnconfirmedInstanceThatGoesEndsDrainedOwingNothing (HBEP-259, phase 1, The confirm: "An Instance whose confirm
// is refused ends `Drained`, owing nothing"): md-z's unconfirmed z1 on md-x's alloc-a, whose job failed, while md-x's x1
// lives. Being deleted, of an earlier md-z (stale), or of md-z shutting down, it is never confirmed, and it ends Drained
// before the failed job's rule could end it as a failure: no ended-alone mark, no release, and its claim goes.
func TestAnUnconfirmedInstanceThatGoesEndsDrainedOwingNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		edit     func(z1 *v1alpha1.Instance)
		shutdown bool
	}{
		{name: "being deleted", edit: func(z1 *v1alpha1.Instance) { d := metav1.NewTime(shT0.Add(-time.Minute)); z1.DeletionTimestamp = &d }},
		{name: "of an earlier deployment of its name", edit: func(z1 *v1alpha1.Instance) { z1.OwnerReferences[0].UID = newUID() }},
		{name: "its deployment shutting down", shutdown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// z1's writes are recorded as they are made: one being deleted is gone once its finalizer goes.
			var endReason string
			var marked atomic.Bool
			funcs := &interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if in, ok := obj.(*v1alpha1.Instance); ok && in.Name == "z1" && in.Status.EndReason != "" {
						endReason = in.Status.EndReason
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if in, ok := obj.(*v1alpha1.Instance); ok && in.Name == "z1" && in.Annotations[shEndedAlone] != "" {
						marked.Store(true)
					}
					return c.Update(ctx, obj, opts...)
				},
			}
			f, _ := psUnconfirmedOn(t, funcs, v1alpha1.AllocationFailed, false, tc.edit)
			p := f.pass("md-z", shT0)
			p.shutdown = tc.shutdown
			if err := p.instances(); err != nil {
				t.Fatalf("md-z's pass: %v", err)
			}
			if endReason != v1alpha1.ReasonDrained || marked.Load() {
				t.Errorf("z1 ended %q, marked ended-alone %v; want Drained and unmarked, owing nothing", endReason, marked.Load())
			}
			a := f.alloc("alloc-a")
			if a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
				t.Errorf("alloc-a: cause %q, deleting %v; z1's end releases nothing", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
			}
			if got := strings.Join(psClaims(t, a), ","); got != "md-x/x1" {
				t.Errorf("alloc-a's record holds %s, want md-x's claim alone: z1's claim goes with its end", got)
			}
		})
	}
}

// TestAConflictedRefusalRemovesTheClaimFirstAndAnchorsNothing (HBEP-259, phase 1, The confirm; Who sees whom): z1's
// confirm meets a conflict (md-y's y1 has come onto alloc-a since md-z's pass read it), and the read after it refuses
// the confirm, its job started or z1's claim gone. z1 ends, its claim gone; no idle anchor is written from the pass's
// older view, neither by z1's end nor by md-z's later tombstone z2 on alloc-a, which the pass visits after z1 with the
// Allocation as it observed it, not as the refused confirm read it.
func TestAConflictedRefusalRemovesTheClaimFirstAndAnchorsNothing(t *testing.T) {
	for _, row := range []struct {
		name      string
		claimGone bool // the read finds z1's claim gone, so z1's end removes nothing; else the job started
	}{
		{"the job started", false},
		{"z1's claim is gone", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			var injected atomic.Bool
			var z1UID, x1Claim string
			funcs := &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				a, ok := obj.(*v1alpha1.Allocation)
				if ok && z1UID != "" && strings.Contains(a.Annotations[shKey], z1UID) && injected.CompareAndSwap(false, true) {
					var cur v1alpha1.Allocation
					if err := c.Get(ctx, client.ObjectKeyFromObject(a), &cur); err != nil {
						return err
					}
					if row.claimGone {
						cur.Annotations[shKey] = `[` + x1Claim + `]`
						if err := c.Update(ctx, &cur); err != nil {
							return err
						}
					} else {
						st := metav1.NewTime(shT0)
						cur.Status.AtProvider.Phase, cur.Status.AtProvider.StartTime = v1alpha1.AllocationRunning, &st
						if err := c.Status().Update(ctx, &cur); err != nil {
							return err
						}
					}
					if err := c.Create(ctx, shInst("y1", shMD("md-y"), "alloc-a", v1alpha1.InstanceReady)); err != nil {
						return err
					}
					return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("allocations").GroupResource(), a.Name, errInjected)
				}
				return c.Update(ctx, obj, opts...)
			}}
			f, z1 := psUnconfirmedOn(t, funcs, v1alpha1.AllocationPending, true, nil)
			for _, c := range strings.Split(strings.Trim(f.alloc("alloc-a").Annotations[shKey], "[]"), "},{") {
				if strings.Contains(c, `"instance":"x1"`) {
					x1Claim = "{" + strings.Trim(c, "{}") + "}"
				}
			}
			z2 := shInst("z2", shMD("md-z"), "alloc-a", v1alpha1.InstanceEnded) // sorts after z1: the pass visits it later
			z2.OwnerReferences[0].UID = f.inst("z1").OwnerReferences[0].UID     // md-z's own
			if err := f.c.Create(context.Background(), z2); err != nil {
				t.Fatal(err)
			}
			if got := f.inst("z2"); got.Status.Phase != v1alpha1.InstanceEnded || x1Claim == "" {
				t.Fatalf("z2 is %q in the store (want ended) and x1's claim %q: the case is not set up", got.Status.Phase, x1Claim)
			}
			z1UID = string(z1.UID)
			err := f.pass("md-z", shT0).instances()
			if err != nil && !apierrors.IsConflict(err) {
				t.Fatalf("md-z's pass: %v, want none or a conflict", err)
			}
			if !injected.Load() {
				t.Fatal("z1's confirm was never written: the interleaving did not happen")
			}
			got := f.inst("z1")
			if got.Status.EndReason != v1alpha1.ReasonDrained || len(got.Finalizers) != 0 {
				t.Errorf("z1 ended %q with finalizers %v, want Drained with its finalizer gone", got.Status.EndReason, got.Finalizers)
			}
			a := f.alloc("alloc-a")
			if claims := strings.Join(psClaims(t, a), ","); claims != "md-x/x1" {
				t.Errorf("alloc-a's record holds %s, want z1's claim gone with its end", claims)
			}
			if v, ok := a.Annotations["hpcburst.groundnuty.github.io/idle-since"]; ok {
				t.Errorf("alloc-a carries idle-since %s, written from a view older than y1's arrival", v)
			}
		})
	}
}

// TestAnUnconfirmedClaimOfADeploymentThatWantsOneAgainStays (HBEP-259, phase 1, An entry goes): md-x's pass read md-y as
// asking for no Instance, but md-y asks for one again by the time the pass removes the claims no longer used, and its
// unconfirmed claim on alloc-a, with no Instance yet, is its next placement's: it stays.
func TestAnUnconfirmedClaimOfADeploymentThatWantsOneAgainStays(t *testing.T) {
	mdx, mdy := shMD("md-x"), shMD("md-y")
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady)
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationPending,
		`[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`,`+apsClaimJSON("md-y", "md-y-0001", "24Gi", "")+`]`)
	var reads atomic.Int32
	stale := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if md, ok := obj.(*v1alpha1.ModelDeployment); ok && err == nil && key.Name == "md-y" && reads.Add(1) == 1 {
			md.Spec.Instances = 0 // the pass's first read of md-y, made before md-y asked for an Instance again
		}
		return err
	}}
	f := newShFix(t, stale, mdx, mdy, a, x1)
	f.r.Config.sharing = true
	if err := f.pass("md-x", shT0).cleanRecords(); err != nil {
		t.Fatalf("md-x's cleanup: %v", err)
	}
	if reads.Load() < 1 {
		t.Fatal("md-x's pass never read md-y: the case did not happen")
	}
	if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1,md-y/md-y-0001" {
		t.Errorf("alloc-a's record holds %s, want md-y's unconfirmed claim kept: md-y asks for an Instance", got)
	}
}

// TestAnotherDeploymentsInstanceOfTheSameNameDoesNotKeepAClaim (HBEP-259, phase 1, An entry goes): md-y is gone, so its
// confirmed claim for y1 goes; an Instance named y1 of another deployment, md-w, live on alloc-a, is not the claim's
// Instance and doesn't keep it.
func TestAnotherDeploymentsInstanceOfTheSameNameDoesNotKeepAClaim(t *testing.T) {
	mdx, mdw := shMD("md-x"), shMD("md-w")
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady)
	w := shInst("y1", mdw, "alloc-a", v1alpha1.InstanceReady)
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning,
		`[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`,`+apsClaimJSON("md-y", "y1", "24Gi", "0d0e0f10-0000-4000-8000-0000000000dd")+`]`)
	f := newShFix(t, nil, mdx, mdw, a, x1, w)
	f.r.Config.sharing = true
	if err := f.pass("md-x", shT0).cleanRecords(); err != nil {
		t.Fatalf("md-x's cleanup: %v", err)
	}
	if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1" {
		t.Errorf("alloc-a's record holds %s, want md-y's claim gone: md-w's y1 is not its Instance", got)
	}
}
