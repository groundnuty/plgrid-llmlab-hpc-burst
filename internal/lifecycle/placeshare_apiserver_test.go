package lifecycle

// The claim, the confirm and the release of a shared Allocation on a real API server (HBEP-259, phase 1, The share
// record: the release gate and The confirm; Test plan: "the confirm" and "a concurrent claim losing its compare-and-swap
// and claiming again on a fresh read"; amended 2026-12-30). A compare-and-swap's conflict is real only on an API server:
// controller-runtime's fake client neither bumps a resourceVersion on a status write nor serialises two writers as one
// does. So this test starts internal/testenv's control plane with the shipped CRDs and runs the passes' own code, the
// release (a failed Instance's tombstone, deleteAllocation), the claim (claimOn), the create (createInstance) and the
// confirm (confirm, and the resume rule in instance()), each through the API server, with every interleaving driven by an
// interceptor over the releasing pass's client, around its write of the release cause: no seam in the production code.
// What each row asserts is read back by the administrator's own client, and each share record is decoded here by
// encoding/json into this file's struct, never by the codec under test. It uses #61's envtest block, 29204-29207, as the
// other control-plane tests of this package do, so run it under envtest.lock.

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// Literal keys, spelled out (HBEP-259, phase 1; HBEP-7, Release).
const (
	apsShareable    = "hpcburst.groundnuty.github.io/shareable"
	apsJoined       = "hpcburst.groundnuty.github.io/joined"
	apsReleaseCause = "hpcburst.groundnuty.github.io/release-cause"
	apsDeploymentID = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
)

var apsT0 = time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

// apsClaimJSON is one claim of a share record as its JSON, every field written out; uid "" leaves the optional uid out.
func apsClaimJSON(md, inst, gpuMemory, uid string) string {
	s := `{"deployment":"` + md + `","instance":"` + inst + `","gpuIndex":0,"gpuMemory":"` + gpuMemory + `","cpusPerGpu":4,"memPerGpu":"32Gi"`
	if uid != "" {
		s += `,"uid":"` + uid + `"`
	}
	return s + `}`
}

// apsEntry is a claim as this test reads it back, by encoding/json.
type apsEntry struct {
	Deployment string `json:"deployment"`
	Instance   string `json:"instance"`
	GPUMemory  string `json:"gpuMemory"`
	UID        string `json:"uid"`
}

type apsEnv struct {
	t     *testing.T
	ctx   context.Context
	admin client.WithWatch
	clock *pfake.Clock
}

// apsShared is a deployment with a share of gpuMemory that names the others.
func apsShared(ns, name, gpuMemory string, with ...string) *v1alpha1.ModelDeployment {
	md := sharedSpec(name)
	md.Namespace = ns
	md.Spec.Share.GPUMemory = resource.MustParse(gpuMemory)
	md.Spec.Share.With = with
	md.Spec.Resources = memShare(i32(4), "32Gi")
	return md
}

func (e *apsEnv) create(obj client.Object) {
	e.t.Helper()
	if err := e.admin.Create(e.ctx, obj); err != nil {
		e.t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
	}
}

// namespace makes a row's own namespace, so the passes' lists see that row's objects alone.
func (e *apsEnv) namespace(name string) string {
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
	return name
}

// apsBatch is the Allocations' job request: one GPU of the rig's partition at the profile's per-GPU values.
func apsBatch() v1alpha1.BatchParameters {
	return v1alpha1.BatchParameters{Partition: rigPartition, TimeLimit: v1alpha1.Duration("48h"), GPUs: 1, CPUsPerTask: 16, Memory: resource.MustParse("120Gi"),
		Nodes: 1, AgentDigest: rigAgentDigest}
}

// allocation creates alloc-a, md-x's, shareable, with the record given as its JSON, in the phase given, and a finalizer
// that keeps it, deleting, once it is released, as the Provider's own does.
func (e *apsEnv) allocation(ns, record string, phase v1alpha1.AllocationPhase) *v1alpha1.Allocation {
	e.t.Helper()
	params := apsBatch()
	a := &v1alpha1.Allocation{
		ObjectMeta: metav1.ObjectMeta{Name: "alloc-a", Namespace: ns, Finalizers: []string{"test.example/hold"},
			Labels:      map[string]string{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue("md-x"), v1alpha1.LabelProvider: rigProvider},
			Annotations: map[string]string{apsShareable: "true", shKey: record}},
		Spec: v1alpha1.AllocationSpec{
			ProviderConfigReference: &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: rigProvider},
			ManagementPolicies:      v1alpha1.DefaultManagementPolicies(),
			ForProvider:             v1alpha1.AllocationParameters{Batch: &params},
			ModelDeploymentRef:      &v1alpha1.ObjectReference{Name: "md-x"},
		},
	}
	e.create(a)
	e.setPhase(ns, phase)
	return e.get(ns)
}

// setPhase is the Provider's status write: the job's phase, and its start time once Running.
func (e *apsEnv) setPhase(ns string, phase v1alpha1.AllocationPhase) {
	e.t.Helper()
	a := e.get(ns)
	a.Status.AtProvider.Phase = phase
	if phase == v1alpha1.AllocationRunning {
		st := metav1.NewTime(apsT0)
		a.Status.AtProvider.StartTime = &st
	}
	if err := e.admin.Status().Update(e.ctx, a); err != nil {
		e.t.Fatalf("the Provider's status write (%s): %v", phase, err)
	}
}

// get reads alloc-a back.
func (e *apsEnv) get(ns string) *v1alpha1.Allocation {
	e.t.Helper()
	var a v1alpha1.Allocation
	if err := e.admin.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: "alloc-a"}, &a); err != nil {
		e.t.Fatalf("get alloc-a: %v", err)
	}
	return &a
}

// record reads alloc-a's share record back, decoded here.
func (e *apsEnv) record(ns string) []apsEntry {
	e.t.Helper()
	var out []apsEntry
	if err := json.Unmarshal([]byte(e.get(ns).Annotations[shKey]), &out); err != nil {
		e.t.Fatalf("alloc-a's share record: %v", err)
	}
	return out
}

// uidOf is the uid alloc-a's record holds for the Instance named inst, "" for none, and whether it holds a claim for it.
func (e *apsEnv) uidOf(ns, inst string) (string, bool) {
	for _, c := range e.record(ns) {
		if c.Instance == inst {
			return c.UID, true
		}
	}
	return "", false
}

// invariant is the confirm's guarantee (HBEP-259, phase 1, Test plan: "In none does a release land on an Allocation whose
// claim carries the new Instance's UID"): alloc-a never both carries a release cause or a deletion and holds inst's claim
// with its uid.
func (e *apsEnv) invariant(ns, inst string) {
	e.t.Helper()
	a := e.get(ns)
	released := a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero()
	if uid, _ := e.uidOf(ns, inst); released && uid != "" {
		e.t.Errorf("alloc-a is released (cause %q, deleting %v) and %s's claim carries its uid %s: a release and a confirmed Instance both landed",
			a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero(), inst, uid)
	}
}

// inst reads an Instance back.
func (e *apsEnv) inst(ns, name string) *v1alpha1.Instance {
	e.t.Helper()
	var in v1alpha1.Instance
	if err := e.admin.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: name}, &in); err != nil {
		e.t.Fatalf("get Instance %s: %v", name, err)
	}
	return &in
}

// pass is a pass of the deployment through observe, over the client c, with the switch on and the plan its spec gives.
func (e *apsEnv) pass(c client.WithWatch, ns, name string) (*pass, error) {
	e.t.Helper()
	dir := e.t.TempDir()
	r := &Reconciler{Client: c, Reader: c, Clock: e.clock, Recorder: &MemoryRecorder{},
		Backend: &Backend{Reader: c, Clock: e.clock, CredentialsDir: dir}, Config: Config{CredentialsDir: dir, sharing: true}}
	p := &pass{r: r, ctx: e.ctx, key: types.NamespacedName{Namespace: ns, Name: name}, mem: r.memory()}
	var md v1alpha1.ModelDeployment
	if err := c.Get(e.ctx, p.key, &md); err != nil {
		e.t.Fatalf("get %s: %v", name, err)
	}
	p.md = &md
	plan, err := checkServedSpec(&md)
	if err != nil {
		e.t.Fatalf("%s's spec: %v", name, err)
	}
	p.plan = plan
	err = p.observe()
	p.now = e.clock.Now()
	return p, err
}

func (e *apsEnv) mustPass(c client.WithWatch, ns, name string) *pass {
	e.t.Helper()
	p, err := e.pass(c, ns, name)
	if err != nil {
		e.t.Fatalf("observe %s: %v", name, err)
	}
	return p
}

// apsTarget is the Provider and the sizing a claim on alloc-a is judged by: the rig's partition with an 80Gi GPU, and the
// job request alloc-a carries.
func apsTarget() (*providerView, *placeTarget) {
	pv := &providerView{name: rigProvider, partition: v1alpha1.PartitionProfile{Name: rigPartition, GPUMemory: ptrTo(resource.MustParse("80Gi"))}}
	return pv, &placeTarget{params: apsBatch()}
}

// createIn creates an Instance of the pass's deployment on alloc-a through the pass's own create, named name, joined to
// joined when it is set.
func createIn(t *testing.T, p *pass, name string, joined types.UID) *v1alpha1.Instance {
	t.Helper()
	class := v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}
	cid := &classID{class: class, id: v1alpha1.FullDeploymentID(apsDeploymentID), record: "id-" + apsDeploymentID[:12]}
	in, err := p.createInstance(&providerView{name: rigProvider}, cid, nil, "alloc-a", placeOpts{name: name, joined: joined})
	if err != nil {
		t.Fatalf("create Instance %s: %v", name, err)
	}
	return in
}

// endFailed ends an Instance as failed, its release owed (releaseRequired), with the status write its pass makes.
func (e *apsEnv) endFailed(in *v1alpha1.Instance) {
	e.t.Helper()
	cur := e.inst(in.Namespace, in.Name)
	et := metav1.NewTime(apsT0)
	cur.Status.Phase, cur.Status.EndReason, cur.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonQualificationFailed, &et
	if err := e.admin.Status().Update(e.ctx, cur); err != nil {
		e.t.Fatalf("end %s: %v", in.Name, err)
	}
}

// causeHook is an interceptor over a client that runs before or after the client's write of alloc-a's release cause, once.
func causeHook(before bool, run func()) interceptor.Funcs {
	var fired atomic.Bool
	return interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		a, ok := obj.(*v1alpha1.Allocation)
		isCause := ok && a.Name == "alloc-a" && a.Annotations[apsReleaseCause] != "" && !fired.Load()
		if isCause && before {
			fired.Store(true)
			run()
		}
		err := c.Update(ctx, obj, opts...)
		if isCause && !before && err == nil {
			fired.Store(true)
			run()
		}
		return err
	}}
}

func TestSharingCompareAndSwapOnARealAPIServer(t *testing.T) {
	t.Setenv("HPCBURST_TESTENV_PORT_BASE", managerPortBase)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	cp, err := testenv.Start(ctx, t.TempDir(), testenv.Options{BeforeControllerManager: installTestCRDs})
	if err != nil {
		t.Fatalf("start the control plane: %v", err)
	}
	defer func() {
		if err := cp.Stop(); err != nil {
			t.Errorf("stop the control plane: %v", err)
		}
		if err := cp.AssertAllDead(); err != nil {
			t.Errorf("leftover process: %v", err)
		}
	}()
	s, err := Scheme()
	if err != nil {
		t.Fatal(err)
	}
	admin, err := client.NewWithWatch(cp.Config, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	clock := pfake.NewClock(apsT0)
	env := func(t *testing.T) *apsEnv { return &apsEnv{t: t, ctx: ctx, admin: admin, clock: clock} }

	// The fixture of the three interleavings: md-x's Allocation alloc-a, pending, with md-x's Instance x1 failed on it
	// (its release owed, nothing else on it lives) and md-z's claim for its Instance z1, written before the release
	// reads the Allocation; z1 is created, and confirmed, around the release's compare-and-swap.
	fixture := func(e *apsEnv, ns string) (x1 *v1alpha1.Instance, zp *pass) {
		e.t.Helper()
		e.create(apsShared(ns, "md-x", "24Gi", "md-z"))
		e.create(apsShared(ns, "md-z", "24Gi", "md-x"))
		xp := e.mustPass(e.admin, ns, "md-x")
		x1 = createIn(e.t, xp, "x1", "")
		e.allocation(ns, `[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`,`+apsClaimJSON("md-z", "z1", "24Gi", "")+`]`, v1alpha1.AllocationPending)
		e.endFailed(x1)
		return x1, e.mustPass(e.admin, ns, "md-z")
	}

	t.Run("AReleaseAndANewClaimedInstanceNeverBothLand", func(t *testing.T) {
		t.Run("the release's cause lands first and refuses the confirm", func(t *testing.T) {
			e := env(t)
			ns := e.namespace("sh-cause-first")
			_, zp := fixture(e, ns)
			view := e.get(ns) // md-z's read of alloc-a, before the release's
			var refused string
			var z1 *v1alpha1.Instance
			hook := causeHook(false, func() {
				z1 = createIn(t, zp, "z1", view.UID)
				var err error
				if refused, err = zp.confirm(z1, view); err != nil {
					t.Errorf("z1's confirm after the release's cause: %v", err)
				}
			})
			xc := interceptor.NewClient(admin, hook)
			xp, err := e.pass(xc, ns, "md-x")
			if err != nil {
				t.Fatal(err)
			}
			if err := xp.instances(); err != nil {
				t.Fatalf("md-x's pass over its failed x1: %v", err)
			}
			if z1 == nil {
				t.Fatal("the release wrote no cause on alloc-a: the interleaving did not happen")
			}
			if !strings.Contains(refused, "carries a release cause") {
				t.Errorf("z1's confirm: refused %q, want it refused for alloc-a's release cause", refused)
			}
			a := e.get(ns)
			if want := "Instance x1 failed: QualificationFailed"; a.Annotations[apsReleaseCause] != want || a.DeletionTimestamp.IsZero() {
				t.Errorf("alloc-a: cause %q, deleting %v; want the cause %q and its deletion", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero(), want)
			}
			// md-z's next pass ends z1 Drained (the resume rule's refusal), owing nothing, and never instructs it.
			if err := e.mustPass(admin, ns, "md-z").instances(); err != nil {
				t.Fatalf("md-z's next pass: %v", err)
			}
			got := e.inst(ns, "z1")
			if got.Status.Phase != v1alpha1.InstanceEnded || got.Status.EndReason != v1alpha1.ReasonDrained || got.Status.StartInstructionTime != nil {
				t.Errorf("z1: phase %q, reason %q, start instruction %v; want ended Drained, never instructed", got.Status.Phase, got.Status.EndReason, got.Status.StartInstructionTime)
			}
			if _, marked := got.Annotations[shEndedAlone]; marked {
				t.Errorf("z1 carries the ended-alone mark %v: a refused confirm owes nothing", got.Annotations)
			}
			if uid, _ := e.uidOf(ns, "z1"); uid != "" {
				t.Errorf("z1's claim carries the uid %s, want none", uid)
			}
			e.invariant(ns, "z1")
		})
		t.Run("the confirm lands first and fails the release's compare-and-swap", func(t *testing.T) {
			e := env(t)
			ns := e.namespace("sh-confirm-first")
			_, zp := fixture(e, ns)
			view := e.get(ns)
			var z1 *v1alpha1.Instance
			hook := causeHook(true, func() {
				z1 = createIn(t, zp, "z1", view.UID)
				if refused, err := zp.confirm(z1, view); err != nil || refused != "" {
					t.Errorf("z1's confirm before the release's compare-and-swap: refused %q, %v; want it confirmed", refused, err)
				}
			})
			xp, err := e.pass(interceptor.NewClient(admin, hook), ns, "md-x")
			if err != nil {
				t.Fatal(err)
			}
			err = xp.instances()
			if z1 == nil {
				t.Fatal("the release tried no cause on alloc-a: the interleaving did not happen")
			}
			if !apierrors.IsConflict(err) {
				t.Fatalf("md-x's release after z1's confirm returned %v, want a conflict on alloc-a", err)
			}
			if uid, _ := e.uidOf(ns, "z1"); uid != string(z1.UID) {
				t.Errorf("z1's claim carries the uid %q, want z1's %s", uid, z1.UID)
			}
			// The release is decided again on a fresh read: z1 lives on alloc-a, so the Allocation stays.
			if err := e.mustPass(admin, ns, "md-x").instances(); err != nil {
				t.Fatalf("md-x's next pass: %v", err)
			}
			if a := e.get(ns); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
				t.Errorf("alloc-a after the fresh read: cause %q, deleting %v; want it kept for z1", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
			}
			e.invariant(ns, "z1")
		})
		t.Run("an Instance created before the release's read holds the release, its confirm landing after", func(t *testing.T) {
			e := env(t)
			ns := e.namespace("sh-created-before")
			_, zp := fixture(e, ns)
			z1 := createIn(t, zp, "z1", e.get(ns).UID)
			if err := e.mustPass(admin, ns, "md-x").instances(); err != nil {
				t.Fatalf("md-x's pass over its failed x1, z1 created: %v", err)
			}
			if a := e.get(ns); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
				t.Fatalf("alloc-a: cause %q, deleting %v; want the release held while z1 lives, confirmed or not", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
			}
			if err := e.mustPass(admin, ns, "md-z").instances(); err != nil {
				t.Fatalf("md-z's pass: %v", err)
			}
			if uid, _ := e.uidOf(ns, "z1"); uid != string(z1.UID) {
				t.Errorf("z1's claim carries the uid %q after md-z's pass, want z1's %s (the resume rule's confirm)", uid, z1.UID)
			}
			e.invariant(ns, "z1")
		})
	})

	t.Run("AConfirmLosesToTheJobsStart", func(t *testing.T) {
		e := env(t)
		ns := e.namespace("sh-job-start")
		mdx, mdz := apsShared(ns, "md-x", "24Gi", "md-z"), apsShared(ns, "md-z", "24Gi", "md-x")
		e.create(mdx)
		e.create(mdz)
		xp := e.mustPass(admin, ns, "md-x")
		x1 := createIn(t, xp, "x1", "")
		e.allocation(ns, `[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`]`, v1alpha1.AllocationPending)
		zp := e.mustPass(admin, ns, "md-z")
		pv, tgt := apsTarget()
		g := shareGroup{members: map[string]*v1alpha1.ModelDeployment{"md-x": mdx, "md-z": mdz}}
		claimed, wrote, err := zp.claimOn(e.get(ns), pv, tgt, nil, g, zp.claimFor("z1", ""))
		if err != nil || !wrote {
			t.Fatalf("md-z's claim on alloc-a: wrote %v, %v; want it written", wrote, err)
		}
		e.setPhase(ns, v1alpha1.AllocationRunning) // the job starts between the claim and the create
		z1 := createIn(t, zp, "z1", claimed.UID)
		refused, err := zp.confirm(z1, claimed)
		if err != nil {
			t.Fatalf("z1's confirm: %v", err)
		}
		if !strings.Contains(refused, "job has started") {
			t.Errorf("z1's confirm after the job's start: refused %q, want it refused for the started job", refused)
		}
		if uid, ok := e.uidOf(ns, "z1"); !ok || uid != "" {
			t.Errorf("z1's claim: present %v, uid %q; want it there, unconfirmed", ok, uid)
		}
		if err := e.mustPass(admin, ns, "md-z").instances(); err != nil {
			t.Fatalf("md-z's next pass: %v", err)
		}
		if got := e.inst(ns, "z1"); got.Status.Phase != v1alpha1.InstanceEnded || got.Status.EndReason != v1alpha1.ReasonDrained || got.Status.StartInstructionTime != nil {
			t.Errorf("z1: phase %q, reason %q, start instruction %v; want ended Drained, never instructed", got.Status.Phase, got.Status.EndReason, got.Status.StartInstructionTime)
		}
		if a := e.get(ns); a.Annotations[apsReleaseCause] != "" || !a.DeletionTimestamp.IsZero() {
			t.Errorf("alloc-a: cause %q, deleting %v; a refused confirm releases nothing", a.Annotations[apsReleaseCause], !a.DeletionTimestamp.IsZero())
		}
	})

	t.Run("AConcurrentClaimLosesItsCompareAndSwap", func(t *testing.T) {
		for _, row := range []struct {
			name, zShare string
			room         bool
		}{
			{"room for both: the loser claims again on its fresh read", "24Gi", true},
			{"no room left: the loser claims nothing", "40Gi", false},
		} {
			t.Run(row.name, func(t *testing.T) {
				e := env(t)
				ns := e.namespace("sh-concurrent-" + map[bool]string{true: "room", false: "full"}[row.room])
				mdx := apsShared(ns, "md-x", "24Gi", "md-y", "md-z")
				mdy := apsShared(ns, "md-y", "24Gi", "md-x", "md-z")
				mdz := apsShared(ns, "md-z", row.zShare, "md-x", "md-y")
				for _, md := range []*v1alpha1.ModelDeployment{mdx, mdy, mdz} {
					e.create(md)
				}
				x1 := createIn(t, e.mustPass(admin, ns, "md-x"), "x1", "")
				e.allocation(ns, `[`+apsClaimJSON("md-x", "x1", "24Gi", string(x1.UID))+`]`, v1alpha1.AllocationPending)
				g := shareGroup{members: map[string]*v1alpha1.ModelDeployment{"md-x": mdx, "md-y": mdy, "md-z": mdz}}
				pv, tgt := apsTarget()
				read := e.get(ns) // both passes read alloc-a here, before either claims
				yp := e.mustPass(admin, ns, "md-y")
				var updates, conflicts atomic.Int32
				count := func(obj client.Object, err error) {
					if _, ok := obj.(*v1alpha1.Allocation); ok {
						updates.Add(1)
						if apierrors.IsConflict(err) {
							conflicts.Add(1)
						}
					}
				}
				zc := interceptor.NewClient(admin, interceptor.Funcs{
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						err := c.Update(ctx, obj, opts...)
						count(obj, err)
						return err
					},
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						err := c.Patch(ctx, obj, patch, opts...)
						count(obj, err)
						return err
					},
				})
				zp, err := e.pass(zc, ns, "md-z")
				if err != nil {
					t.Fatal(err)
				}
				if _, wrote, err := yp.claimOn(read.DeepCopy(), pv, tgt, nil, g, yp.claimFor("y1", "")); err != nil || !wrote {
					t.Fatalf("md-y's claim: wrote %v, %v", wrote, err)
				}
				_, wrote, err := zp.claimOn(read.DeepCopy(), pv, tgt, nil, g, zp.claimFor("z1", ""))
				if err != nil {
					t.Fatalf("md-z's claim: %v", err)
				}
				var names []string
				for _, c := range e.record(ns) {
					names = append(names, c.Instance+"="+c.GPUMemory)
				}
				want := "x1=24Gi,y1=24Gi"
				if row.room {
					want += ",z1=24Gi"
				}
				if wrote != row.room || strings.Join(names, ",") != want {
					t.Errorf("md-z's claim wrote %v; alloc-a's record holds %v, want %s", wrote, names, want)
				}
				if conflicts.Load() != 1 {
					t.Errorf("md-z's claim met %d conflicts in %d writes, want exactly 1: the race did not happen", conflicts.Load(), updates.Load())
				}
			})
		}
	})
}
