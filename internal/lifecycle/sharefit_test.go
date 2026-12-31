package lifecycle

// The agent-facing side of a shared Allocation (HBEP-259, phase 1, Start order and builds: The start set; The agent:
// Several Instances, Devices, Shareable, and mixed versions, When the job doesn't fit what was claimed; PR D2). The
// Backend is driven with literal registrations, reports and desired-state calls; each share record is literal JSON
// (apsClaimJSON and sfClaim); every expected value is written out: 24Gi is 25769803776 bytes, and the registered
// indexes are chosen apart from the positions so a position read as an index shows.

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// sfShareBytes is 24Gi in bytes, every claim's share in these fixtures.
const sfShareBytes = 25769803776

// sfAgent is the agent instance ID the fixtures register; sfOther another one.
var (
	sfAgent = strings.Repeat("ab", 16)
	sfOther = strings.Repeat("cd", 16)
)

// sfClaim is one claim's JSON at a device position, 24Gi, confirmed with uid ("" for none).
func sfClaim(md, inst string, pos int, uid types.UID) string {
	s := `{"deployment":"` + md + `","instance":"` + inst + `","gpuIndex":` + string(rune('0'+pos)) + `,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"`
	if uid != "" {
		s += `,"uid":"` + string(uid) + `"`
	}
	return s + `}`
}

// sfObjs is a shareable Allocation alloc-a of md-x, Running, with md-x's x1 and md-z's z1 on it, z1 joined.
type sfObjs struct {
	mdx, mdz *v1alpha1.ModelDeployment
	a        *v1alpha1.Allocation
	x1, z1   *v1alpha1.Instance
	id       *appsv1.ControllerRevision
}

func sfObjects(xPos, zPos int) *sfObjs {
	o := &sfObjs{mdx: shMD("md-x"), mdz: shMD("md-z")}
	o.x1 = shInst("x1", o.mdx, "alloc-a", v1alpha1.InstancePending)
	o.z1 = shInst("z1", o.mdz, "alloc-a", v1alpha1.InstancePending)
	o.a = shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
	o.a.Annotations[apsShareable] = "true"
	o.a.Annotations[shKey] = `[` + sfClaim("md-x", "x1", xPos, o.x1.UID) + `,` + sfClaim("md-z", "z1", zPos, o.z1.UID) + `]`
	o.z1.Annotations = map[string]string{apsJoined: string(o.a.UID)}
	// Both name one identity record, a literal one, which a starting Instance's checks read for their file list.
	o.id = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "id-sf", Namespace: rigNS}, Revision: 1,
		Data: runtime.RawExtension{Raw: []byte(`{"scheme":"test","sha256":"test","canonical":{"files":[{"path":"config.json","sha256":"` + strings.Repeat("1", 64) + `"}]}}`)}}
	o.x1.Spec.IdentityRecord, o.z1.Spec.IdentityRecord = "id-sf", "id-sf"
	return o
}

// sfInstructed makes an Instance starting, instructed under the agent instance agent.
func sfInstructed(in *v1alpha1.Instance, agent string) {
	st := metav1.NewTime(shT0.Add(-time.Minute))
	in.Status.Phase, in.Status.StartInstructionTime = v1alpha1.InstanceStarting, &st
	in.Status.Agent = &v1alpha1.AgentRegistration{AgentInstanceID: agent}
}

// newSfFix is newShFix with ControllerRevisions in the scheme.
func newSfFix(t *testing.T, objs ...client.Object) *shFix {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.ModelDeployment{}, &v1alpha1.Instance{}, &v1alpha1.Allocation{}).Build()
	clock := pfake.NewClock(shT0)
	dir := t.TempDir()
	r := &Reconciler{Client: c, Reader: c, Clock: clock, Recorder: &MemoryRecorder{},
		Backend: &Backend{Reader: c, Clock: clock, CredentialsDir: dir}, Config: Config{CredentialsDir: dir, sharing: true}}
	return &shFix{t: t, c: c, r: r}
}

func (o *sfObjs) fix(t *testing.T, extra ...client.Object) *shFix {
	t.Helper()
	return newSfFix(t, append([]client.Object{o.mdx, o.mdz, o.a, o.x1, o.z1, o.id}, extra...)...)
}

// caller is the agent instance agent of alloc-a.
func (o *sfObjs) caller(agent string) agentapi.Caller {
	return agentapi.Caller{Namespace: rigNS, Allocation: "alloc-a", AllocationUID: string(o.a.UID), AgentInstanceID: agent}
}

func sfRegister(t *testing.T, f *shFix, c agentapi.Caller, instances bool, gpus ...agentapi.GPU) {
	t.Helper()
	if _, err := f.r.Backend.Register(context.Background(), c, agentapi.RegisterRequest{Node: "node-1", CPUArch: rigArch, GPUs: gpus, Instances: instances}); err != nil {
		t.Fatal(err)
	}
}

func sfDesired(t *testing.T, f *shFix, c agentapi.Caller) agentapi.DesiredState {
	t.Helper()
	d, err := f.r.Backend.Desired(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// sfListed is a desired state's list as "uid@gpuIndex/shareBytes", by Instance name.
func sfListed(d agentapi.DesiredState, names map[string]string) []string {
	var out []string
	for _, i := range d.Instances {
		idx := "none"
		if i.GPUIndex != nil {
			idx = string(rune('0' + *i.GPUIndex))
		}
		out = append(out, names[i.UID]+"@"+idx+"/"+resource.NewQuantity(i.Launch.ShareBytes, resource.BinarySI).String())
	}
	return out
}

func (o *sfObjs) names() map[string]string {
	return map[string]string{string(o.x1.UID): "x1", string(o.z1.UID): "z1"}
}

// TestASharedAllocationsFirstRunListsEveryConfirmedInstance (HBEP-259, phase 1, The start set): the first desired state
// that runs anything waits until the Allocation is Running and every confirmed claim's Instance is known, then lists
// every confirmed live Instance at once, in list mode even for one, with its share in bytes and its device; it never
// sends idle to an Allocation that already runs one of them.
func TestASharedAllocationsFirstRunListsEveryConfirmedInstance(t *testing.T) {
	gpu := agentapi.GPU{Index: 7, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920}
	t.Run("pending: nothing runs", func(t *testing.T) {
		o := sfObjects(0, 0)
		o.a.Status.AtProvider.Phase, o.a.Status.AtProvider.StartTime = v1alpha1.AllocationPending, nil
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		if d := sfDesired(t, f, o.caller(sfAgent)); d.Action != agentapi.ActionIdle {
			t.Errorf("a pending shareable Allocation's desired state is %s, want idle", d.Action)
		}
	})
	t.Run("z1's pass delayed: the first run lists x1 and z1 at once", func(t *testing.T) {
		o := sfObjects(0, 0)
		sfInstructed(o.x1, sfAgent) // x1's pass has instructed it; z1's hasn't run yet
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		d := sfDesired(t, f, o.caller(sfAgent))
		got := sfListed(d, o.names())
		if d.Action != agentapi.ActionRun || d.Instance != nil || strings.Join(got, ",") != "x1@7/24Gi,z1@7/24Gi" {
			t.Errorf("the first run is %s, single %v, list %v; want run, list mode, x1@7/24Gi and z1@7/24Gi", d.Action, d.Instance != nil, got)
		}
		for _, i := range d.Instances {
			if i.Launch.ShareBytes != sfShareBytes {
				t.Errorf("%s's shareBytes %d, want %d", o.names()[i.UID], i.Launch.ShareBytes, int64(sfShareBytes))
			}
		}
	})
	t.Run("a confirmed claim's Instance not yet known: nothing runs", func(t *testing.T) {
		o := sfObjects(0, 0)
		f := newSfFix(t, o.mdx, o.mdz, o.a, o.x1, o.id) // z1 is not in the reads yet
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		if d := sfDesired(t, f, o.caller(sfAgent)); d.Action != agentapi.ActionIdle {
			t.Errorf("with z1 unknown the desired state is %s %v, want idle until every confirmed claim's Instance is known", d.Action, sfListed(d, o.names()))
		}
	})
	t.Run("once x1 runs, a claim whose Instance has gone never idles it", func(t *testing.T) {
		o := sfObjects(0, 0)
		sfInstructed(o.x1, sfAgent)
		f := newSfFix(t, o.mdx, o.mdz, o.a, o.x1, o.id) // z1 has gone; its spent claim is still in the record
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		d := sfDesired(t, f, o.caller(sfAgent))
		if got := sfListed(d, o.names()); d.Action != agentapi.ActionRun || strings.Join(got, ",") != "x1@7/24Gi" {
			t.Errorf("the desired state is %s %v, want x1@7/24Gi run: an idle would stop x1's engine", d.Action, got)
		}
	})
	t.Run("once x1 was instructed, its end and a gone claim never idle z1", func(t *testing.T) {
		o := sfObjects(0, 0)
		sfInstructed(o.x1, sfAgent)
		et := metav1.NewTime(shT0)
		o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
		gone := newUID() // a third confirmed claim whose Instance has gone
		o.a.Annotations[shKey] = strings.TrimSuffix(o.a.Annotations[shKey], "]") + `,` + sfClaim("md-q", "q1", 0, gone) + `]`
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		d := sfDesired(t, f, o.caller(sfAgent))
		if got := sfListed(d, o.names()); d.Action != agentapi.ActionRun || strings.Join(got, ",") != "z1@7/24Gi" {
			t.Errorf("the desired state is %s %v, want z1@7/24Gi run: the set began when x1 was instructed", d.Action, got)
		}
	})
	t.Run("an Instance instructed under another agent instance is left out", func(t *testing.T) {
		o := sfObjects(0, 0)
		sfInstructed(o.x1, sfAgent)
		sfInstructed(o.z1, sfOther)
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		if got := sfListed(sfDesired(t, f, o.caller(sfAgent)), o.names()); strings.Join(got, ",") != "x1@7/24Gi" {
			t.Errorf("the list is %v, want x1@7/24Gi alone", got)
		}
	})
	t.Run("one confirmed claim: list mode", func(t *testing.T) {
		o := sfObjects(0, 0)
		o.a.Annotations[shKey] = `[` + sfClaim("md-x", "x1", 0, o.x1.UID) + `,` + sfClaim("md-z", "z1", 0, "") + `]` // z1's claim unconfirmed
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, gpu)
		d := sfDesired(t, f, o.caller(sfAgent))
		if got := sfListed(d, o.names()); d.Action != agentapi.ActionRun || d.Instance != nil || strings.Join(got, ",") != "x1@7/24Gi" {
			t.Errorf("the desired state is %s, single %v, list %v; want x1@7/24Gi alone in list mode, z1 unconfirmed", d.Action, d.Instance != nil, got)
		}
	})
}

// TestAnAgentWithoutTheCapabilityGetsNoList (HBEP-259, phase 1, The agent: Shareable, and mixed versions): an agent that
// registered without the instances capability is listed nothing on a shareable Allocation, and never given an
// Instance in the single form, which it would run uncapped.
func TestAnAgentWithoutTheCapabilityGetsNoList(t *testing.T) {
	o := sfObjects(0, 0)
	sfInstructed(o.x1, sfAgent)
	sfInstructed(o.z1, sfAgent)
	f := o.fix(t)
	sfRegister(t, f, o.caller(sfAgent), false, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920})
	if d := sfDesired(t, f, o.caller(sfAgent)); d.Action != agentapi.ActionIdle || d.Instance != nil || len(d.Instances) != 0 {
		t.Errorf("the incapable agent's desired state is %s, single %v, list of %d; want idle", d.Action, d.Instance != nil, len(d.Instances))
	}
}

// TestAClaimsPositionIsMappedToTheRegisteredIndex (HBEP-259, phase 1, The agent: Devices): a claim's gpuIndex is a
// position among the registered GPUs in index order, sent as the registered index and used for the verified cap. Two
// GPUs registered out of order, indexes 5 then 2: position 0 is index 2 (40,960 MiB) and position 1 index 5 (81,920
// MiB). And one GPU registered at index 3: position 0 is index 3.
func TestAClaimsPositionIsMappedToTheRegisteredIndex(t *testing.T) {
	t.Run("two GPUs, out of order", func(t *testing.T) {
		o := sfObjects(0, 1)
		sfInstructed(o.x1, sfAgent)
		sfInstructed(o.z1, sfAgent)
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true,
			agentapi.GPU{Index: 5, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920}, agentapi.GPU{Index: 2, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
		if got := sfListed(sfDesired(t, f, o.caller(sfAgent)), o.names()); strings.Join(got, ",") != "x1@2/24Gi,z1@5/24Gi" {
			t.Errorf("the list is %v, want x1@2/24Gi (position 0) and z1@5/24Gi (position 1)", got)
		}
		p := f.pass("md-z", shT0)
		for _, c := range []struct {
			pos  int32
			want string
		}{{0, "0.6"}, {1, "0.3"}} {
			got, err := p.injectedCap(p.allocNamed("alloc-a"), instanceShare{gpuIndex: c.pos, gpuMemory: resource.MustParse("24Gi")})
			if err != nil || got != c.want {
				t.Errorf("the cap at position %d is %q (%v), want %s: 24Gi of the registered GPU there", c.pos, got, err, c.want)
			}
		}
	})
	t.Run("one GPU at index 3", func(t *testing.T) {
		o := sfObjects(0, 0)
		sfInstructed(o.x1, sfAgent)
		sfInstructed(o.z1, sfAgent)
		f := o.fix(t)
		sfRegister(t, f, o.caller(sfAgent), true, agentapi.GPU{Index: 3, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920})
		if got := sfListed(sfDesired(t, f, o.caller(sfAgent)), o.names()); strings.Join(got, ",") != "x1@3/24Gi,z1@3/24Gi" {
			t.Errorf("the list is %v, want both at index 3", got)
		}
		p := f.pass("md-x", shT0)
		if got, err := p.injectedCap(p.allocNamed("alloc-a"), instanceShare{gpuIndex: 0, gpuMemory: resource.MustParse("24Gi")}); err != nil || got != "0.3" {
			t.Errorf("the cap at position 0 is %q (%v), want 0.3, against index 3's 81,920 MiB", got, err)
		}
	})
}

// TestTheBackendReadsAListReportByUID (HBEP-259, phase 1, The agent: Several Instances): a report's list is read entry by
// entry, by UID: each Instance's key is stored, each worker's health tracked, the pass reads its own entry (agent), the
// metrics read each Instance's workers, and every deployment on the Allocation is enqueued.
func TestTheBackendReadsAListReportByUID(t *testing.T) {
	o := sfObjects(0, 0)
	sfInstructed(o.x1, sfAgent)
	sfInstructed(o.z1, sfAgent)
	f := o.fix(t)
	var enqueued []string
	f.r.Backend.Enqueue = func(k types.NamespacedName) { enqueued = append(enqueued, k.Name) }
	ctx := context.Background()
	sfRegister(t, f, o.caller(sfAgent), true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920})
	read := metav1.NewTime(shT0.Add(-5 * time.Second)).Time
	run, tok := int64(1), int64(100)
	worker := func(pid int) agentapi.WorkerReport {
		return agentapi.WorkerReport{Name: "worker-0", Generation: 0, Phase: agentapi.PartRunning, PID: pid,
			Health: &agentapi.Health{ProbeOK: true, MetricsReadAt: &read, RunningRequests: &run, GeneratedTokens: &tok}}
	}
	key := strings.Repeat("e", 64)
	rep := agentapi.Report{Seq: 1, Time: shT0, Instances: []agentapi.InstanceReport{
		{UID: string(o.x1.UID), Workers: []agentapi.WorkerReport{worker(101)}},
		{UID: string(o.z1.UID), Workers: []agentapi.WorkerReport{worker(202)}, Key: key},
	}}
	enqueued = nil
	if err := f.r.Backend.Report(ctx, o.caller(sfAgent), rep); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(agentapi.InstanceKeyPath(f.r.Config.CredentialsDir, string(o.z1.UID))); err != nil {
		t.Errorf("z1's key, in the list's second entry, is not stored: %v", err)
	}
	if _, ok := f.r.Backend.healthOf(o.a.UID, string(o.z1.UID), worker(202)); !ok {
		t.Errorf("z1's worker's health is not tracked")
	}
	if got := strings.Join(enqueued, ","); got != "md-x,md-z" {
		t.Errorf("the report enqueued %s, want md-x,md-z: every deployment on the Allocation", got)
	}
	p := f.pass("md-z", shT0)
	av, err := p.agent(ownInst(t, p, "z1"), p.allocNamed("alloc-a"), p.settingsOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if av.report == nil || av.report.UID != string(o.z1.UID) || len(av.report.Workers) != 1 || av.report.Workers[0].PID != 202 {
		t.Errorf("z1's pass reads %+v as its report, want its own entry, worker PID 202", av.report)
	}
	c := &instanceCollector{cache: f.c, backend: f.r.Backend, clock: f.r.Clock, started: func() time.Time { return shT0.Add(-time.Hour) }}
	n := 0
	for _, m := range c.collect(nil) {
		if strings.Contains(m.Desc().String(), `"hpcburst_instance_metrics_read_timestamp_seconds"`) {
			n++
		}
	}
	if n != 2 {
		t.Errorf("%d metrics-read series, want 2: x1's reported worker and z1's", n)
	}
}

// sfRig is the rig with no fake agents, md-x and md-z placed on one Allocation, its job Running, and its agent
// registered by the test with the given capability and GPUs. It returns the Allocation's name and its caller.
func sfRig(t *testing.T, instances bool, gpus ...agentapi.GPU) (*rig, string, agentapi.Caller) {
	t.Helper()
	rg := psRig(t)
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
	a := psAlloc(rg, alloc)
	c := agentapi.Caller{Namespace: rigNS, Allocation: alloc, AllocationUID: string(a.UID), AgentInstanceID: sfAgent, JobID: a.Annotations[v1alpha1.AnnotationJobID]}
	if _, err := rg.backend.Register(rg.ctx, c, agentapi.RegisterRequest{Node: "node-1", CPUArch: rigArch, GPUs: gpus, Instances: instances}); err != nil {
		t.Fatal(err)
	}
	// Two passes each: the first instructs, the second judges the registration.
	for range 2 {
		for _, md := range []string{"md-x", "md-z"} {
			if _, err := rg.r.Reconcile(rg.ctx, psRequest(md)); err != nil {
				t.Fatalf("reconcile %s: %v", md, err)
			}
		}
	}
	return rg, alloc, c
}

// sfRefusals are the namespace's share refusal records' data, decoded here.
func sfRefusals(t *testing.T, rg *rig) []string {
	t.Helper()
	var list appsv1.ControllerRevisionList
	if err := rg.c.List(rg.ctx, &list, client.InNamespace(rigNS), client.MatchingLabels{"hpcburst.groundnuty.github.io/record": "share-refused"}); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range list.Items {
		if !strings.HasPrefix(r.Name, "share-refused-") {
			t.Errorf("refusal record %s is not named share-refused-<hash>", r.Name)
		}
		out = append(out, string(r.Data.Raw))
	}
	return out
}

// sfEnded is the Instance of the deployment on the Allocation, read from the store.
func sfOn(t *testing.T, rg *rig, md, alloc string) *v1alpha1.Instance {
	t.Helper()
	for _, in := range rg.instances(md) {
		if in.Spec.AllocationRef.Name == alloc {
			return &in
		}
	}
	t.Fatalf("%s has no Instance on %s", md, alloc)
	return nil
}

// TestShareDoesNotFitEndsEveryClaimButTheFirst (HBEP-259, phase 1, When the job doesn't fit what was claimed): the agent
// registers one GPU of 40,960 MiB, below the 48Gi the two claims on it sum to. The Backend lists x1 alone; md-z's own pass
// ends z1 with ShareDoesNotFit, a failed end (a failing event, never back by the ended-alone mark while x1 lives, no
// crash-loop hold); the refusal record is written, md-z's next shared placement on the partition is refused with
// SpecUnsupported naming the registered memory, and a change of the partition's gpuMemory lifts the refusal.
func TestShareDoesNotFitEndsEveryClaimButTheFirst(t *testing.T) {
	rg, alloc, c := sfRig(t, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
	x1, z1 := sfOn(t, rg, "md-x", alloc), sfOn(t, rg, "md-z", alloc)
	d, err := rg.backend.Desired(rg.ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Instances) != 1 || d.Instances[0].UID != string(x1.UID) {
		t.Errorf("the desired state lists %d Instances (%+v), want x1 alone", len(d.Instances), d.Instances)
	}
	var endMsg string
	for _, cnd := range z1.Status.Conditions {
		if cnd.Type == v1alpha1.ConditionHealthy {
			endMsg = cnd.Message
		}
	}
	if z1.Status.EndReason != v1alpha1.ReasonShareDoesNotFit || !strings.Contains(endMsg, "40960 MiB") {
		t.Errorf("z1 ended %q (%q), want ShareDoesNotFit naming the registered 40960 MiB", z1.Status.EndReason, endMsg)
	}
	if x1.Status.Phase == v1alpha1.InstanceEnded {
		t.Errorf("x1, the first claim on the device, ended %q", x1.Status.EndReason)
	}
	if z1.Annotations[shEndedAlone] != alloc {
		t.Errorf("z1's ended-alone mark is %q, want %s: md-z never places there again", z1.Annotations[shEndedAlone], alloc)
	}
	if n := len(rg.rec.Find(eventFailing, "ShareDoesNotFit")); n != 1 {
		t.Errorf("%d failing ShareDoesNotFit events, want 1", n)
	}
	var holds appsv1.ControllerRevisionList
	if err := rg.c.List(rg.ctx, &holds, client.MatchingLabels{"hpcburst.groundnuty.github.io/record": "crash-loop-hold"}); err != nil || len(holds.Items) != 0 {
		t.Errorf("%d crash-loop hold records (%v), want none: ShareDoesNotFit holds no ID", len(holds.Items), err)
	}
	refusals := sfRefusals(t, rg)
	if len(refusals) != 1 || !strings.Contains(refusals[0], `"kind":"memory"`) || !strings.Contains(refusals[0], `"partition":"`+rigPartition+`"`) ||
		!strings.Contains(refusals[0], `"gpuMemory":"80Gi"`) || !strings.Contains(refusals[0], `"registeredMiB":40960`) {
		t.Fatalf("refusal records %v, want one: memory, partition %s, gpuMemory 80Gi, 40960 MiB registered", refusals, rigPartition)
	}
	if n := len(rg.liveInstances("md-z")); n != 0 {
		t.Errorf("md-z placed %d Instances after the refusal, want none on its only Provider", n)
	}
	if cnd := rg.condition("md-z", v1alpha1.ConditionDegraded); cnd.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(cnd.Message, "40960 MiB") {
		t.Errorf("md-z is Degraded %s %q, want SpecUnsupported naming the registered 40960 MiB", cnd.Reason, cnd.Message)
	}
	// The partition's gpuMemory changes: the record no longer refuses.
	var prof v1alpha1.PlatformProfile
	if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProfile}, &prof); err != nil {
		t.Fatal(err)
	}
	prof.Spec.Partitions[0].GPUMemory = ptrTo(resource.MustParse("40Gi"))
	if err := rg.c.Update(rg.ctx, &prof); err != nil {
		t.Fatal(err)
	}
	in := psPlace(rg, "md-z")
	if in.Spec.AllocationRef.Name == alloc {
		t.Errorf("md-z placed again on %s, where it ended alone", alloc)
	}
}

// TestAMissingCapabilityEndsEveryClaim (HBEP-259, phase 1, When the job doesn't fit what was claimed, as ruled): md-x and
// md-z placed on one Allocation of the rig, whose job then starts; the rig's agent registers without the instances
// capability (afake.NewAgent), so every claim ends with ShareDoesNotFit, the first included, each a failed end: a
// failing event, the first to end marked ended-alone while the other lived (never back), each counted in its class's
// failure streak (the loop pause), and no crash-loop hold; the second end, with nothing else living there, releases the
// Allocation; the refusal record names the agent build, and sharing on the Provider is refused with SpecUnsupported
// naming it.
func TestAMissingCapabilityEndsEveryClaim(t *testing.T) {
	rg := psRig(t)
	rg.create(psShared("md-x", "24Gi", "md-z"))
	rg.create(psShared("md-z", "24Gi", "md-x"))
	alloc := psPlace(rg, "md-x").Spec.AllocationRef.Name
	if z1 := psPlace(rg, "md-z"); z1.Spec.AllocationRef.Name != alloc {
		t.Fatalf("md-z's Instance is on %s, want %s", z1.Spec.AllocationRef.Name, alloc)
	}
	rg.run(2*time.Minute, 10*time.Second) // the job starts, the agent registers, the passes instruct and then judge
	x1, z1 := sfOn(t, rg, "md-x", alloc), sfOn(t, rg, "md-z", alloc)
	for _, in := range []*v1alpha1.Instance{x1, z1} {
		if in.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
			t.Errorf("%s ended %q, want ShareDoesNotFit: without the capability every claim ends, the first included", in.Name, in.Status.EndReason)
		}
	}
	if x1.Annotations[shEndedAlone] != alloc {
		t.Errorf("x1, ended while z1 lived, carries ended-alone %q, want %s (never back)", x1.Annotations[shEndedAlone], alloc)
	}
	if n := len(rg.rec.Find(eventFailing, "ShareDoesNotFit")); n != 2 {
		t.Errorf("%d failing ShareDoesNotFit events, want 2", n)
	}
	class := v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}
	for _, md := range []string{"md-x", "md-z"} {
		if n := len(rg.passOf(md).classStreak(class)); n != 1 {
			t.Errorf("%s's class streak holds %d failures, want 1: a ShareDoesNotFit end counts toward the loop pause", md, n)
		}
	}
	var holds appsv1.ControllerRevisionList
	if err := rg.c.List(rg.ctx, &holds, client.MatchingLabels{"hpcburst.groundnuty.github.io/record": "crash-loop-hold"}); err != nil || len(holds.Items) != 0 {
		t.Errorf("%d crash-loop hold records (%v), want none", len(holds.Items), err)
	}
	if a, ok := rg.allocation(alloc); ok && a.DeletionTimestamp.IsZero() {
		t.Errorf("%s stays with no Instance living on it; want it released", alloc)
	}
	refusals := sfRefusals(t, rg)
	if len(refusals) != 1 || !strings.Contains(refusals[0], `"kind":"capability"`) || !strings.Contains(refusals[0], `"agentDigest":"`+rigAgentDigest+`"`) {
		t.Fatalf("refusal records %v, want one: capability, agent build %s", refusals, rigAgentDigest)
	}
	for _, md := range []string{"md-x", "md-z"} {
		if cnd := rg.condition(md, v1alpha1.ConditionDegraded); cnd.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(cnd.Message, rigAgentDigest) {
			t.Errorf("%s is Degraded %s %q, want SpecUnsupported naming the agent build", md, cnd.Reason, cnd.Message)
		}
		if n := len(rg.liveInstances(md)); n != 0 {
			t.Errorf("%s has %d live Instances after the refusal, want none on its only Provider", md, n)
		}
	}
	// The Provider's agent build changes: the record no longer refuses.
	next := strings.Repeat("b", 64)
	rg.r.Config.AgentDigest = func(string) (string, error) { return next, nil }
	if in := psPlace(rg, "md-x"); in.Spec.AllocationRef.Name == alloc {
		t.Errorf("md-x placed again on %s, released", alloc)
	}
}

// TestAnOverflowedDeviceStaysJudgedAsItWas (HBEP-259, phase 1, When the job doesn't fit what was claimed): three claims
// of 24Gi on one device registered at 61,440 MiB (60Gi) sum to 72Gi, so every claim but the first, z1's and w1's, is not
// held. z1's pass ends it first, and its claim leaves the record; x1's and w1's left would fit (48Gi), but the judgement
// stays as it was made: the Backend still lists x1 alone, and w1's pass ends w1, so no Instance is listed after the
// first list began.
func TestAnOverflowedDeviceStaysJudgedAsItWas(t *testing.T) {
	shared := func(name string, with ...string) *v1alpha1.ModelDeployment {
		md := psShared(name, "24Gi", with...)
		md.Namespace, md.UID = rigNS, newUID()
		return md
	}
	mdx, mdz, mdw := shared("md-x", "md-z", "md-w"), shared("md-z", "md-x", "md-w"), shared("md-w", "md-x", "md-z")
	x1, z1, w1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending), shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending), shInst("w1", mdw, "alloc-a", v1alpha1.InstancePending)
	for _, in := range []*v1alpha1.Instance{x1, z1, w1} {
		sfInstructed(in, sfAgent)
		in.Status.Phase = v1alpha1.InstanceReady // instructed and serving: no checks asked for
	}
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
	a.Annotations[apsShareable] = "true"
	a.Annotations[shKey] = `[` + sfClaim("md-x", "x1", 0, x1.UID) + `,` + sfClaim("md-z", "z1", 0, z1.UID) + `,` + sfClaim("md-w", "w1", 0, w1.UID) + `]`
	z1.Annotations = map[string]string{apsJoined: string(a.UID)}
	w1.Annotations = map[string]string{apsJoined: string(a.UID)}
	f := newSfFix(t, mdx, mdz, mdw, a, x1, z1, w1)
	c := agentapi.Caller{Namespace: rigNS, Allocation: "alloc-a", AllocationUID: string(a.UID), AgentInstanceID: sfAgent}
	sfRegister(t, f, c, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 61440})
	if err := f.pass("md-z", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	if got := f.inst("z1"); got.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
		t.Fatalf("z1 ended %q, want ShareDoesNotFit", got.Status.EndReason)
	}
	if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1,md-w/w1" {
		t.Fatalf("the record holds %s after z1's end, want md-x/x1,md-w/w1", got)
	}
	d := sfDesired(t, f, c)
	if len(d.Instances) != 1 || d.Instances[0].UID != string(x1.UID) {
		t.Errorf("the desired state lists %d Instances after z1's end, want x1 alone: w1 was not held when the job registered", len(d.Instances))
	}
	if err := f.pass("md-w", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	if got := f.inst("w1"); got.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
		t.Errorf("w1 ended %q (%s), want ShareDoesNotFit: the device overflowed, and its judgement stays", got.Status.EndReason, got.Status.Phase)
	}
	if got := f.inst("x1"); got.Status.Phase == v1alpha1.InstanceEnded {
		t.Errorf("x1, the first claim, ended %q", got.Status.EndReason)
	}
}

// TestAnOverflowedDeviceHoldsOnlyItsFirstClaim: as above, z1 has ended ShareDoesNotFit; then x1, the claim held, ends
// (cleanly, its claim gone), so w1 is first in the record and alone would fit. It is still not held: the device
// overflowed with x1 held, and w1 is never listed after x1's engine loaded.
func TestAnOverflowedDeviceHoldsOnlyItsFirstClaim(t *testing.T) {
	shared := func(name string, with ...string) *v1alpha1.ModelDeployment {
		md := psShared(name, "24Gi", with...)
		md.Namespace, md.UID = rigNS, newUID()
		return md
	}
	mdx, mdz, mdw := shared("md-x", "md-z", "md-w"), shared("md-z", "md-x", "md-w"), shared("md-w", "md-x", "md-z")
	x1, z1, w1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstancePending), shInst("z1", mdz, "alloc-a", v1alpha1.InstancePending), shInst("w1", mdw, "alloc-a", v1alpha1.InstancePending)
	for _, in := range []*v1alpha1.Instance{x1, z1, w1} {
		sfInstructed(in, sfAgent)
		in.Status.Phase = v1alpha1.InstanceReady
	}
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "")
	a.Annotations[apsShareable] = "true"
	a.Annotations[shKey] = `[` + sfClaim("md-x", "x1", 0, x1.UID) + `,` + sfClaim("md-z", "z1", 0, z1.UID) + `,` + sfClaim("md-w", "w1", 0, w1.UID) + `]`
	z1.Annotations = map[string]string{apsJoined: string(a.UID)}
	w1.Annotations = map[string]string{apsJoined: string(a.UID)}
	f := newSfFix(t, mdx, mdz, mdw, a, x1, z1, w1)
	c := agentapi.Caller{Namespace: rigNS, Allocation: "alloc-a", AllocationUID: string(a.UID), AgentInstanceID: sfAgent}
	sfRegister(t, f, c, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 61440})
	if err := f.pass("md-z", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	// x1 ends cleanly, and its claim leaves the record, as its end makes it.
	got := f.inst("x1")
	et := metav1.NewTime(shT0)
	got.Status.Phase, got.Status.EndReason, got.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
	if err := f.c.Status().Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	st := f.alloc("alloc-a")
	st.Annotations[shKey] = `[` + sfClaim("md-w", "w1", 0, w1.UID) + `]`
	if err := f.c.Update(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	if d := sfDesired(t, f, c); len(d.Instances) != 0 {
		t.Errorf("the desired state lists %d Instances after x1's end, want none: w1 was not held when the device overflowed", len(d.Instances))
	}
	if err := f.pass("md-w", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	if got := f.inst("w1"); got.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
		t.Errorf("w1 ended %q (%s), want ShareDoesNotFit", got.Status.EndReason, got.Status.Phase)
	}
}

// TestTheBackendListsOnlyTheClaimsTheJobHolds (HBEP-259, phase 1, When the job doesn't fit what was claimed): before any
// pass has ended z1, the Backend already lists x1 alone when the registered device, 40,960 MiB, can't hold both claims'
// 48Gi: every claim but the first is not held.
func TestTheBackendListsOnlyTheClaimsTheJobHolds(t *testing.T) {
	o := sfObjects(0, 0)
	sfInstructed(o.x1, sfAgent)
	sfInstructed(o.z1, sfAgent)
	f := o.fix(t)
	sfRegister(t, f, o.caller(sfAgent), true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
	if got := sfListed(sfDesired(t, f, o.caller(sfAgent)), o.names()); strings.Join(got, ",") != "x1@0/24Gi" {
		t.Errorf("the list is %v, want x1@0/24Gi alone: z1's claim doesn't fit the registered device", got)
	}
}

// sfWarmingUp makes z1 verified and qualified, warming up, its verification record a literal one with its shapes, and
// md-z's workload at targetSessions 1024.
func sfWarmingUp(o *sfObjs) *appsv1.ControllerRevision {
	o.mdz.Spec.Workload.TargetSessions = 1024
	st := metav1.NewTime(shT0.Add(-10 * time.Minute))
	o.z1.Status.Phase = v1alpha1.InstanceVerifying
	o.z1.Status.VerificationRecord = "vr-z1"
	for _, typ := range []string{v1alpha1.ConditionVerified, v1alpha1.ConditionQualified} {
		o.z1.Status.Conditions = append(o.z1.Status.Conditions, metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonPassed, LastTransitionTime: st})
	}
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "vr-z1", Namespace: rigNS}, Revision: 1,
		Data: runtime.RawExtension{Raw: []byte(`{"instance":"z1","verdict":"Pass","rehash":{},"shapes":{"contextShort":512,"contextTypical":4096,"contextLongest":32768,"outputTypical":512,"outputLongest":4096}}`)}}
}

// TestAListedInstancesWarmUpAsksAtMostItsShare (HBEP-259, phase 1, The agent: Several Instances, as ruled on PR D2: "each
// listed Instance's warm-up asks at most its share, ceil(1024/n) for n listed Instances, and is judged at it"): z1's
// workload asks 1024 sessions; in a pair its warm-up asks 512, ceil(1024/2), the most the agent accepts for each of two
// listed Instances, so the agent refuses no list and no co-tenant is frozen; x1's 4 are left as they are.
func TestAListedInstancesWarmUpAsksAtMostItsShare(t *testing.T) {
	o := sfObjects(0, 0)
	sfInstructed(o.x1, sfAgent)
	sfInstructed(o.z1, sfAgent)
	vr := sfWarmingUp(o)
	f := o.fix(t, vr)
	sfRegister(t, f, o.caller(sfAgent), true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-SXM4-80GB", MemoryMiB: 81920})
	d := sfDesired(t, f, o.caller(sfAgent))
	got := map[string]int32{}
	for _, i := range d.Instances {
		if i.Checks != nil && i.Checks.WarmUp != nil {
			got[o.names()[i.UID]] = i.Checks.WarmUp.TargetSessions
		}
	}
	if len(d.Instances) != 2 || got["z1"] != 512 {
		t.Errorf("the list has %d Instances, z1's warm-up asks %d sessions; want both listed, z1 at 512 of its 1024", len(d.Instances), got["z1"])
	}
}

// TestAListedInstancesWarmUpIsJudgedAtItsShare: z1's settled warm-up, run at its share, is recorded at 512 sessions, the
// share it ran, not its workload's 1024.
func TestAListedInstancesWarmUpIsJudgedAtItsShare(t *testing.T) {
	var vr *appsv1.ControllerRevision
	c := newCtFix(t, func(o *sfObjs) { vr = sfWarmingUp(o) })
	if err := c.c.Create(context.Background(), vr); err != nil {
		t.Fatal(err)
	}
	round := func(n int32) agentapi.WarmUpRound {
		r := agentapi.WarmUpRound{Round: n}
		for range 4 {
			r.Requests = append(r.Requests, agentapi.RequestTiming{Shape: agentapi.ShapeConcurrent,
				TimeToFirstToken: agentapi.Duration(100 * time.Millisecond), Total: agentapi.Duration(2 * time.Second), OutputTokens: 512})
		}
		return r
	}
	c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, agentapi.InstanceReport{UID: string(c.o.z1.UID),
		Checks: &agentapi.CheckResults{VerificationGeneration: 1, WarmUp: &agentapi.WarmUpResult{Rounds: []agentapi.WarmUpRound{round(1), round(2)}, Done: true}}})
	c.passOf("md-z", nil)
	z1 := c.inst("z1")
	if z1.Status.Throughput == nil || z1.Status.Throughput.TargetSessions != 512 {
		t.Errorf("z1's recorded throughput is %+v; want it at 512 sessions, its share, not its workload's 1024", z1.Status.Throughput)
	}
}

// TestAListedInstancesGateIsKeyedAtItsShare (HBEP-259, phase 1, The agent: Several Instances, as ruled: the warm-up "is
// judged at it"): z1's warm-up ran its share, 512 concurrent requests, and the profile holds one entry for its ID, its
// share 24Gi, its device's co-tenancy 2 and 512 sessions, which its 3.7 ms per output token passes. The gate keys z1 at
// 512 sessions and passes it; keyed at its workload's 1024 it would find the round's shape differ and only record.
func TestAListedInstancesGateIsKeyedAtItsShare(t *testing.T) {
	var vr *appsv1.ControllerRevision
	c := newCtFix(t, func(o *sfObjs) {
		vr = sfWarmingUp(o)
		o.z1.Spec.DeploymentID = ctID
		o.z1.Spec.Launch.MaxNumSeqs = 16
	})
	if err := c.c.Create(context.Background(), vr); err != nil {
		t.Fatal(err)
	}
	round := func(n int32) agentapi.WarmUpRound {
		r := agentapi.WarmUpRound{Round: n}
		for range 512 {
			r.Requests = append(r.Requests, agentapi.RequestTiming{Shape: agentapi.ShapeConcurrent,
				TimeToFirstToken: agentapi.Duration(100 * time.Millisecond), Total: agentapi.Duration(2 * time.Second), OutputTokens: 512})
		}
		return r
	}
	c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, agentapi.InstanceReport{UID: string(c.o.z1.UID),
		Checks: &agentapi.CheckResults{VerificationGeneration: 1, WarmUp: &agentapi.WarmUpResult{Rounds: []agentapi.WarmUpRound{round(1), round(2)}, Done: true}}})
	share, coTenancy := v1alpha1.ShareQuantity("24Gi"), int32(2)
	pv := ctPV(2)
	pv.profile = gateProfile(gateFixtureEntry(v1alpha1.ReferenceKey{DeploymentID: ctID[:12], CapacityFlags: gateFlags("max-num-seqs", "16"),
		Sessions: 512, ContextTokens: 4096, OutputTokens: 512, Share: &share, CoTenancy: &coTenancy}))
	c.passOf("md-z", pv)
	if g := c.inst("z1").Status.Gate; g == nil || g.Verdict != v1alpha1.GatePassed {
		t.Errorf("z1's gate is %+v; want Passed against the entry of 512 sessions, the share its warm-up ran", g)
	}
}
