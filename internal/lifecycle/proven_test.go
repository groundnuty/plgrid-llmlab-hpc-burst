package lifecycle

// A proven ID's one retry (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers; Test plan, "A proven ID's
// one retry"). proven.go.

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// provenFlip is an engine whose qualification passes until fail is set, and then fails its health check, whatever
// Allocation it runs on (a warm one included).
type provenFlip struct{ fail atomic.Bool }

func (f *provenFlip) engine() afake.Engine {
	return afake.Engine{Qualify: func(i agentapi.DesiredInstance, r agentapi.QualifyRequest) agentapi.QualifyResult {
		if f.fail.Load() {
			return holdFailingQualify().Qualify(i, r)
		}
		return afake.DefaultQualify(i, r)
	}}
}

func provenOf(rg *rig) []v1alpha1.ProvenID { return rg.md("md").Status.ProvenIDs }

func setInstances(rg *rig, n int32) {
	rg.t.Helper()
	md := rg.md("md")
	md.Spec.Instances = n
	if err := rg.c.Update(rg.ctx, md); err != nil {
		rg.t.Fatal(err)
	}
}

// endedNames lists the deployment's ended Instances in creation order.
func endedNames(rg *rig) []string {
	var out []string
	for _, in := range rg.instances("md") {
		if ended(&in) {
			out = append(out, in.Name)
		}
	}
	return out
}

// provenReady makes md (one Instance, no extra) and runs until an Instance is ready and its ID's entry is written. It
// returns the rig, the flip and that Instance.
func provenReady(t *testing.T, opts ...rigOption) (*rig, *provenFlip, v1alpha1.Instance) {
	t.Helper()
	f := &provenFlip{}
	rg := newRig(t, opts...)
	rg.engine = func(string) afake.Engine { return f.engine() }
	md := mdSpec("md")
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	var ready v1alpha1.Instance
	startUntil(rg, "md", 2*time.Hour, "an Instance ready and its ID proven", func() bool {
		for _, in := range rg.instances("md") {
			if in.Status.Phase == v1alpha1.InstanceReady {
				ready = in
			}
		}
		return ready.Name != "" && len(provenOf(rg)) == 1
	})
	e := provenOf(rg)[0]
	if e.Instance != ready.Name || e.ID != ready.Spec.DeploymentID || ready.Status.ReadyTime == nil || !e.ReadyTime.Equal(ready.Status.ReadyTime) || e.Retry != nil {
		t.Fatalf("the proof is %+v; want Instance %s, its ID, its ready time %v, no mark", e, ready.Name, ready.Status.ReadyTime)
	}
	return rg, f, ready
}

// drainAll scales md to 0 and runs until no Instance is live: the predecessor drained, with nothing ready after it.
func drainAll(rg *rig) {
	rg.t.Helper()
	setInstances(rg, 0)
	startUntil(rg, "md", 2*time.Hour, "every Instance ended", func() bool {
		for _, in := range rg.instances("md") {
			if !ended(&in) {
				return false
			}
		}
		return true
	})
}

// A proven ID, its predecessor drained and gone (the proof outlives the Instance and a controller restart): the first
// failed first start holds nothing and writes the mark, the second consecutive one holds. A lift by the operator then
// leaves the retry spent: the next failure holds again.
func TestProvenIDFirstFailureRetriesAndTheSecondHolds(t *testing.T) {
	rg, f, first := provenReady(t)
	drainAll(rg)
	// The ended Instance is deleted (its drain finalizer went with its end).
	for _, in := range rg.instances("md") {
		if err := rg.c.Delete(rg.ctx, &in); err != nil {
			t.Fatal(err)
		}
	}
	startUntil(rg, "md", 10*time.Minute, "the ended Instance gone", func() bool { return len(rg.instances("md")) == 0 })
	rg.restartController()
	if p := provenOf(rg); len(p) != 1 || p[0].Instance != first.Name {
		t.Fatalf("after the Instance's deletion and a restart the proof is %+v", p)
	}

	f.fail.Store(true)
	setInstances(rg, 1)
	startUntil(rg, "md", 2*time.Hour, "a failed first start", func() bool { return len(endedNames(rg)) >= 1 })
	i1 := endedNames(rg)[0]
	if got := rg.instance(i1).Status.EndReason; got != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("%s ended %q, want QualificationFailed", i1, got)
	}
	if n := len(holdRecords(rg)); n != 0 {
		t.Fatalf("%d hold records after the proven ID's first failed first start, want 0: it is the one retry", n)
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.Instance != i1 || r.InstanceUID != rg.instance(i1).UID || r.Reason != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("the mark is %+v, want %s's QualificationFailed", r, i1)
	}
	rg.restartController() // the mark is read from status

	startUntil(rg, "md", 2*time.Hour, "a second failed first start", func() bool { return len(endedNames(rg)) >= 2 })
	i2 := endedNames(rg)[1]
	recs := holdRecords(rg)
	if len(recs) != 1 || recs[0].Name != v1alpha1.CrashLoopHoldRecordPrefix+string(rg.instance(i2).UID) {
		t.Fatalf("hold records %d, want the one of %s, the second consecutive failed first start", len(recs), i2)
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.Instance != i1 {
		t.Errorf("the mark is %+v, want still %s's", r, i1)
	}

	// The operator lifts the hold: the retry stays spent, so the next failed first start holds again.
	md := rg.md("md")
	if md.Annotations == nil {
		md.Annotations = map[string]string{}
	}
	md.Annotations[holdLiftAnnotation] = recs[0].Name
	if err := rg.c.Update(rg.ctx, md); err != nil {
		t.Fatal(err)
	}
	startUntil(rg, "md", 2*time.Hour, "a third failed first start after the lift", func() bool { return len(endedNames(rg)) >= 3 })
	if n := len(holdRecords(rg)); n != 2 {
		t.Errorf("%d hold records after a lift and a third failure, want 2: a lift leaves the retry spent", n)
	}
}

// A ready of the ID between two failed first starts removes the mark, so the next failure is a retry again.
func TestProvenIDAReadyBetweenFailuresRemovesTheMark(t *testing.T) {
	rg, f, _ := provenReady(t)
	drainAll(rg)
	f.fail.Store(true)
	setInstances(rg, 1)
	startUntil(rg, "md", 2*time.Hour, "a failed first start", func() bool { return len(endedNames(rg)) >= 2 })
	if provenOf(rg)[0].Retry == nil {
		t.Fatal("no mark after the proven ID's first failed first start")
	}
	f.fail.Store(false)
	startUntil(rg, "md", 2*time.Hour, "an Instance of the ID ready again", func() bool {
		for _, in := range rg.instances("md") {
			if in.Status.Phase == v1alpha1.InstanceReady {
				return true
			}
		}
		return false
	})
	if r := provenOf(rg)[0].Retry; r != nil {
		t.Errorf("the mark %+v stays after an Instance of the ID became ready", r)
	}
	if n := len(holdRecords(rg)); n != 0 {
		t.Errorf("%d hold records, want 0", n)
	}
}

// provenTwo makes md with two Instances of one ID that a slow engine keeps starting, with that ID's entry written, and
// returns the rig and a pass of it.
func provenTwo(t *testing.T, opts ...rigOption) (*rig, *pass) {
	t.Helper()
	rg := newRig(t, opts...)
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.Instances = 2
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "two Instances started", func() bool {
		started := 0
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				started++
			}
		}
		return len(rg.instances("md")) == 2 && started == 2
	})
	p := rg.passOf("md")
	in := p.insts[0]
	class, ok := p.holdClassOf(in)
	if !ok {
		t.Fatal("no class for the Instance")
	}
	m := rg.md("md")
	m.Status.ProvenIDs = []v1alpha1.ProvenID{{AcceleratorClass: class, ID: in.Spec.DeploymentID, Instance: "md-earlier",
		ReadyTime: metav1.NewTime(rigStart), LastCurrentTime: metav1.NewTime(rigStart)}}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	return rg, rg.passOf("md")
}

func passAlloc(p *pass, in *v1alpha1.Instance) *v1alpha1.Allocation {
	return p.allocs[in.Spec.AllocationRef.Name]
}

// Two Instances of a proven ID failing their first starts in one pass: the first writes the mark, and the second, which
// finds it in the pass's own view, holds.
func TestProvenIDTwoFailuresInOnePassTheSecondHolds(t *testing.T) {
	rg, p := provenTwo(t)
	i1, i2 := p.insts[0], p.insts[1]
	for _, in := range []*v1alpha1.Instance{i1, i2} {
		if err := p.failNoted(in, passAlloc(p, in), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
			t.Fatal(err)
		}
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.InstanceUID != i1.UID {
		t.Fatalf("the mark is %+v, want %s's", r, i1.Name)
	}
	recs := holdRecords(rg)
	if len(recs) != 1 || recs[0].Name != v1alpha1.CrashLoopHoldRecordPrefix+string(i2.UID) {
		t.Fatalf("%d hold records, want the second Instance's", len(recs))
	}
}

// A mark whose Instance a later pass ends otherwise (TunnelNotConnected) is dropped before that end; a failed first
// start that came while that end was unwritten waited, placing nothing, and is then the retry.
func TestProvenIDAMarkDroppedByAnotherEndAndAWaitingFailure(t *testing.T) {
	rg, p := provenTwo(t)
	i1, i2 := p.insts[0], p.insts[1]
	m := rg.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: i1.Name, InstanceUID: i1.UID, Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	i1, i2 = p.insts[0], p.insts[1]
	// i2 fails while the mark names i1, which has not ended: it waits, and nothing is placed on the ID.
	if err := p.failNoted(i2, passAlloc(p, i2), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if ended(rg.instance(i2.Name)) || len(holdRecords(rg)) != 0 {
		t.Fatalf("the waiting failure ended %v, hold records %d; want it waiting, no hold", ended(rg.instance(i2.Name)), len(holdRecords(rg)))
	}
	class, _ := p.holdClassOf(i2)
	if cid := p.ids[class]; cid == nil || cid.held == "" || !strings.Contains(cid.held, "waits for the end of Instance "+i1.Name) {
		t.Fatalf("the class is not held while the failure waits: %+v", cid)
	}
	// Step 10 shows the wait: Progressing false, reason RetryPending, naming the marked Instance.
	if err := p.writeStatus(); err != nil {
		t.Fatal(err)
	}
	if c := apimeta.FindStatusCondition(rg.md("md").Status.Conditions, v1alpha1.ConditionProgressing); c == nil ||
		c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonRetryPending || !strings.Contains(c.Message, "the end of Instance "+i1.Name) {
		t.Fatalf("Progressing while the retry waits is %+v; want False, RetryPending, naming %s", c, i1.Name)
	}
	// i1 ends otherwise: its mark is dropped before the end.
	if err := p.fail(i1, passAlloc(p, i1), v1alpha1.ReasonTunnelNotConnected, "the tunnel never connected"); err != nil {
		t.Fatal(err)
	}
	if r := provenOf(rg)[0].Retry; r != nil {
		t.Fatalf("the mark %+v stays after its Instance ended TunnelNotConnected", r)
	}
	// The next pass judges i2 against a settled mark: it is the retry.
	p = rg.passOf("md")
	in := p.instanceByUID(i2.UID)
	if err := p.failNoted(in, passAlloc(p, in), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.InstanceUID != i2.UID || !ended(rg.instance(i2.Name)) || len(holdRecords(rg)) != 0 {
		t.Fatalf("mark %+v, ended %v, holds %d; want i2's mark, ended, no hold", r, ended(rg.instance(i2.Name)), len(holdRecords(rg)))
	}
}

// statusFault fails or strips the ModelDeployment status writes that match, while armed.
type statusFault struct {
	armed atomic.Bool
	strip atomic.Bool // strip ProvenIDs from the write instead of failing it
	match func(old, next *v1alpha1.ModelDeployment) bool
}

func (f *statusFault) funcs() interceptor.Funcs {
	return interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, o ...client.SubResourceUpdateOption) error {
		if next, ok := obj.(*v1alpha1.ModelDeployment); ok && sub == "status" && f.armed.Load() {
			var old v1alpha1.ModelDeployment
			if err := c.Get(ctx, client.ObjectKeyFromObject(next), &old); err == nil && f.match(&old, next) {
				if f.strip.Load() {
					next.Status.ProvenIDs = old.Status.ProvenIDs
				} else {
					return errFault
				}
			}
		}
		return c.SubResource(sub).Update(ctx, obj, o...)
	}}
}

type faultErr struct{}

func (faultErr) Error() string { return "injected status write failure" }

var errFault = faultErr{}

func retries(md *v1alpha1.ModelDeployment) int {
	n := 0
	for _, e := range md.Status.ProvenIDs {
		if e.Retry != nil {
			n++
		}
	}
	return n
}

// A failed mark write ends nothing in that pass, and the next pass writes the mark and ends the Instance. A failed drop
// write ends nothing either, and the next pass drops it before the end.
func TestProvenIDFailedMarkAndDropWritesEndNothing(t *testing.T) {
	f := &statusFault{}
	rg, p := provenTwo(t, withInterceptors(f.funcs()))
	i1 := p.insts[0]
	f.match = func(old, next *v1alpha1.ModelDeployment) bool { return retries(next) > retries(old) }
	f.armed.Store(true)
	if err := p.failNoted(i1, passAlloc(p, i1), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err == nil {
		t.Fatal("the failed mark write returned no error")
	}
	if ended(rg.instance(i1.Name)) || provenOf(rg)[0].Retry != nil || len(holdRecords(rg)) != 0 {
		t.Fatalf("after a failed mark write: ended %v, mark %+v, holds %d; want nothing done", ended(rg.instance(i1.Name)), provenOf(rg)[0].Retry, len(holdRecords(rg)))
	}
	f.armed.Store(false)
	p = rg.passOf("md")
	in := p.instanceByUID(i1.UID)
	if err := p.failNoted(in, passAlloc(p, in), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if !ended(rg.instance(i1.Name)) || provenOf(rg)[0].Retry == nil {
		t.Fatalf("the next pass: ended %v, mark %+v; want both", ended(rg.instance(i1.Name)), provenOf(rg)[0].Retry)
	}

	// i2 named by a mark (seeded), then ended otherwise while the drop fails.
	p = rg.passOf("md")
	i2 := p.insts[1]
	m := rg.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: i2.Name, InstanceUID: i2.UID, Reason: v1alpha1.ReasonStartTimeout, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	f.match = func(old, next *v1alpha1.ModelDeployment) bool { return retries(next) < retries(old) }
	f.armed.Store(true)
	p = rg.passOf("md")
	in = p.instanceByUID(i2.UID)
	if err := p.fail(in, passAlloc(p, in), v1alpha1.ReasonTunnelNotConnected, "the tunnel never connected"); err == nil {
		t.Fatal("the failed drop write returned no error")
	}
	if ended(rg.instance(i2.Name)) || provenOf(rg)[0].Retry == nil {
		t.Fatalf("after a failed drop write: ended %v, mark %+v; want neither changed", ended(rg.instance(i2.Name)), provenOf(rg)[0].Retry)
	}
	f.armed.Store(false)
	p = rg.passOf("md")
	in = p.instanceByUID(i2.UID)
	if err := p.fail(in, passAlloc(p, in), v1alpha1.ReasonTunnelNotConnected, "the tunnel never connected"); err != nil {
		t.Fatal(err)
	}
	if !ended(rg.instance(i2.Name)) || provenOf(rg)[0].Retry != nil {
		t.Fatalf("the next pass: ended %v, mark %+v; want ended, dropped", ended(rg.instance(i2.Name)), provenOf(rg)[0].Retry)
	}
}

// A proof write that is lost is made by the next pass (level-triggered), and one that fails fails the pass.
func TestProvenIDALostOrFailedProofWriteIsMadeByTheNextPass(t *testing.T) {
	f := &statusFault{}
	f.match = func(old, next *v1alpha1.ModelDeployment) bool {
		return len(next.Status.ProvenIDs) > len(old.Status.ProvenIDs)
	}
	rg := newRig(t, withInterceptors(f.funcs()))
	md := mdSpec("md")
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	f.strip.Store(true)
	f.armed.Store(true)
	startUntil(rg, "md", 2*time.Hour, "an Instance ready", func() bool {
		for _, in := range rg.instances("md") {
			if in.Status.Phase == v1alpha1.InstanceReady {
				return true
			}
		}
		return false
	})
	rg.Step()
	if n := len(provenOf(rg)); n != 0 {
		t.Fatalf("%d entries with every proof write lost, want 0", n)
	}
	f.strip.Store(false) // now the write fails instead
	_, err := rg.r.Reconcile(rg.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md"}})
	if err == nil || !strings.Contains(err.Error(), "write the proven IDs") {
		t.Fatalf("a failed proof write: %v; want the pass to fail on it", err)
	}
	f.armed.Store(false)
	rg.Step()
	if p := provenOf(rg); len(p) != 1 || p[0].Retry != nil {
		t.Fatalf("the next pass's proof: %+v", p)
	}
}

// The bound, as pure functions on the list: after A, B, back to A and on to C, all in one second, A is the previous
// one; after a rollout from A to a B that never became ready, and on to C, A is still the previous one; the proof is
// never rewritten.
func TestProvenIDsBoundKeepsTheCurrentAndThePrevious(t *testing.T) {
	c := v1alpha1.AcceleratorClass{GPUModel: "g", CPUArch: "x"}
	other := v1alpha1.AcceleratorClass{GPUModel: "h", CPUArch: "x"}
	id := func(s string) v1alpha1.FullDeploymentID { return v1alpha1.FullDeploymentID(strings.Repeat(s, 64)) }
	A, B, C := id("a"), id("b"), id("c")
	now := time.Date(2026, 12, 29, 4, 0, 0, 0, time.UTC)
	ids := func(list []v1alpha1.ProvenID) string {
		var s []string
		for _, e := range list {
			if e.AcceleratorClass == c {
				s = append(s, string(e.ID[:1]))
			}
		}
		return strings.Join(s, "")
	}
	// A, B, back to A, on to C, in one second.
	var list []v1alpha1.ProvenID
	list, _ = addProven(list, other, A, "x-0", now, now) // another class's entry is never touched
	list, _ = addProven(list, c, A, "a-0", now, now)
	list, _ = addProven(list, c, B, "b-0", now, now)
	if !moveCurrent(list, c, A, now) {
		t.Fatal("a rollback to A did not move its lastCurrentTime")
	}
	list, _ = addProven(list, c, C, "c-0", now, now)
	if got := ids(list); got != "ac" {
		t.Errorf("after A, B, A, C in one second the class keeps %q, want ac", got)
	}
	if provenIndex(list, other, A) < 0 {
		t.Error("another class's entry was removed")
	}
	for i := range list {
		for j := range list {
			if i != j && list[i].AcceleratorClass == list[j].AcceleratorClass && list[i].LastCurrentTime.Equal(&list[j].LastCurrentTime) {
				t.Errorf("two entries of a class share lastCurrentTime %v", list[i].LastCurrentTime)
			}
		}
	}
	// A rollout from A to a B that never became ready (no entry), on to C: A is still the previous one.
	list = nil
	list, _ = addProven(list, c, A, "a-0", now, now)
	moveCurrent(list, c, B, now) // B has no entry: nothing
	list, _ = addProven(list, c, C, "c-0", now, now)
	if got := ids(list); got != "ac" {
		t.Errorf("after A, unready B, C the class keeps %q, want ac", got)
	}
	// The proof is never rewritten.
	list, changed := addProven(list, c, A, "a-1", now.Add(time.Hour), now.Add(time.Hour))
	if changed || list[provenIndex(list, c, A)].Instance != "a-0" {
		t.Errorf("the proof was rewritten: %+v", list[provenIndex(list, c, A)])
	}
}

// A pass cut short after the mark and before the end: the next pass finds the mark naming the failing Instance itself,
// the same retry, and ends it without a hold.
func TestProvenIDAMarkNamingTheInstanceIsTheSameRetry(t *testing.T) {
	rg, p := provenTwo(t)
	i1 := p.insts[0]
	m := rg.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: i1.Name, InstanceUID: i1.UID, Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	in := p.instanceByUID(i1.UID)
	if err := p.failNoted(in, passAlloc(p, in), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	if !ended(rg.instance(i1.Name)) || len(holdRecords(rg)) != 0 {
		t.Fatalf("ended %v, hold records %d; want ended and no hold: it is the same retry", ended(rg.instance(i1.Name)), len(holdRecords(rg)))
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.InstanceUID != i1.UID {
		t.Errorf("the mark is %+v, want still %s's", r, i1.Name)
	}
}

// holdRecordsOf counts the hold records of the ModelDeployment name.
func holdRecordsOf(rg *rig, name string) int {
	rg.t.Helper()
	var list appsv1.ControllerRevisionList
	if err := rg.c.List(rg.ctx, &list, client.InNamespace(rigNS), client.MatchingLabels{
		v1alpha1.LabelRecord:          holdRecordKind,
		v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(name),
	}); err != nil {
		rg.t.Fatal(err)
	}
	return len(list.Items)
}

// Two ModelDeployments with one serving spec, so one deployment ID, one ready and one failing, share no proof: the
// failing one holds at its first failed start (status is per deployment; the identity record would have shared it).
func TestProvenIDTwoDeploymentsOfOneSpecShareNoProof(t *testing.T) {
	rg := newRig(t)
	rg.engine = func(string) afake.Engine {
		return afake.Engine{Qualify: func(i agentapi.DesiredInstance, r agentapi.QualifyRequest) agentapi.QualifyResult {
			if strings.HasPrefix(i.Name, "pb-") {
				return holdFailingQualify().Qualify(i, r)
			}
			return afake.DefaultQualify(i, r)
		}}
	}
	// pa first, until its ID is proven; only then pb, whose first start fails: a proof pb could see exists when it fails.
	mk := func(name string) {
		md := mdSpec(name)
		md.Spec.OverAllocation = ptrTo(int32(0))
		rg.create(md)
	}
	mk("pa")
	startUntil(rg, "pa", 2*time.Hour, "pa proven", func() bool { return len(rg.md("pa").Status.ProvenIDs) == 1 })
	mk("pb")
	startUntil(rg, "pb", 2*time.Hour, "pb's first start failed", func() bool {
		for _, in := range rg.instances("pb") {
			if in.Status.Phase == v1alpha1.InstanceEnded {
				return true
			}
		}
		return false
	})
	a, b := rg.instances("pa"), rg.instances("pb")
	if len(a) == 0 || len(b) == 0 || a[0].Spec.DeploymentID != b[0].Spec.DeploymentID {
		t.Fatal("the two deployments do not run one deployment ID: the row proves nothing")
	}
	if n := len(rg.md("pb").Status.ProvenIDs); n != 0 {
		t.Errorf("pb has %d proven IDs, want none: pa's ready proves nothing for pb", n)
	}
	if n := holdRecordsOf(rg, "pb"); n != 1 {
		t.Errorf("pb has %d hold records after its first failed start, want 1", n)
	}
}

// slowOne makes md with one Instance that a slow engine keeps starting, and returns the rig.
func slowOne(t *testing.T) *rig {
	t.Helper()
	rg := newRig(t)
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "an Instance started", func() bool {
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				return len(rg.instances("md")) == 1
			}
		}
		return false
	})
	return rg
}

// An Instance that becomes ready in step 6 and drains in step 7, so no later pass sees it ready: the step-6
// observation writes its ID's proof and removes the ID's mark in the pass's own view, and the pass's next status write
// persists them.
func TestProvenIDReadyInStepSixIsKeptWhenItDrainsInStepSeven(t *testing.T) {
	rg := slowOne(t)
	p := rg.passOf("md")
	i0 := p.insts[0]
	if err := p.becomeReady(i0, passAlloc(p, i0)); err != nil {
		t.Fatal(err)
	}
	if err := p.startDrain(i0); err != nil {
		t.Fatal(err)
	}
	if err := p.updateMDStatus(p.md.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if got := provenOf(rg); len(got) != 1 || got[0].Instance != i0.Name || got[0].ID != i0.Spec.DeploymentID {
		t.Fatalf("the proof is %+v; want %s's, written by the step-6 observation", got, i0.Name)
	}

	// A mark on an entry whose Instance becomes ready in step 6 and drains in step 7 is removed the same way.
	rg2, p2 := provenTwo(t)
	m := rg2.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: "md-gone", InstanceUID: types.UID("gone"), Reason: v1alpha1.ReasonStartTimeout, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg2.c.Status().Update(rg2.ctx, m); err != nil {
		t.Fatal(err)
	}
	p2 = rg2.passOf("md")
	in := p2.insts[0]
	if err := p2.becomeReady(in, passAlloc(p2, in)); err != nil {
		t.Fatal(err)
	}
	if err := p2.startDrain(in); err != nil {
		t.Fatal(err)
	}
	if err := p2.updateMDStatus(p2.md.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if r := provenOf(rg2)[0].Retry; r != nil {
		t.Errorf("the mark %+v stays although an Instance of the ID became ready in step 6", r)
	}
}

// During a rollout (the current ID changed while the old ID's Instance runs): an Instance of the old ID that first
// becomes ready after its ID stopped being current gets no entry; and an entry of the old ID whose Instance is ready
// loses its mark at the next pass's observations, though the old ID is not current.
func TestProvenIDAnOldIDsInstanceDuringARollout(t *testing.T) {
	rg := slowOne(t)
	old := rg.instances("md")[0].Spec.DeploymentID
	rg.mutateMD("md", func(md *v1alpha1.ModelDeployment) {
		// A serving flag, a deployment-ID input, that the engine double's verification accepts (identity_test.go).
		md.Spec.Source.Served.Flags = append(md.Spec.Source.Served.Flags, v1alpha1.EngineFlag{Name: "dtype", Value: "bfloat16"})
	})
	p := rg.passOf("md")
	i0 := p.insts[0]
	class, _ := p.holdClassOf(i0)
	if cid := p.ids[class]; cid == nil || cid.id == "" || cid.id == old {
		t.Fatalf("the current ID did not change: %+v", cid)
	}
	if err := p.becomeReady(i0, passAlloc(p, i0)); err != nil {
		t.Fatal(err)
	}
	if err := p.updateMDStatus(p.md.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	// No entry at all: not the old ID's, and not the current ID's, which an Instance of another ID cannot prove.
	if got := provenOf(rg); len(got) != 0 {
		t.Fatalf("entries %+v after an old ID's Instance first became ready, after its ID stopped being current; want none", got)
	}

	// The old ID's entry (seeded) with a mark, while its Instance is already ready: the next pass's observations remove it.
	m := rg.md("md")
	m.Status.ProvenIDs = append(m.Status.ProvenIDs, v1alpha1.ProvenID{AcceleratorClass: class, ID: old, Instance: "md-earlier",
		ReadyTime: metav1.NewTime(rigStart), LastCurrentTime: metav1.NewTime(rigStart),
		Retry: &v1alpha1.ProvenRetry{Instance: "md-gone", InstanceUID: types.UID("gone"), Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: metav1.NewTime(rigStart)}})
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	if err := p.reconcileProofs(); err != nil {
		t.Fatal(err)
	}
	got := provenOf(rg)
	if i := provenIndex(got, class, old); i < 0 || got[i].Retry != nil {
		t.Errorf("the old ID's entry is %+v; want it kept with its mark removed: an Instance of it is ready", got)
	}
}

// A failed proof write when an Instance that became ready leaves ready by a drain stops the drain: the Instance stays
// ready for the next pass to observe, and the next drain writes the proof first.
func TestProvenIDAFailedProofWriteAtADrainLeavesTheInstanceReady(t *testing.T) {
	f := &statusFault{}
	f.match = func(old, next *v1alpha1.ModelDeployment) bool {
		return len(next.Status.ProvenIDs) > len(old.Status.ProvenIDs)
	}
	rg := newRig(t, withInterceptors(f.funcs()))
	rg.engine = func(string) afake.Engine { return afake.Engine{StartDelay: 6 * time.Hour} }
	md := mdSpec("md")
	md.Spec.OverAllocation = ptrTo(int32(0))
	rg.create(md)
	startUntil(rg, "md", 5*time.Minute, "an Instance started", func() bool {
		for _, a := range rg.allocations("md") {
			if a.Status.AtProvider.StartTime != nil {
				return len(rg.instances("md")) == 1
			}
		}
		return false
	})
	p := rg.passOf("md")
	i0 := p.insts[0]
	if err := p.becomeReady(i0, passAlloc(p, i0)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	if err := p.startDrain(i0); err == nil {
		t.Fatal("the drain went on although the proof write failed")
	}
	if got := rg.instance(i0.Name); got.Status.Phase != v1alpha1.InstanceReady || len(provenOf(rg)) != 0 {
		t.Fatalf("after a failed proof write the Instance is %s with entries %+v; want it still ready, nothing written", got.Status.Phase, provenOf(rg))
	}
	f.armed.Store(false)
	p = rg.passOf("md")
	in := p.instanceByUID(i0.UID)
	if err := p.startDrain(in); err != nil {
		t.Fatal(err)
	}
	if got := provenOf(rg); len(got) != 1 || got[0].Instance != i0.Name || rg.instance(i0.Name).Status.Phase != v1alpha1.InstanceDraining {
		t.Fatalf("the next drain: entries %+v, phase %s; want the proof written, then draining", got, rg.instance(i0.Name).Status.Phase)
	}
}

// A failed first start waiting on a proven ID's retry is judged again from what is stored (its failed check's
// condition), without its agent's report: the wait holds placement and shows RetryPending, and once the marked Instance
// has ended otherwise it is the retry.
func TestProvenIDAWaitingFailureIsJudgedFromWhatIsStored(t *testing.T) {
	rg, p := provenTwo(t)
	i1, i2 := p.insts[0], p.insts[1]
	m := rg.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: i1.Name, InstanceUID: i1.UID, Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	// i2's failed check is recorded, as failCheckWith writes it before the end it then waited on.
	if err := p.setStatus(i2, func(s *v1alpha1.InstanceStatus) {
		cond(&s.Conditions, v1alpha1.ConditionQualified, metav1.ConditionFalse, v1alpha1.ReasonFailed, "the health check failed", i2.Generation, metav1.NewTime(rigStart))
	}); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	in2 := p.instanceByUID(i2.UID)
	if acted, err := p.resumeCheckFailure(in2, passAlloc(p, in2)); !acted || err != nil {
		t.Fatalf("the recorded failure was not judged: acted %v, %v", acted, err)
	}
	class, _ := p.holdClassOf(in2)
	if cid := p.ids[class]; ended(rg.instance(i2.Name)) || cid == nil || cid.held == "" || !cid.retryWait || !strings.Contains(p.retryWaitMsg(), "the end of Instance "+i1.Name) {
		t.Fatalf("the waiting failure: ended %v, class %+v, wait %q; want it waiting, the class held by the wait", ended(rg.instance(i2.Name)), cid, p.retryWaitMsg())
	}
	// A missing primary blocked by the wait raises no ProviderUnavailable: the wait is said by RetryPending.
	unavailable := func() bool {
		for _, d := range p.degraded {
			if d.reason == v1alpha1.ReasonProviderUnavailable {
				return true
			}
		}
		return false
	}
	p.noProvider()
	if unavailable() {
		t.Error("ProviderUnavailable raised while a failed first start waits on a proven ID's retry")
	}
	p.ids[class].held, p.ids[class].retryWait, p.degraded = "", false, nil
	p.noProvider()
	if !unavailable() {
		t.Fatal("without the wait noProvider raises nothing either: the row proves nothing")
	}
	// i1 ends otherwise (its mark dropped); the next pass judges i2 from what is stored: it is the retry.
	p = rg.passOf("md")
	in1 := p.instanceByUID(i1.UID)
	if err := p.fail(in1, passAlloc(p, in1), v1alpha1.ReasonTunnelNotConnected, "the tunnel never connected"); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	in2 = p.instanceByUID(i2.UID)
	if acted, err := p.resumeCheckFailure(in2, passAlloc(p, in2)); !acted || err != nil {
		t.Fatalf("the recorded failure was not judged: acted %v, %v", acted, err)
	}
	if r := provenOf(rg)[0].Retry; r == nil || r.InstanceUID != i2.UID || !ended(rg.instance(i2.Name)) || len(holdRecords(rg)) != 0 {
		t.Fatalf("mark %+v, ended %v, holds %d; want i2's retry, ended, no hold", r, ended(rg.instance(i2.Name)), len(holdRecords(rg)))
	}
}

// A hold written in a pass whose class a retry wait already blocks replaces the wait: Degraded is CrashLoopHeld, and
// RetryPending names nothing.
func TestProvenIDAHoldReplacesAWait(t *testing.T) {
	rg, p := provenTwo(t)
	i1 := p.insts[0]
	m := rg.md("md")
	m.Status.ProvenIDs[0].Retry = &v1alpha1.ProvenRetry{Instance: "md-gone", InstanceUID: types.UID("gone"), Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: metav1.NewTime(rigStart)}
	if err := rg.c.Status().Update(rg.ctx, m); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	in := p.instanceByUID(i1.UID)
	class, _ := p.holdClassOf(in)
	p.ids[class].held, p.ids[class].retryWait = "a wait found earlier in the pass", true
	if err := p.failNoted(in, passAlloc(p, in), v1alpha1.ReasonQualificationFailed, "the health check failed", "the Instance's health check failed"); err != nil {
		t.Fatal(err)
	}
	held := false
	for _, d := range p.degraded {
		if d.reason == v1alpha1.ReasonCrashLoopHeld {
			held = true
		}
	}
	if len(holdRecords(rg)) != 1 || p.ids[class].retryWait || !held || p.retryWaitMsg() != "" {
		t.Fatalf("records %d, retryWait %v, CrashLoopHeld %v, wait %q; want the hold to replace the wait", len(holdRecords(rg)), p.ids[class].retryWait, held, p.retryWaitMsg())
	}
}

// A stale Instance (a re-created deployment's old one) or one being deleted proves nothing when it leaves ready.
func TestProvenIDAStaleInstanceProvesNothingWhenItLeavesReady(t *testing.T) {
	rg := slowOne(t)
	p := rg.passOf("md")
	i0 := p.insts[0]
	if err := p.becomeReady(i0, passAlloc(p, i0)); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md") // the step-6 view of the pass above was never written
	in := p.instanceByUID(i0.UID)
	p.stale = map[types.UID]bool{in.UID: true}
	if err := p.persistReady(in); err != nil {
		t.Fatal(err)
	}
	if got := provenOf(rg); len(got) != 0 {
		t.Fatalf("a stale Instance wrote %+v", got)
	}
	p.stale = nil
	if err := p.persistReady(in); err != nil {
		t.Fatal(err)
	}
	if got := provenOf(rg); len(got) != 1 {
		t.Fatalf("the same Instance, not stale, wrote %+v; want its proof: the row proves nothing", got)
	}
}

// An Instance whose crash-loop hold decided its end, which a pass cut short left ready, is not counted as ready: it
// proves nothing and lifts nothing.
func TestProvenIDADecidedEndDoesNotCountAsReady(t *testing.T) {
	rg := slowOne(t)
	p := rg.passOf("md")
	i0 := p.insts[0]
	if err := p.becomeReady(i0, passAlloc(p, i0)); err != nil {
		t.Fatal(err)
	}
	p = rg.passOf("md")
	in := p.instanceByUID(i0.UID)
	if p.readyInstanceOf(in.Spec.DeploymentID) == nil || !p.readyOfID(in.Spec.DeploymentID) {
		t.Fatal("the ready Instance is not counted as ready: the row proves nothing")
	}
	p.holdEnds = map[types.UID]string{in.UID: v1alpha1.ReasonRestartLoop}
	if p.readyInstanceOf(in.Spec.DeploymentID) != nil || p.readyOfID(in.Spec.DeploymentID) {
		t.Error("an Instance whose end a hold decided counts as ready")
	}
}
