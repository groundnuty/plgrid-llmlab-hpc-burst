package lifecycle

// Every deployment on an Allocation, and the release rules of a shared one (HBEP-259, phase 1; PR C). Nothing in this
// build writes a claim, so each row seeds the share record itself, as JSON written here with every field, under the
// annotation's literal key: never through the codec or the index under test. The release table runs every row with no
// record, with a record of one live Instance, and with a record of two deployments' live Instances on one Allocation;
// the first two must decide exactly as before the record existed.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// shKey is the share record's annotation key, spelled out (HBEP-259, phase 1, The share record); shEndedAlone the mark of
// an Instance that failed on a shared Allocation while a co-tenant lived.
const (
	shKey        = "hpcburst.groundnuty.github.io/shares"
	shEndedAlone = "hpcburst.groundnuty.github.io/ended-alone"
)

var shT0 = time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)

// shEntry is one claim of a share record as its JSON: every field, the quantities as strings.
func shEntry(md, inst string) string {
	return `{"deployment":"` + md + `","instance":"` + inst + `","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"}`
}

func shRecord(entries ...string) string { return "[" + strings.Join(entries, ",") + "]" }

func shMD(name string) *v1alpha1.ModelDeployment {
	md := mdSpec(name)
	md.UID = newUID()
	return md
}

// shAlloc is an Allocation the deployment creator created, with a finalizer, so a release leaves it in the store with
// its deletion timestamp and its release cause to read. record "" is none.
func shAlloc(name, creator string, phase v1alpha1.AllocationPhase, record string) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rigNS, UID: newUID(), Finalizers: []string{"test.example/hold"},
			Labels:      map[string]string{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(creator), v1alpha1.LabelProvider: rigProvider},
			Annotations: map[string]string{}},
		Spec: v1alpha1.AllocationSpec{ModelDeploymentRef: &v1alpha1.ObjectReference{Name: creator}},
	}
	a.Status.AtProvider.Phase = phase
	if phase == v1alpha1.AllocationRunning {
		st := metav1.NewTime(shT0.Add(-2 * time.Hour))
		a.Status.AtProvider.StartTime = &st
	}
	he := metav1.NewTime(shT0.Add(24 * time.Hour))
	a.Status.AtProvider.HardEnd = &he
	if record != "" {
		a.Annotations[shKey] = record
	}
	return a
}

// shInst is an Instance of md on the Allocation; an ended one ended cleanly, half an hour ago.
func shInst(name string, md *v1alpha1.ModelDeployment, alloc string, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	in := &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rigNS, UID: newUID(), CreationTimestamp: metav1.NewTime(shT0.Add(-time.Hour)),
			Labels:     map[string]string{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(md.Name), v1alpha1.LabelProvider: rigProvider},
			Finalizers: []string{v1alpha1.FinalizerDrain},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "ModelDeployment", Name: md.Name,
				UID: md.UID, Controller: ptrTo(true)}}},
		Spec: v1alpha1.InstanceSpec{AllocationRef: v1alpha1.ObjectReference{Name: alloc}},
	}
	in.Status.Phase = phase
	if phase == v1alpha1.InstanceEnded {
		et := metav1.NewTime(shT0.Add(-30 * time.Minute))
		in.Status.EndReason, in.Status.EndTime, in.Finalizers = v1alpha1.ReasonDrained, &et, nil
	}
	return in
}

type shFix struct {
	t *testing.T
	c client.WithWatch
	r *Reconciler
}

func newShFix(t *testing.T, funcs *interceptor.Funcs, objs ...client.Object) *shFix {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	b := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.ModelDeployment{}, &v1alpha1.Instance{}, &v1alpha1.Allocation{})
	if funcs != nil {
		b = b.WithInterceptorFuncs(*funcs)
	}
	c := b.Build()
	clock := pfake.NewClock(shT0)
	dir := t.TempDir()
	r := &Reconciler{Client: c, Reader: c, Clock: clock, Recorder: &MemoryRecorder{},
		Backend: &Backend{Reader: c, Clock: clock, CredentialsDir: dir}, Config: Config{CredentialsDir: dir}}
	return &shFix{t: t, c: c, r: r}
}

// passOf is a pass of the deployment through observe, at now; err is observe's.
func (f *shFix) passOf(name string, now time.Time) (*pass, error) {
	f.t.Helper()
	p := &pass{r: f.r, ctx: context.Background(), key: types.NamespacedName{Namespace: rigNS, Name: name}, mem: f.r.memory()}
	var md v1alpha1.ModelDeployment
	switch err := f.c.Get(p.ctx, p.key, &md); {
	case err == nil:
		p.md = &md
	case !apierrors.IsNotFound(err):
		f.t.Fatal(err)
	}
	err := p.observe()
	p.now = now
	return p, err
}

func (f *shFix) pass(name string, now time.Time) *pass {
	f.t.Helper()
	p, err := f.passOf(name, now)
	if err != nil {
		f.t.Fatalf("observe %s: %v", name, err)
	}
	return p
}

func (f *shFix) alloc(name string) *v1alpha1.Allocation {
	f.t.Helper()
	var a v1alpha1.Allocation
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: rigNS, Name: name}, &a); err != nil {
		f.t.Fatalf("get Allocation %s: %v", name, err)
	}
	return &a
}

func (f *shFix) inst(name string) *v1alpha1.Instance {
	f.t.Helper()
	var in v1alpha1.Instance
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: rigNS, Name: name}, &in); err != nil {
		f.t.Fatalf("get Instance %s: %v", name, err)
	}
	return &in
}

// ownInst is the pass's own Instance of that name (the object the pass writes).
func ownInst(t *testing.T, p *pass, name string) *v1alpha1.Instance {
	t.Helper()
	for _, in := range p.insts {
		if in.Name == name {
			return in
		}
	}
	t.Fatalf("the pass of %s has no Instance %s", p.key.Name, name)
	return nil
}

func keepOnFailureView() *providerView {
	return &providerView{name: rigProvider, prov: &v1alpha1.Provider{Spec: v1alpha1.ProviderSpec{KeepOnFailure: &v1alpha1.KeepOnFailure{}}},
		profile: &v1alpha1.PlatformProfile{}, hasClass: true, class: v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}}
}

// TestShareRecordReleaseTable is HBEP-259's release, keep and cancel table (phase 1, Failures and release), each row run
// with no record (another deployment's live Instance sits on the Allocation all the same, unseen, as before), with a
// record of one live Instance, and with a record of two deployments' live Instances. The creator's Instance x1 fails,
// is cancelled, or its deployment is deleted, while the member's y1 lives: with no record or one live Instance the
// Allocation is released or kept exactly as today; shared, x1 ends alone, the Allocation stays, unkept, with no release
// cause, and x1's claim leaves the record.
func TestShareRecordReleaseTable(t *testing.T) {
	type variant struct{ name, record string }
	variants := []variant{
		{"no record", ""},
		{"one live Instance", shRecord(shEntry("md-x", "x1"))},
		{"shared", shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))},
	}
	type outcome struct {
		released bool
		cause    string
		kept     bool
		record   string // the record after the row; "" none
	}
	rows := []struct {
		name      string
		allocPh   v1alpha1.AllocationPhase
		xPh, yPh  v1alpha1.InstancePhase
		xDeleted  bool // md-x is gone
		act       func(t *testing.T, p *pass)
		unshared  outcome
		sharedOut outcome
		alone     bool // shared, x1 fails and ends alone: it is marked so
	}{
		{
			name: "a failed check releases it at once", allocPh: v1alpha1.AllocationRunning, xPh: v1alpha1.InstanceStarting, yPh: v1alpha1.InstanceReady,
			act: func(t *testing.T, p *pass) {
				if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
					t.Fatal(err)
				}
			},
			unshared:  outcome{released: true, cause: "Instance x1 failed: QualificationFailed"},
			sharedOut: outcome{record: shRecord(shEntry("md-y", "y1"))}, alone: true,
		},
		{
			name: "keep on failure keeps it", allocPh: v1alpha1.AllocationRunning, xPh: v1alpha1.InstanceStarting, yPh: v1alpha1.InstanceReady,
			act: func(t *testing.T, p *pass) {
				p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
				if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
					t.Fatal(err)
				}
			},
			unshared:  outcome{kept: true},
			sharedOut: outcome{record: shRecord(shEntry("md-y", "y1"))}, alone: true,
		},
		{
			name: "a pending Allocation is cancelled", allocPh: v1alpha1.AllocationPending, xPh: v1alpha1.InstancePending, yPh: v1alpha1.InstancePending,
			act: func(t *testing.T, p *pass) {
				p.shutdown = true
				if err := p.shutdownInstance(ownInst(t, p, "x1"), p.allocNamed("alloc-a")); err != nil {
					t.Fatal(err)
				}
			},
			unshared:  outcome{released: true, cause: "Instance x1 ended: the deployment is shutting down"},
			sharedOut: outcome{record: shRecord(shEntry("md-y", "y1"))},
		},
		{
			name: "a deleted deployment's Allocation is released", allocPh: v1alpha1.AllocationRunning, xPh: v1alpha1.InstanceEnded, yPh: v1alpha1.InstanceReady,
			xDeleted: true,
			act: func(t *testing.T, p *pass) {
				if err := p.retention(); err != nil {
					t.Fatal(err)
				}
			},
			unshared:  outcome{released: true, cause: "its deployment was deleted"},
			sharedOut: outcome{record: shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))},
		},
	}
	for _, row := range rows {
		for _, v := range variants {
			t.Run(row.name+"/"+v.name, func(t *testing.T) {
				mdx, mdy := shMD("md-x"), shMD("md-y")
				objs := []client.Object{mdy, shAlloc("alloc-a", "md-x", row.allocPh, v.record), shInst("x1", mdx, "alloc-a", row.xPh)}
				if !row.xDeleted {
					objs = append(objs, mdx)
				}
				if v.name != "one live Instance" {
					objs = append(objs, shInst("y1", mdy, "alloc-a", row.yPh)) // the member's Instance on the same Allocation
				}
				f := newShFix(t, nil, objs...)
				p := f.pass("md-x", shT0)
				row.act(t, p)
				want := row.unshared
				switch v.name {
				case "shared":
					want = row.sharedOut
				case "one live Instance":
					if !want.released {
						want.record = "[]" // kept: x1's claim goes as it ends, and the Allocation stays
					}
				}
				a := f.alloc("alloc-a")
				if got := !a.DeletionTimestamp.IsZero(); got != want.released {
					t.Errorf("Allocation released = %v, want %v (release cause %q)", got, want.released, a.Annotations[v1alpha1.AnnotationReleaseCause])
				}
				if got := a.Annotations[v1alpha1.AnnotationReleaseCause]; got != want.cause {
					t.Errorf("release cause %q, want %q", got, want.cause)
				}
				if got := a.Annotations[kfLitKept] != ""; got != want.kept {
					t.Errorf("kept after the failure = %v, want %v (mark %q)", got, want.kept, a.Annotations[kfLitKept])
				}
				if want.record != "" || v.record != "" && !want.released {
					if got := a.Annotations[shKey]; got != want.record {
						t.Errorf("share record\n  %s\nwant\n  %s", got, want.record)
					}
				}
				if !ended(f.inst("x1")) {
					t.Errorf("x1 is %q, want ended", f.inst("x1").Status.Phase)
				}
				wantMark := ""
				if row.alone && v.name == "shared" {
					wantMark = "alloc-a"
				}
				if got := f.inst("x1").Annotations[shEndedAlone]; got != wantMark {
					t.Errorf("x1's ended-alone mark %q, want %q", got, wantMark)
				}
				if v.name != "one live Instance" && ended(f.inst("y1")) {
					t.Error("the member's Instance y1 ended: no pass of md-y ran")
				}
			})
		}
	}
}

// TestShareRecordAMembersFailureUnderTheCreator is the other direction: the member md-y's Instance y1, on the Allocation
// md-x created, fails while x1 lives. md-y's pass reads that Allocation by its Instance (with no record it finds none, as
// before), the gate holds the release, y1 ends alone and its claim goes; nothing keeps the Allocation for md-y.
func TestShareRecordAMembersFailureUnderTheCreator(t *testing.T) {
	for _, record := range []string{"", shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))} {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, record),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceStarting))
		p := f.pass("md-y", shT0)
		y1 := ownInst(t, p, "y1")
		if record == "" {
			if a := p.allocOf(y1); a != nil {
				t.Fatalf("with no record md-y's pass found Allocation %s, which md-x created: want none, as before", a.Name)
			}
			continue
		}
		a := p.allocOf(y1)
		if a == nil || a.Name != "alloc-a" {
			t.Fatalf("md-y's pass reads Allocation %v for y1, want alloc-a", a)
		}
		p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
		if err := p.fail(y1, a, v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
			t.Fatal(err)
		}
		got := f.alloc("alloc-a")
		if !got.DeletionTimestamp.IsZero() || got.Annotations[v1alpha1.AnnotationReleaseCause] != "" || got.Annotations[kfLitKept] != "" {
			t.Errorf("md-y's failure released or kept md-x's Allocation under x1: deleting %v, cause %q, mark %q",
				!got.DeletionTimestamp.IsZero(), got.Annotations[v1alpha1.AnnotationReleaseCause], got.Annotations[kfLitKept])
		}
		if want := shRecord(shEntry("md-x", "x1")); got.Annotations[shKey] != want {
			t.Errorf("share record %s, want %s", got.Annotations[shKey], want)
		}
	}
}

// TestShareRecordAClaimRacesTheRelease: a claim whose Instance is not made yet is no live Instance, so a record of one live
// Instance and such a claim is released as before; and the claim and the release race by compare-and-swap: a claim (and
// its Instance) written after the pass read the Allocation fails the release cause's Update, nothing is written, and the
// next pass, deciding again on a fresh read, finds the co-tenant: x1 ends alone and the Allocation stays.
func TestShareRecordAClaimRacesTheRelease(t *testing.T) {
	mdx, mdz := shMD("md-x"), shMD("md-z")
	f := newShFix(t, nil, mdx, mdz, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-z", "z1"))),
		shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting))
	p := f.pass("md-x", shT0)
	if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
		t.Fatal(err)
	}
	if a := f.alloc("alloc-a"); a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "Instance x1 failed: QualificationFailed" {
		t.Errorf("one live Instance and an unmade claim: deleting %v, cause %q; want released at once, as before", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}

	mdx, mdz = shMD("md-x"), shMD("md-z")
	f = newShFix(t, nil, mdx, mdz, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"))),
		shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting))
	p = f.pass("md-x", shT0)
	// Another pass claims room on the Allocation after this one read it, and makes its Instance.
	claimed := f.alloc("alloc-a")
	claimed.Annotations[shKey] = shRecord(shEntry("md-x", "x1"), shEntry("md-z", "z1"))
	if err := f.c.Update(context.Background(), claimed); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Create(context.Background(), shInst("z1", mdz, "alloc-a", v1alpha1.InstanceStarting)); err != nil {
		t.Fatal(err)
	}
	err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed")
	if !apierrors.IsConflict(err) {
		t.Fatalf("the release over a claim written since the read returned %v, want a conflict", err)
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
		t.Fatalf("the losing release wrote: deleting %v, cause %q", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	p = f.pass("md-x", shT0.Add(10*time.Second))
	if err := p.instances(); err != nil {
		t.Fatal(err)
	}
	a := f.alloc("alloc-a")
	if !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
		t.Errorf("the next pass released the Allocation under md-z's z1 (cause %q)", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	if want := shRecord(shEntry("md-z", "z1")); a.Annotations[shKey] != want {
		t.Errorf("share record %s, want %s", a.Annotations[shKey], want)
	}
	if m := f.inst("x1").Annotations[shEndedAlone]; m != "alloc-a" {
		t.Errorf("x1's ended-alone mark %q, want alloc-a", m)
	}
}

// TestShareRecordAnEndCutShortIsResumed: x1 failed under the live y1 and was marked as ended alone, and the pass stopped
// before its claim's removal landed. Marked with its claim still there, x1 still owes its release and keeps its
// finalizer; its tombstone resumes the end: with y1 live it removes the claim and lets the finalizer go, the Allocation
// staying; with y1 ended meanwhile it releases the Allocation for x1's failure.
func TestShareRecordAnEndCutShortIsResumed(t *testing.T) {
	for _, coTenantLives := range []bool{true, false} {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
		x1.Status.EndReason, x1.Finalizers = v1alpha1.ReasonQualificationFailed, []string{v1alpha1.FinalizerDrain}
		x1.Annotations = map[string]string{shEndedAlone: "alloc-a"}
		yPh := v1alpha1.InstanceReady
		if !coTenantLives {
			yPh = v1alpha1.InstanceEnded
		}
		f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))),
			x1, shInst("y1", mdy, "alloc-a", yPh))
		p := f.pass("md-x", shT0)
		if !p.owesRelease(ownInst(t, p, "x1"), p.allocNamed("alloc-a")) {
			t.Fatal("marked with its claim still in the record, x1 owes nothing: the cut-short end would be lost")
		}
		if err := p.instances(); err != nil {
			t.Fatal(err)
		}
		a := f.alloc("alloc-a")
		if coTenantLives {
			if !a.DeletionTimestamp.IsZero() || a.Annotations[shKey] != shRecord(shEntry("md-y", "y1")) {
				t.Errorf("y1 lives: deleting %v, record %s; want the Allocation kept, x1's claim gone", !a.DeletionTimestamp.IsZero(), a.Annotations[shKey])
			}
			if fin := f.inst("x1").Finalizers; len(fin) != 0 {
				t.Errorf("x1 ended alone and keeps its finalizers %v", fin)
			}
			continue
		}
		if a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "Instance x1 failed: QualificationFailed" {
			t.Errorf("nothing lives on it: deleting %v, cause %q; want released by x1's failure", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
		}
	}
}

// TestShareRecordTwoFailuresAtOnceReleaseIt: x1 and y1 fail in two passes that each read the other live. Each gate holds
// the release; md-x's write of its record lands, md-y's fails on the changed Allocation, and md-y's next pass, reading
// again, finds nothing live and releases it with y1's failure. Without the compare-and-swap both would end alone and the
// failed Allocation would stay.
func TestShareRecordTwoFailuresAtOnceReleaseIt(t *testing.T) {
	mdx, mdy := shMD("md-x"), shMD("md-y")
	f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))),
		shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceStarting))
	px, py := f.pass("md-x", shT0), f.pass("md-y", shT0)
	if err := px.fail(ownInst(t, px, "x1"), px.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
		t.Fatal(err)
	}
	err := py.fail(ownInst(t, py, "y1"), py.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed")
	if !apierrors.IsConflict(err) {
		t.Fatalf("md-y's write of the record over md-x's returned %v, want a conflict", err)
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() {
		t.Fatal("released before md-y's pass read again")
	}
	py = f.pass("md-y", shT0.Add(10*time.Second))
	if err := py.instances(); err != nil {
		t.Fatal(err)
	}
	a := f.alloc("alloc-a")
	if a.DeletionTimestamp.IsZero() {
		t.Fatalf("both failed, and the Allocation stays (record %s)", a.Annotations[shKey])
	}
	if want := "Instance y1 failed: QualificationFailed"; a.Annotations[v1alpha1.AnnotationReleaseCause] != want {
		t.Errorf("release cause %q, want %q", a.Annotations[v1alpha1.AnnotationReleaseCause], want)
	}
}

// TestShareRecordNeverBack: md-y created the Allocation, and y1 failed on it while md-x's x1 lived, so y1 ended alone and
// its claim went. Once x1 ends too, the Allocation is Running, empty and owes no release, yet warm placement never puts
// md-y on it again (HBEP-259: "a deployment never places on an Allocation where its ended Instance failed"). Controls:
// had y1 ended cleanly, the same Allocation is warm for md-y; and with no record a failure's Allocation owes its release.
func TestShareRecordNeverBack(t *testing.T) {
	setup := func(t *testing.T) *shFix {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-y", v1alpha1.AllocationRunning, shRecord(shEntry("md-y", "y1"), shEntry("md-x", "x1"))),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceStarting))
		return f
	}
	endX := func(t *testing.T, f *shFix) {
		x1 := f.inst("x1")
		et := metav1.NewTime(shT0)
		x1.Status.Phase, x1.Status.EndReason, x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
		if err := f.c.Status().Update(context.Background(), x1); err != nil {
			t.Fatal(err)
		}
	}
	warm := func(p *pass) bool {
		for _, a := range p.warmOf(&providerView{name: rigProvider}) {
			if a.Name == "alloc-a" {
				return true
			}
		}
		return false
	}

	f := setup(t)
	p := f.pass("md-y", shT0)
	if err := p.fail(ownInst(t, p, "y1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
		t.Fatal(err)
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() || a.Annotations[shKey] != shRecord(shEntry("md-x", "x1")) {
		t.Fatalf("y1's failure under x1: deleting %v, record %s; want kept for x1, y1's claim gone", !a.DeletionTimestamp.IsZero(), a.Annotations[shKey])
	}
	endX(t, f)
	p = f.pass("md-y", shT0.Add(time.Minute))
	a := p.allocNamed("alloc-a")
	if len(p.occupants("alloc-a")) != 0 || p.releasePending(a) {
		t.Fatalf("the fixture must leave only the never-back rule: occupants %d, release pending %v", len(p.occupants("alloc-a")), p.releasePending(a))
	}
	if warm(p) {
		t.Error("md-y's warm placement takes the shared Allocation where its Instance failed: never back")
	}

	// Control: y1 ended cleanly instead (a scale-down), so md-y may place on it again.
	f = setup(t)
	p = f.pass("md-y", shT0)
	if err := p.end(ownInst(t, p, "y1"), p.allocNamed("alloc-a"), v1alpha1.ReasonDrained, "scaled down", false); err != nil {
		t.Fatal(err)
	}
	if got, want := f.alloc("alloc-a").Annotations[shKey], shRecord(shEntry("md-x", "x1")); got != want {
		t.Errorf("after y1's clean end the record is %s, want %s: an entry goes when its Instance ends", got, want)
	}
	endX(t, f)
	if p = f.pass("md-y", shT0.Add(time.Minute)); !warm(p) {
		t.Error("an Allocation where md-y's Instance ended cleanly is not warm for md-y")
	}
}

// TestShareRecordRetentionAtTheLatest: an empty Allocation with a record is released at the latest of its deployments'
// release times (HBEP-259, phase 1, Retention). md-x created it under ReleaseWhenIdle 10m; md-y keeps until 10:00. Idle
// since 07:00, at 08:00 md-x alone would release it: md-y keeps it, and the pass asks to look again at 10:00. Past 10:00
// it goes, naming both. The reverse (the creator keeps, the member would release) keeps it too; a deletion releases it
// only once every deployment on it is gone.
func TestShareRecordRetentionAtTheLatest(t *testing.T) {
	until := metav1.NewTime(shT0.Add(2 * time.Hour))
	keep := &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep, Until: &until}
	idle := &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionReleaseWhenIdle, IdleLimit: dur(10 * time.Minute)}
	fixture := func(t *testing.T, creatorPol, memberPol *v1alpha1.RetentionPolicy, creatorGone bool) *shFix {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		mdy.Spec.RetentionPolicy = memberPol
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1")))
		a.Spec.RetentionPolicy = creatorPol
		v1alpha1.SetIdleSince(a, shT0.Add(-time.Hour))
		objs := []client.Object{mdy, a, shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceEnded)}
		if !creatorGone {
			objs = append(objs, mdx)
		}
		return newShFix(t, nil, objs...)
	}
	retain := func(t *testing.T, f *shFix, at time.Time) (*pass, *v1alpha1.Allocation) {
		p := f.pass("md-x", at)
		if err := p.retention(); err != nil {
			t.Fatal(err)
		}
		return p, f.alloc("alloc-a")
	}

	f := fixture(t, idle, keep, false)
	p, a := retain(t, f, shT0)
	if !a.DeletionTimestamp.IsZero() {
		t.Fatalf("released at 08:00 (%q): md-y keeps it until 10:00", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	if !p.next.Equal(until.Time) {
		t.Errorf("the next pass is asked for %s, want %s, md-y's release time", p.next.Format(time.RFC3339), until.Time.Format(time.RFC3339))
	}
	_, a = retain(t, f, until.Add(time.Second))
	want := "md-x: released when idle, after 10m0s; md-y: kept until 2026-12-30T10:00:00Z"
	if a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != want {
		t.Errorf("past 10:00: deleting %v, cause %q; want released, %q", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause], want)
	}

	f = fixture(t, keep, idle, false)
	if _, a = retain(t, f, shT0); !a.DeletionTimestamp.IsZero() {
		t.Errorf("released at 08:00 (%q): the creator keeps it until 10:00", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}

	f = fixture(t, keep, keep, true)
	if _, a = retain(t, f, shT0); !a.DeletionTimestamp.IsZero() {
		t.Errorf("released at 08:00 (%q) with md-x gone: md-y still exists and keeps it", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	var y v1alpha1.ModelDeployment
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: rigNS, Name: "md-y"}, &y); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Delete(context.Background(), &y); err != nil {
		t.Fatal(err)
	}
	if _, a = retain(t, f, shT0.Add(time.Minute)); a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "its deployment was deleted" {
		t.Errorf("every deployment gone: deleting %v, cause %q; want released, its deployment was deleted", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
}

// TestShareRecordAllocationEventsMapToEveryDeployment: an event of an Allocation with a record reaches every deployment
// on it (HBEP-259, phase 1, Who sees whom): the creator, each one its record names, and each one with an Instance on it
// (md-w's ended one included); an Instance on another Allocation adds nothing. Without a record it reaches the creator
// alone, as before, with no read.
func TestShareRecordAllocationEventsMapToEveryDeployment(t *testing.T) {
	lists := 0
	funcs := interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*v1alpha1.InstanceList); ok {
			lists++
		}
		return c.List(ctx, list, opts...)
	}}
	shared := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"), shEntry("md-z", "z1")))
	plain := shAlloc("alloc-b", "md-v", v1alpha1.AllocationRunning, "")
	f := newShFix(t, &funcs, shared, plain, shInst("w1", shMD("md-w"), "alloc-a", v1alpha1.InstanceEnded),
		shInst("v1", shMD("md-v"), "alloc-b", v1alpha1.InstanceReady))
	names := func(a *v1alpha1.Allocation) string {
		var out []string
		for _, r := range allocationToDeployments(f.c)(context.Background(), a) {
			if r.Namespace != rigNS {
				t.Errorf("request %s in another namespace", r)
			}
			out = append(out, r.Name)
		}
		return strings.Join(out, ",")
	}
	if got, want := names(shared), "md-w,md-x,md-y,md-z"; got != want {
		t.Errorf("the shared Allocation's event maps to %s, want %s", got, want)
	}
	lists = 0
	if got, want := names(plain), "md-v"; got != want || lists != 0 {
		t.Errorf("the unshared Allocation's event maps to %s with %d Instance lists, want %s with none", got, lists, want)
	}
}

// TestNoShareRecordReadsNoCoTenant: with no record on any Allocation, observe reads exactly what it read before (its
// two labelled lists) and nothing of another deployment. With a record, the same fixture reads the namespace's Instances
// and the co-tenant deployment: the check sees the reads it forbids.
func TestNoShareRecordReadsNoCoTenant(t *testing.T) {
	for _, record := range []string{"", shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))} {
		var reads []string
		funcs := interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				lo := (&client.ListOptions{}).ApplyOptions(opts)
				reads = append(reads, fmt.Sprintf("list %T labelled=%v", list, lo.LabelSelector != nil && !lo.LabelSelector.Empty()))
				return c.List(ctx, list, opts...)
			},
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				reads = append(reads, fmt.Sprintf("get %T %s", obj, key.Name))
				return c.Get(ctx, key, obj, opts...)
			},
		}
		mdx, mdy := shMD("md-x"), shMD("md-y")
		f := newShFix(t, &funcs, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, record),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady))
		p := &pass{r: f.r, ctx: context.Background(), key: types.NamespacedName{Namespace: rigNS, Name: "md-x"}, mem: f.r.memory(), md: mdx}
		reads = nil
		if err := p.observe(); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(reads, "; ")
		if record == "" {
			want := "list *v1alpha1.AllocationList labelled=true; list *v1alpha1.InstanceList labelled=true"
			if got != want || p.shares != nil || p.foreign != nil {
				t.Errorf("no record: observe read %q (shares %v, foreign %v), want %q and nothing indexed", got, p.shares, p.foreign, want)
			}
			continue
		}
		if !strings.Contains(got, "list *v1alpha1.InstanceList labelled=false") || !strings.Contains(got, "get *v1alpha1.ModelDeployment md-y") {
			t.Errorf("with a record observe read %q: the co-tenant reads are missing, so the no-record check proves nothing", got)
		}
	}
}

// TestShareRecordUnreadableHoldsTheRelease: a record that does not decode fails the pass before anything acts, and
// releases nothing; and a release of an Allocation whose record the pass did not read with its co-tenants is refused
// with an error. An unreadable record is never an Allocation with no co-tenant.
func TestShareRecordUnreadableHoldsTheRelease(t *testing.T) {
	mdx := shMD("md-x")
	f := newShFix(t, nil, mdx, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, `[{"deployment":"md-x","instance":"x1"}]`),
		shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded))
	if _, err := f.passOf("md-x", shT0); err == nil || !strings.Contains(err.Error(), "alloc-a") {
		t.Fatalf("observe over an unreadable record returned %v, want an error naming alloc-a", err)
	}
	if _, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md-x"}}); err == nil {
		t.Error("a pass over an unreadable record succeeded")
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
		t.Errorf("an unreadable record let the Allocation go: deleting %v, cause %q", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}

	mdx = shMD("md-x")
	f = newShFix(t, nil, mdx, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, ""), shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded))
	p := f.pass("md-x", shT0)
	a := p.allocNamed("alloc-a")
	if a.Annotations == nil {
		a.Annotations = map[string]string{}
	}
	a.Annotations[shKey] = shRecord(shEntry("md-x", "x1")) // a record the pass's reads never saw
	if err := p.deleteAllocation(a, "a test's release"); err == nil {
		t.Error("the release of an Allocation whose record the pass did not read returned no error")
	}
	if got := f.alloc("alloc-a"); !got.DeletionTimestamp.IsZero() || got.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
		t.Errorf("released anyway: deleting %v, cause %q", !got.DeletionTimestamp.IsZero(), got.Annotations[v1alpha1.AnnotationReleaseCause])
	}
}

// TestShareRecordAKeepBoundsCauseIsWrittenFirst: at keep on failure's maxRetries the bound's cause is written on the
// Allocation before the failed Instance's end, so an end cut short keeps it. With no record and with one live Instance
// it is written as before, though the failing Instance is still live when the gate is asked; shared, nothing keeps the
// Allocation, so no bound applies and nothing is written. Here the end's status write fails, so only what came before
// it shows.
func TestShareRecordAKeepBoundsCauseIsWrittenFirst(t *testing.T) {
	for _, v := range []struct{ name, record, cause string }{
		{"no record", "", "keepOnFailure's maxRetries (1) on " + rigProvider},
		{"one live Instance", shRecord(shEntry("md-x", "x1")), "keepOnFailure's maxRetries (1) on " + rigProvider},
		{"shared", shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1")), ""},
	} {
		t.Run(v.name, func(t *testing.T) {
			mdx, mdy := shMD("md-x"), shMD("md-y")
			x0 := shInst("x0", mdx, "alloc-a", v1alpha1.InstanceEnded)
			x0.Status.EndReason = v1alpha1.ReasonQualificationFailed
			x0.Annotations = map[string]string{kfLitKept: "alloc-a"}
			a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, v.record)
			a.Annotations[kfLitKept] = `{"reason":"QualificationFailed","since":"2026-12-30T07:50:00Z","uids":["` + string(x0.UID) + `"]}`
			objs := []client.Object{mdx, mdy, a, x0, shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting)}
			if v.name == "shared" {
				objs = append(objs, shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady))
			}
			funcs := interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*v1alpha1.Instance); ok && obj.GetName() == "x1" {
					return errInjected
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			}}
			f := newShFix(t, &funcs, objs...)
			p := f.pass("md-x", shT0)
			p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
			if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err == nil {
				t.Fatal("the injected status write failure was not hit")
			}
			got := f.alloc("alloc-a")
			if c := got.Annotations[v1alpha1.AnnotationReleaseCause]; c != v.cause || !got.DeletionTimestamp.IsZero() {
				t.Errorf("before the end: release cause %q, deleting %v; want %q and not yet released", c, !got.DeletionTimestamp.IsZero(), v.cause)
			}
		})
	}
}

// TestShareRecordAnUnclaimedFailureOwesItsRelease: an Instance with no claim in the record (placed without one, as warm
// placement does in this build) that failed and was not marked as ended alone owes its release as without a record. Its
// tombstone releases the Allocation once nothing lives on it, and never while a co-tenant does.
func TestShareRecordAnUnclaimedFailureOwesItsRelease(t *testing.T) {
	mdx, mdy := shMD("md-x"), shMD("md-y")
	x2 := shInst("x2", mdx, "alloc-a", v1alpha1.InstanceEnded)
	x2.Status.EndReason, x2.Finalizers = v1alpha1.ReasonQualificationFailed, []string{v1alpha1.FinalizerDrain}
	f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "[]"), x2, shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady))
	p := f.pass("md-x", shT0)
	if err := p.instances(); err != nil {
		t.Fatal(err)
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() {
		t.Fatalf("released under the live y1 (cause %q)", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	if m := f.inst("x2").Annotations[shEndedAlone]; m != "" {
		t.Fatalf("x2 marked as ended alone (%q) with no claim removed", m)
	}
	if fin := f.inst("x2").Finalizers; len(fin) != 1 || fin[0] != v1alpha1.FinalizerDrain {
		t.Fatalf("x2 owes a release and its finalizers are %v: it could vanish before the release is made", fin)
	}
	y1 := f.inst("y1")
	et := metav1.NewTime(shT0)
	y1.Status.Phase, y1.Status.EndReason, y1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
	if err := f.c.Status().Update(context.Background(), y1); err != nil {
		t.Fatal(err)
	}
	p = f.pass("md-x", shT0.Add(time.Minute))
	if err := p.instances(); err != nil {
		t.Fatal(err)
	}
	if a := f.alloc("alloc-a"); a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "Instance x2 failed: QualificationFailed" {
		t.Errorf("nothing lives on it: deleting %v, cause %q; want released by x2's failure", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	if fin := f.inst("x2").Finalizers; len(fin) != 0 {
		t.Errorf("x2's release is made and it keeps its finalizers %v", fin)
	}
}

// TestShareRecordWarmPlacementWaitsForACoTenantsRelease: md-x's own Instance ended cleanly on its shared Allocation, and
// md-y's y1 failed there with its release owed, not yet made. md-x's warm placement must not put a new Instance under
// that release, which reads nothing it would change. Control: once y1 is marked as ended alone it owes nothing, and the
// Allocation is warm for md-x.
func TestShareRecordWarmPlacementWaitsForACoTenantsRelease(t *testing.T) {
	for _, alone := range []bool{false, true} {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		y1 := shInst("y1", mdy, "alloc-a", v1alpha1.InstanceEnded)
		y1.Status.EndReason = v1alpha1.ReasonQualificationFailed
		record := shRecord(shEntry("md-y", "y1"))
		if alone {
			y1.Annotations, record = map[string]string{shEndedAlone: "alloc-a"}, "[]"
		}
		f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, record),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded), y1)
		p := f.pass("md-x", shT0)
		warm := false
		for _, a := range p.warmOf(&providerView{name: rigProvider}) {
			warm = warm || a.Name == "alloc-a"
		}
		if warm == !alone {
			t.Errorf("y1 ended alone = %v: the Allocation is warm for md-x = %v, want %v", alone, warm, alone)
		}
	}
}

// shGets is an interceptor over Allocation reads by name: it records each name read, and fails the read of the one named
// in *failing with errInjected (a plain error, not a NotFound). A test clears *failing after the pass's observe, so its
// own reads of the store go through.
func shGets(gets *[]string, failing *string) *interceptor.Funcs {
	return &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1alpha1.Allocation); ok {
			*gets = append(*gets, key.Name)
			if key.Name == *failing {
				return errInjected
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}
}

// TestNoShareRecordAFailedAllocationReadEndsItsInstanceAsAllocationLost: with no Allocation of the pass carrying a share
// record, md-x's Instance x1, whose Allocation alloc-b is another deployment's (so not in md-x's own list), is ended
// AllocationLost exactly as before the record existed, whether the read of alloc-b by name fails (not a NotFound) or finds
// it gone. The pass does not fail, and nothing else is written or raised. Every expected value is a literal, copied from
// what the unchanged code does at the Instance's end ("its Allocation no longer exists", no event; the Allocation's own
// phase being Lost, which raises a failing event, is another path). Each row proves the read by name happened, so a
// fixture whose Allocation sat in md-x's own list would not pass it vacuously.
func TestNoShareRecordAFailedAllocationReadEndsItsInstanceAsAllocationLost(t *testing.T) {
	for _, v := range []struct {
		name       string
		inStore    bool // alloc-b exists (md-y's, no record); else the read finds it gone
		failTheGet bool
	}{
		{"the read fails, not a NotFound", true, true},
		{"the Allocation is gone", false, false},
	} {
		t.Run(v.name, func(t *testing.T) {
			mdx, mdy := shMD("md-x"), shMD("md-y")
			objs := []client.Object{mdx, mdy, shInst("x1", mdx, "alloc-b", v1alpha1.InstanceReady)}
			if v.inStore {
				objs = append(objs, shAlloc("alloc-b", "md-y", v1alpha1.AllocationRunning, ""))
			}
			var gets []string
			failing := ""
			if v.failTheGet {
				failing = "alloc-b"
			}
			f := newShFix(t, shGets(&gets, &failing), objs...)
			p, err := f.passOf("md-x", shT0)
			failing = ""
			if err != nil {
				t.Fatalf("observe over an unshared pass returned %v, want none: the pass must not fail with no share record anywhere", err)
			}
			if len(gets) != 1 || gets[0] != "alloc-b" {
				t.Fatalf("observe read the Allocations %v by name, want exactly [alloc-b]: the read by name is not exercised", gets)
			}
			if p.foreign != nil || p.shares != nil { // index: stripped in the baseline run on main
				t.Errorf("an unshared pass indexed shares %v, foreign %v", p.shares, p.foreign)
			}
			if err := p.instances(); err != nil {
				t.Fatalf("the pass over x1 returned %v", err)
			}
			x1 := f.inst("x1")
			if x1.Status.Phase != "ended" || x1.Status.EndReason != "AllocationLost" {
				t.Errorf("x1 is %q ended with reason %q, want phase %q and reason %q", x1.Status.Phase, x1.Status.EndReason, "ended", "AllocationLost")
			}
			if x1.Status.EndTime == nil || !x1.Status.EndTime.Time.Equal(shT0) {
				t.Errorf("x1's end time is %v, want %v", x1.Status.EndTime, shT0)
			}
			var healthy *metav1.Condition
			for i := range x1.Status.Conditions {
				if x1.Status.Conditions[i].Type == "Healthy" {
					healthy = &x1.Status.Conditions[i]
				}
			}
			if healthy == nil || healthy.Status != metav1.ConditionFalse || healthy.Reason != "AllocationLost" || healthy.Message != "its Allocation no longer exists" {
				t.Errorf("x1's Healthy condition is %+v, want False, AllocationLost, %q", healthy, "its Allocation no longer exists")
			}
			if len(x1.Finalizers) != 0 {
				t.Errorf("x1 keeps its finalizers %v after its end, as nothing was owed", x1.Finalizers)
			}
			if ev := f.r.Recorder.(*MemoryRecorder).Events(); len(ev) != 0 {
				t.Errorf("events raised %+v, want none", ev)
			}
			if v.inStore {
				if b := f.alloc("alloc-b"); !b.DeletionTimestamp.IsZero() || len(b.Annotations) != 0 {
					t.Errorf("md-y's Allocation alloc-b was touched: deleting %v, annotations %v", !b.DeletionTimestamp.IsZero(), b.Annotations)
				}
			}
		})
	}
}

// TestShareRecordAFailedAllocationReadFailsThePass: with a share record in the pass, the read by name that fails is not
// read as a gone Allocation, since it may be a co-tenant's: observe fails with it and md-x's Instance x1 is not ended
// (a full pass over it fails too). The record is on md-x's own Allocation alloc-a, or on a foreign one read in the same
// loop, whose name sorts either before the failing one or after it: the verdict is the same whichever order the names are
// read in. Each row shows the record was read, so a pass without one would not satisfy it.
func TestShareRecordAFailedAllocationReadFailsThePass(t *testing.T) {
	for _, v := range []struct {
		name    string
		failing string   // the Allocation whose read fails: x1's
		read    []string // the Allocations observe must have read by name, in order
		build   func(mdx, mdy *v1alpha1.ModelDeployment) []client.Object
	}{
		{"the record is on md-x's own Allocation", "alloc-b", []string{"alloc-b"}, func(mdx, mdy *v1alpha1.ModelDeployment) []client.Object {
			return []client.Object{shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x2"), shEntry("md-y", "y1"))),
				shAlloc("alloc-b", "md-y", v1alpha1.AllocationRunning, ""),
				shInst("x1", mdx, "alloc-b", v1alpha1.InstanceReady), shInst("x2", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady)}
		}},
		{"the failing read sorts before a foreign Allocation that carries the record", "alloc-a", []string{"alloc-a", "alloc-b"}, func(mdx, mdy *v1alpha1.ModelDeployment) []client.Object {
			return []client.Object{shAlloc("alloc-a", "md-y", v1alpha1.AllocationRunning, ""),
				shAlloc("alloc-b", "md-y", v1alpha1.AllocationRunning, shRecord(shEntry("md-y", "y1"), shEntry("md-x", "x2"))),
				shInst("x1", mdx, "alloc-a", v1alpha1.InstanceReady), shInst("x2", mdx, "alloc-b", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-b", v1alpha1.InstanceReady)}
		}},
		{"the failing read sorts after a foreign Allocation that carries the record", "alloc-z", []string{"alloc-b", "alloc-z"}, func(mdx, mdy *v1alpha1.ModelDeployment) []client.Object {
			return []client.Object{shAlloc("alloc-z", "md-y", v1alpha1.AllocationRunning, ""),
				shAlloc("alloc-b", "md-y", v1alpha1.AllocationRunning, shRecord(shEntry("md-y", "y1"), shEntry("md-x", "x2"))),
				shInst("x1", mdx, "alloc-z", v1alpha1.InstanceReady), shInst("x2", mdx, "alloc-b", v1alpha1.InstanceReady), shInst("y1", mdy, "alloc-b", v1alpha1.InstanceReady)}
		}},
	} {
		t.Run(v.name, func(t *testing.T) {
			mdx, mdy := shMD("md-x"), shMD("md-y")
			var gets []string
			failing := v.failing
			f := newShFix(t, shGets(&gets, &failing), append([]client.Object{mdx, mdy}, v.build(mdx, mdy)...)...)
			_, err := f.passOf("md-x", shT0)
			wantErr := "get Allocation " + v.failing
			if err == nil || !errors.Is(err, errInjected) || !strings.Contains(err.Error(), wantErr) {
				t.Fatalf("observe with a share record in the pass returned %v, want an error naming %q that wraps the read's failure", err, wantErr)
			}
			if strings.Join(gets, ",") != strings.Join(v.read, ",") {
				t.Errorf("observe read the Allocations %v by name, want %v: the record's Allocation was not read in this pass", gets, v.read)
			}
			if _, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: rigNS, Name: "md-x"}}); err == nil {
				t.Error("a full pass with a share record in it and a failed read by name succeeded")
			}
			failing = ""
			if x1 := f.inst("x1"); x1.Status.Phase != v1alpha1.InstanceReady || x1.Status.EndReason != "" || len(x1.Finalizers) != 1 {
				t.Errorf("x1 is %q ended with reason %q and finalizers %v after a failed pass, want it untouched (ready)", x1.Status.Phase, x1.Status.EndReason, x1.Finalizers)
			}
		})
	}
}

// shDrain is the drain finalizer's name, spelled out (HBEP-11, Draining before deletion).
const shDrain = "hpcburst.groundnuty.github.io/drain"

// TestShareRecordRetentionCountsANeverBackDeployment: md-y's y1 failed on md-x's shared Allocation while x1 lived, so it
// ended alone there: its ended-alone mark is written and its claim is gone from the record, and md-y can never place on
// that Allocation again. x1 has ended since (cleanly), so the Allocation is empty and its record lists nobody: md-y is
// one of its deployments only by y1's tombstone (HBEP-259, phase 1, Who sees whom). Its release time still counts
// (Retention, amended 2026-12-30): md-x alone (ReleaseWhenIdle 10m, idle since 07:00) would release it at 08:00, but md-y
// keeps it until 10:00, the latest, and it goes only past 10:00, naming both. First, y1's own tombstone releases nothing
// (it owes no release, having ended alone), so retention is the only rule deciding. Control: with no Instance of md-y on
// it, the same Allocation goes at 08:00, so what keeps it is md-y's never-back Instance.
func TestShareRecordRetentionCountsANeverBackDeployment(t *testing.T) {
	until := metav1.NewTime(shT0.Add(2 * time.Hour)) // 10:00
	fixture := func(t *testing.T, withY1 bool) *shFix {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		mdy.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep, Until: &until}
		a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, "[]")
		a.Spec.RetentionPolicy = &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionReleaseWhenIdle, IdleLimit: dur(10 * time.Minute)}
		a.Annotations["hpcburst.groundnuty.github.io/idle-since"] = "2026-12-30T07:00:00Z"
		x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
		x1End := metav1.NewTime(shT0.Add(-time.Hour))
		x1.Status.EndTime = &x1End
		objs := []client.Object{mdx, mdy, a, x1}
		if withY1 {
			// A FAILED Instance that ended alone: a failure's reason, the mark naming the Allocation, no claim in the record,
			// and its finalizer gone (both writes landed).
			y1 := shInst("y1", mdy, "alloc-a", v1alpha1.InstanceEnded)
			y1End := metav1.NewTime(shT0.Add(-90 * time.Minute))
			y1.Status.EndReason, y1.Status.EndTime = "QualificationFailed", &y1End
			y1.Annotations = map[string]string{shEndedAlone: "alloc-a"}
			objs = append(objs, y1)
		}
		return newShFix(t, nil, objs...)
	}
	retain := func(t *testing.T, f *shFix, at time.Time) (*pass, *v1alpha1.Allocation) {
		t.Helper()
		p := f.pass("md-x", at)
		if err := p.retention(); err != nil {
			t.Fatal(err)
		}
		return p, f.alloc("alloc-a")
	}

	f := fixture(t, true)
	if y1 := f.inst("y1"); y1.Status.EndReason != "QualificationFailed" || y1.Annotations[shEndedAlone] != "alloc-a" || f.alloc("alloc-a").Annotations[shKey] != "[]" {
		t.Fatalf("the fixture is not a failure that ended alone: reason %q, mark %q, record %s", y1.Status.EndReason, y1.Annotations[shEndedAlone], f.alloc("alloc-a").Annotations[shKey])
	}
	py := f.pass("md-y", shT0)
	if err := py.instances(); err != nil {
		t.Fatal(err)
	}
	if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
		t.Fatalf("y1's tombstone released the Allocation (cause %q): a failure that ended alone owes no release", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}

	p, a := retain(t, f, shT0)
	if !a.DeletionTimestamp.IsZero() {
		t.Fatalf("released at 08:00 (%q): md-y, never back, still keeps it until 10:00", a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
	if !p.next.Equal(until.Time) {
		t.Errorf("the next pass is asked for %s, want 2026-12-30T10:00:00Z, md-y's release time", p.next.Format(time.RFC3339))
	}
	_, a = retain(t, f, until.Add(time.Second))
	want := "md-x: released when idle, after 10m0s; md-y: kept until 2026-12-30T10:00:00Z"
	if a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != want {
		t.Errorf("past 10:00: deleting %v, cause %q; want released, %q", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause], want)
	}

	// Control: no Instance of md-y on it, so md-x is its only deployment.
	f = fixture(t, false)
	if _, a = retain(t, f, shT0); a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "released when idle, after 10m0s" {
		t.Errorf("control, md-x alone: deleting %v, cause %q; want released at 08:00, released when idle, after 10m0s", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
	}
}

// TestShareRecordAHeldFinalizer is the held finalizer (HBEP-259, phase 1, Failures and release, amended 2026-12-30): on an
// Allocation with a share record, a failed Instance keeps its drain finalizer while it owes a release that a live
// co-tenant holds back, and loses it once the release is made, or once it has ended alone.
func TestShareRecordAHeldFinalizer(t *testing.T) {
	// x1 has no claim in the record (placed without one), so it can't end alone: its failure owes the release until
	// nothing on the Allocation lives. Its finalizer stays through the failing pass and a later one while y1 lives, and
	// goes in the pass that makes the release once y1 has ended.
	t.Run("the release is made", func(t *testing.T) {
		mdx, mdy := shMD("md-x"), shMD("md-y")
		f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-y", "y1"))),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady))
		if fin := f.inst("x1").Finalizers; len(fin) != 1 || fin[0] != shDrain {
			t.Fatalf("x1 starts with finalizers %v, want [%s]", fin, shDrain)
		}
		p := f.pass("md-x", shT0)
		if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
			t.Fatal(err)
		}
		x1 := f.inst("x1")
		if x1.Status.Phase != "ended" || x1.Status.EndReason != "QualificationFailed" || x1.Annotations[shEndedAlone] != "" {
			t.Fatalf("x1 is %q, reason %q, mark %q; want ended, QualificationFailed, unmarked (it has no claim)", x1.Status.Phase, x1.Status.EndReason, x1.Annotations[shEndedAlone])
		}
		if len(x1.Finalizers) != 1 || x1.Finalizers[0] != shDrain {
			t.Errorf("after its failure under the live y1, x1's finalizers are %v, want [%s]: it owes the release y1 holds back", x1.Finalizers, shDrain)
		}
		if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" || a.Annotations[shKey] != shRecord(shEntry("md-y", "y1")) {
			t.Fatalf("y1 lives: deleting %v, cause %q, record %s; want held, the record as it was", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause], a.Annotations[shKey])
		}

		p = f.pass("md-x", shT0.Add(time.Minute))
		if err := p.instances(); err != nil {
			t.Fatal(err)
		}
		if fin := f.inst("x1").Finalizers; len(fin) != 1 || fin[0] != shDrain {
			t.Errorf("a later pass with y1 still live: x1's finalizers are %v, want [%s]", fin, shDrain)
		}
		if a := f.alloc("alloc-a"); !a.DeletionTimestamp.IsZero() {
			t.Fatalf("released under the live y1 (cause %q)", a.Annotations[v1alpha1.AnnotationReleaseCause])
		}

		y1 := f.inst("y1")
		et := metav1.NewTime(shT0.Add(time.Minute))
		y1.Status.Phase, y1.Status.EndReason, y1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
		if err := f.c.Status().Update(context.Background(), y1); err != nil {
			t.Fatal(err)
		}
		p = f.pass("md-x", shT0.Add(2*time.Minute))
		if err := p.instances(); err != nil {
			t.Fatal(err)
		}
		if a := f.alloc("alloc-a"); a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "Instance x1 failed: QualificationFailed" {
			t.Fatalf("nothing lives on it: deleting %v, cause %q; want released by x1's failure", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause])
		}
		if fin := f.inst("x1").Finalizers; len(fin) != 0 {
			t.Errorf("the release is made and x1 keeps its finalizers %v", fin)
		}
	})

	// x1 has a claim; the failing pass marks it, then its claim's removal is refused once (a conflict), so the pass stops
	// with x1 marked, its claim still there, and its finalizer on. The next pass, y1 still live, removes the claim: x1 has
	// ended alone, its finalizer goes, and the Allocation stays.
	t.Run("it ends alone", func(t *testing.T) {
		refuse := true
		funcs := interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*v1alpha1.Allocation); ok && refuse {
				refuse = false
				return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("allocations").GroupResource(), obj.GetName(), errInjected)
			}
			return c.Update(ctx, obj, opts...)
		}}
		mdx, mdy := shMD("md-x"), shMD("md-y")
		f := newShFix(t, &funcs, mdx, mdy, shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning, shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1"))),
			shInst("x1", mdx, "alloc-a", v1alpha1.InstanceStarting), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceReady))
		if fin := f.inst("x1").Finalizers; len(fin) != 1 || fin[0] != shDrain {
			t.Fatalf("x1 starts with finalizers %v, want [%s]", fin, shDrain)
		}
		p := f.pass("md-x", shT0)
		if err := p.fail(ownInst(t, p, "x1"), p.allocNamed("alloc-a"), v1alpha1.ReasonQualificationFailed, "the health check failed"); !apierrors.IsConflict(err) {
			t.Fatalf("the failing pass returned %v, want the injected conflict on the claim's removal", err)
		}
		x1 := f.inst("x1")
		if x1.Status.Phase != "ended" || x1.Annotations[shEndedAlone] != "alloc-a" {
			t.Fatalf("x1 is %q with mark %q; want ended and marked alloc-a before its claim's removal", x1.Status.Phase, x1.Annotations[shEndedAlone])
		}
		if len(x1.Finalizers) != 1 || x1.Finalizers[0] != shDrain {
			t.Errorf("marked with its claim still in the record, x1's finalizers are %v, want [%s]: it still owes the release", x1.Finalizers, shDrain)
		}
		if got, want := f.alloc("alloc-a").Annotations[shKey], shRecord(shEntry("md-x", "x1"), shEntry("md-y", "y1")); got != want {
			t.Fatalf("the refused removal changed the record to %s, want %s", got, want)
		}

		p = f.pass("md-x", shT0.Add(time.Minute))
		if err := p.instances(); err != nil {
			t.Fatal(err)
		}
		a := f.alloc("alloc-a")
		if !a.DeletionTimestamp.IsZero() || a.Annotations[v1alpha1.AnnotationReleaseCause] != "" || a.Annotations[shKey] != shRecord(shEntry("md-y", "y1")) {
			t.Fatalf("y1 lives: deleting %v, cause %q, record %s; want the Allocation kept, x1's claim gone", !a.DeletionTimestamp.IsZero(), a.Annotations[v1alpha1.AnnotationReleaseCause], a.Annotations[shKey])
		}
		if fin := f.inst("x1").Finalizers; len(fin) != 0 {
			t.Errorf("x1 has ended alone and keeps its finalizers %v", fin)
		}
	})
}

// TestShareRecordAFailureOnAnotherDeploymentsAllocationIsNotKept (HBEP-7, Keep on failure, the shared-Allocation bullet,
// amended 2026-12-30): md-y's y1 fails, on keepOnFailure's Provider, on an Allocation md-x created, when y1 is the only
// Instance living on it (md-x's x1 ended). It isn't kept, since warm placement places md-y's retry only on md-y's own
// Allocations: it is released at once for y1's failure, with no kept mark. Control: the same failure on an Allocation md-y
// created is kept, so it is the creator that decides.
func TestShareRecordAFailureOnAnotherDeploymentsAllocationIsNotKept(t *testing.T) {
	for _, creator := range []string{"md-x", "md-y"} {
		t.Run("created by "+creator, func(t *testing.T) {
			mdx, mdy := shMD("md-x"), shMD("md-y")
			f := newShFix(t, nil, mdx, mdy, shAlloc("alloc-a", creator, v1alpha1.AllocationRunning, shRecord(shEntry("md-y", "y1"))),
				shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded), shInst("y1", mdy, "alloc-a", v1alpha1.InstanceStarting))
			p := f.pass("md-y", shT0)
			p.pvByName = map[string]*providerView{rigProvider: keepOnFailureView()}
			a := p.allocNamed("alloc-a")
			if a == nil {
				t.Fatal("md-y's pass reads no Allocation for y1")
			}
			if err := p.fail(ownInst(t, p, "y1"), a, v1alpha1.ReasonQualificationFailed, "the health check failed"); err != nil {
				t.Fatal(err)
			}
			got := f.alloc("alloc-a")
			if creator == "md-y" {
				if !got.DeletionTimestamp.IsZero() || got.Annotations[kfLitKept] == "" {
					t.Errorf("control, md-y's own Allocation: deleting %v, kept mark %q; want kept after the failure", !got.DeletionTimestamp.IsZero(), got.Annotations[kfLitKept])
				}
				return
			}
			if got.DeletionTimestamp.IsZero() || got.Annotations[v1alpha1.AnnotationReleaseCause] != "Instance y1 failed: QualificationFailed" {
				t.Errorf("md-x's Allocation: deleting %v, cause %q; want released at once, Instance y1 failed: QualificationFailed", !got.DeletionTimestamp.IsZero(), got.Annotations[v1alpha1.AnnotationReleaseCause])
			}
			if m := got.Annotations[kfLitKept]; m != "" {
				t.Errorf("md-x's Allocation carries the kept mark %q for md-y's failure", m)
			}
			if m := f.inst("y1").Annotations[kfLitKept]; m != "" {
				t.Errorf("y1 is marked kept after its failure (%q) on an Allocation md-y did not create", m)
			}
		})
	}
}
