package lifecycle

// An Operation and a shared Allocation (HBEP-259, phase 1, Retention; Failures and release: The failure that released
// it; HBEP-10, The report). Every share record is literal JSON under the annotation's literal key (shKey); every plan
// target and outcome message is written out by hand, with opfixture_test.go's times (hard end 13:00, plan at 10:00) and
// shares_test.go's.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// osRecord is a share record holding r1's claim (deployment md) and z1's (deployment md-z), both confirmed.
const osRecord = `[{"deployment":"md","instance":"r1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-r1"},` +
	`{"deployment":"md-z","instance":"z1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-z1"}]`

// osShared is opFixture's serving deployment md, its one Instance r1 ready on alloc-r1, a shared Allocation whose other
// deployment is md-z, with md-z's Instance z1 in phase zPhase and md-z's retention zRetention (nil: md-z is gone).
func osShared(t *testing.T, zPhase v1alpha1.InstancePhase, zRetention *v1alpha1.RetentionPolicy, zGone bool) (*opFixture, *pass) {
	f := newOpFixture(t, 1)
	f.withGlobalPolicy()
	_, a := f.addInstance(instOpts{name: "r1", phase: v1alpha1.InstanceReady, started: true, hardEnd: tp(opHardEnd)})
	a.Annotations = map[string]string{shKey: osRecord}
	z1 := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "z1", Namespace: opNS, UID: "uid-z1"}}
	z1.Spec.AllocationRef.Name = "alloc-r1"
	z1.Status.Phase = zPhase
	var mdz *v1alpha1.ModelDeployment
	if !zGone {
		mdz = &v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Name: "md-z", Namespace: opNS, UID: "uid-md-z"}}
		mdz.Spec.RetentionPolicy = zRetention
	}
	p := f.pass()
	p.shares = map[string]*shareView{"alloc-r1": {others: []*v1alpha1.Instance{z1}, mds: map[string]*v1alpha1.ModelDeployment{"md-z": mdz}}}
	return f, p
}

// TestAPlanFollowsEveryDeploymentOfASharedAllocation: md's End with delete would release alloc-r1 at once by md's own
// retention ("its deployment was deleted"), but alloc-r1 carries a share record: md-z, its other deployment, keeps it by
// its policy until 11:30, so the plan keeps it until then, and its Operation never releases it from under md-z; while
// md-z's Instance z1 lives on it the plan keeps it; and once md-z is gone, every deployment releases it, so the plan
// releases it as before.
func TestAPlanFollowsEveryDeploymentOfASharedAllocation(t *testing.T) {
	keep1130 := &v1alpha1.RetentionPolicy{Mode: v1alpha1.RetentionKeep, Until: opTime(opT0.Add(150 * time.Minute))}
	for _, tc := range []struct {
		name   string
		zPhase v1alpha1.InstancePhase
		zGone  bool
		want   wantTarget
	}{
		{"md-z, whose Instance ended, keeps it until 11:30", v1alpha1.InstanceEnded, false,
			wantTarget{kind: tAlloc, name: "alloc-r1", effect: v1alpha1.PlanEffectKeep, needs: false, rule: litKeep + ", until 2026-11-16T11:30:00Z"}},
		{"md-z's Instance lives on it", v1alpha1.InstanceReady, false,
			wantTarget{kind: tAlloc, name: "alloc-r1", effect: v1alpha1.PlanEffectKeep, needs: false, rule: litKeep + ", while Instance z1 of another deployment lives on it"}},
		{"md-z is gone: every deployment releases it", v1alpha1.InstanceEnded, true,
			wantTarget{kind: tAlloc, name: "alloc-r1", effect: v1alpha1.PlanEffectReleaseStarted, needs: true, rule: litReleaseStarted, cost: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, p := osShared(t, tc.zPhase, keep1130, tc.zGone)
			plan, refusal := p.planOperation(f.request(endOp(true), opAt))
			checkPlan(t, plan, refusal, []wantTarget{
				tc.want,
				{kind: tInst, name: "r1", effect: v1alpha1.PlanEffectDrainLastReady, needs: true, rule: litLastReady, cost: true},
				{kind: tMD, name: "md", effect: v1alpha1.PlanEffectDeleteDeployment, needs: false, rule: litDeleteMD},
			})
		})
	}
}

// osLog is the order of the writes the outcome row watches.
type osLog struct {
	mu  sync.Mutex
	log []string
}

func (l *osLog) add(s string) { l.mu.Lock(); defer l.mu.Unlock(); l.log = append(l.log, s) }

// TestAnOutcomeNamesTheFailureOfAMarkedInstanceWhoseClaimStayed: x1 failed qualification on md-x's shared alloc-a and
// was marked ended-alone while md-z's z1 lived, but its claim's removal never landed; z1 has ended since. md-x's next
// pass makes the release x1 still owes: it writes released-by-failure, alloc-a's UID, on x1 after the release cause and
// before the delete. Once alloc-a is gone x1 owes nothing, and the outcome of an Operation's releasing target alloc-a
// still names x1's failure.
func TestAnOutcomeNamesTheFailureOfAMarkedInstanceWhoseClaimStayed(t *testing.T) {
	mdx, mdz := shMD("md-x"), shMD("md-z")
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
	x1.Status.EndReason = v1alpha1.ReasonQualificationFailed
	x1.Finalizers = []string{v1alpha1.FinalizerDrain}
	x1.Annotations = map[string]string{shEndedAlone: "alloc-a"}
	z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstanceEnded)
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning,
		`[{"deployment":"md-x","instance":"x1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"`+string(x1.UID)+`"}]`)
	l := &osLog{}
	funcs := interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if in, ok := obj.(*v1alpha1.Instance); ok && in.Name == "x1" && in.Annotations["hpcburst.groundnuty.github.io/released-by-failure"] != "" {
				var cur v1alpha1.Instance
				if err := c.Get(ctx, client.ObjectKeyFromObject(in), &cur); err == nil && cur.Annotations["hpcburst.groundnuty.github.io/released-by-failure"] == "" {
					l.add("mark")
				}
			}
			if al, ok := obj.(*v1alpha1.Allocation); ok && al.Name == "alloc-a" && al.Annotations[v1alpha1.AnnotationReleaseCause] != "" {
				l.add("cause")
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*v1alpha1.Allocation); ok {
				l.add("delete")
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
	f := newShFix(t, &funcs, mdx, mdz, a, x1, z1)
	if err := f.pass("md-x", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	if got := f.inst("x1").Annotations["hpcburst.groundnuty.github.io/released-by-failure"]; got != string(a.UID) {
		t.Fatalf("x1's released-by-failure is %q, want alloc-a's UID %s", got, a.UID)
	}
	if got := strings.Join(l.log, ","); got != "cause,mark,delete" {
		t.Errorf("the writes ran %q, want the cause, then x1's mark, then the delete: cause,mark,delete", got)
	}
	// alloc-a goes (its finalizer done); the outcome is read by md-x's next pass.
	st := f.alloc("alloc-a")
	st.Finalizers = nil
	if err := f.c.Update(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	p := f.pass("md-x", shT0.Add(time.Minute))
	if p.allocNamed("alloc-a") != nil {
		t.Fatal("alloc-a is still read by md-x's pass")
	}
	msg, err := p.releasedByMessage(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindAllocation, Name: "alloc-a", UID: a.UID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const want = "released by QualificationFailed: Instance x1 failed, and its failure released the Allocation before the Operation did, so the release cause is the failure's"
	if msg != want {
		t.Errorf("the outcome's message is %q, want %q", msg, want)
	}
}

// TestAnOutcomeNamesAMembersFailureThatReleasedTheTarget: as above, but the marked Instance is md-z's z1, a member on
// md-x's shared alloc-a, and the Operation is md-x's, the creator's, which declares a share. md-z's pass makes the
// release z1 owes, writing released-by-failure on z1; once alloc-a is gone, md-x's outcome of its releasing target
// alloc-a names z1's failure, read from z1's mark.
func TestAnOutcomeNamesAMembersFailureThatReleasedTheTarget(t *testing.T) {
	mdx, mdz := psShared("md-x", "24Gi", "md-z"), psShared("md-z", "24Gi", "md-x")
	mdx.Namespace, mdx.UID, mdz.Namespace, mdz.UID = rigNS, newUID(), rigNS, newUID()
	x1 := shInst("x1", mdx, "alloc-a", v1alpha1.InstanceEnded)
	z1 := shInst("z1", mdz, "alloc-a", v1alpha1.InstanceEnded)
	z1.Status.EndReason = v1alpha1.ReasonQualificationFailed
	z1.Finalizers = []string{v1alpha1.FinalizerDrain}
	a := shAlloc("alloc-a", "md-x", v1alpha1.AllocationRunning,
		`[{"deployment":"md-z","instance":"z1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"`+string(z1.UID)+`"}]`)
	z1.Annotations = map[string]string{shEndedAlone: "alloc-a", apsJoined: string(a.UID)}
	f := newSfFix(t, mdx, mdz, a, x1, z1)
	if err := f.pass("md-z", shT0).instances(); err != nil {
		t.Fatal(err)
	}
	if got := f.inst("z1").Annotations["hpcburst.groundnuty.github.io/released-by-failure"]; got != string(a.UID) {
		t.Fatalf("z1's released-by-failure is %q, want alloc-a's UID %s", got, a.UID)
	}
	st := f.alloc("alloc-a")
	st.Finalizers = nil
	if err := f.c.Update(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	p := f.pass("md-x", shT0.Add(time.Minute))
	msg, err := p.releasedByMessage(v1alpha1.CommittedTarget{Kind: v1alpha1.TargetKindAllocation, Name: "alloc-a", UID: a.UID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const want = "released by QualificationFailed: Instance z1 failed, and its failure released the Allocation before the Operation did, so the release cause is the failure's"
	if msg != want {
		t.Errorf("md-x's outcome message is %q, want %q", msg, want)
	}
}
