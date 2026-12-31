package lifecycle

// A device that overflowed keeps its judgement when the claim held there leaves first (HBEP-259, phase 1, When the job
// doesn't fit what was claimed; the science agent's ruling on PR D2, #259 comment 8262305682: "the refusal record
// written before the first claim leaves"). Every share record is literal JSON (sfClaim); every refusal record is read
// back by encoding/json; every expected value is written out: two claims of 24Gi sum to 48Gi, above the 40,960 MiB the
// agent registers for the one GPU.

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// soWrites is the order of the writes a row watches: "refusal" for a share refusal record's create, "record" for an
// Update of alloc-a that changes its share record.
type soWrites struct {
	mu  sync.Mutex
	log []string
}

func (w *soWrites) add(s string) { w.mu.Lock(); defer w.mu.Unlock(); w.log = append(w.log, s) }

func (w *soWrites) String() string { w.mu.Lock(); defer w.mu.Unlock(); return strings.Join(w.log, ",") }

// soFix is sfObjects' fixture over a fake client whose writes are logged in w.
func soFix(t *testing.T, w *soWrites, objs ...client.Object) *shFix {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	funcs := interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if cr, ok := obj.(*appsv1.ControllerRevision); ok && strings.HasPrefix(cr.Name, "share-refused-") {
				w.add("refusal")
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if a, ok := obj.(*v1alpha1.Allocation); ok && a.Name == "alloc-a" {
				var cur v1alpha1.Allocation
				if err := c.Get(ctx, client.ObjectKeyFromObject(a), &cur); err == nil && cur.Annotations[shKey] != a.Annotations[shKey] {
					w.add("record")
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	}
	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.ModelDeployment{}, &v1alpha1.Instance{}, &v1alpha1.Allocation{}).WithInterceptorFuncs(funcs).Build()
	clock := pfake.NewClock(shT0)
	dir := t.TempDir()
	r := &Reconciler{Client: c, Reader: c, Clock: clock, Recorder: &MemoryRecorder{},
		Backend: &Backend{Reader: c, Clock: clock, CredentialsDir: dir}, Config: d3Config(dir)}
	return &shFix{t: t, c: c, r: r}
}

// soRefusal is a share refusal record's data as this file reads it.
type soRefusal struct {
	Kind          string `json:"kind"`
	RegisteredMiB int64  `json:"registeredMiB"`
	Allocation    string `json:"allocation"`
	AllocationUID string `json:"allocationUID"`
	Position      int32  `json:"position"`
	KeptUID       string `json:"keptUID"`
	Instance      string `json:"instance"`
}

func soRefusals(t *testing.T, f *shFix) []soRefusal {
	t.Helper()
	var list appsv1.ControllerRevisionList
	if err := f.c.List(context.Background(), &list, client.InNamespace(rigNS), client.MatchingLabels{"hpcburst.groundnuty.github.io/record": "share-refused"}); err != nil {
		t.Fatal(err)
	}
	var out []soRefusal
	for _, rec := range list.Items {
		var r soRefusal
		if err := json.Unmarshal(rec.Data.Raw, &r); err != nil {
			t.Fatalf("refusal record %s: %v", rec.Name, err)
		}
		out = append(out, r)
	}
	return out
}

// TestAMemberIsNeverListedLateAfterAnOverflow: x1's and z1's confirmed claims, 24Gi each on GPU 0, can't both be held by
// the 40,960 MiB the job's agent registered, so only x1, the first, is held, and the Backend lists x1 alone. Before
// md-z's own pass has judged z1, x1's claim leaves the record: by x1's own end (endAlone), or as a spent claim, its
// Instance gone (removeUnusable). z1's claim alone would fit 40,960 MiB, but the device has overflowed: the refusal
// record, naming alloc-a's UID, position 0 and x1's UID as the claim held, is written BEFORE the update that removes x1's
// claim, so the Backend still lists nothing for z1, and md-z's pass (md-z declares a share, so it reads the records for
// its placement) ends z1 with ShareDoesNotFit: no member is listed after the first list began.
func TestAMemberIsNeverListedLateAfterAnOverflow(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(o *sfObjs)
		// leave makes x1's claim leave the record, by md-x's own pass.
		leave func(t *testing.T, f *shFix)
	}{
		{"x1 ends, and its own end removes its claim (endAlone)",
			func(o *sfObjs) {
				et := metav1.NewTime(shT0.Add(-30 * time.Second))
				o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			},
			func(t *testing.T, f *shFix) {
				if err := f.pass("md-x", shT0).instances(); err != nil {
					t.Fatal(err)
				}
			}},
		{"x1 is gone, and its spent claim is removed (removeUnusable)",
			func(o *sfObjs) { o.x1 = nil },
			func(t *testing.T, f *shFix) {
				if err := f.pass("md-x", shT0).cleanRecords(); err != nil {
					t.Fatal(err)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := sfObjects(0, 0)
			o.mdz.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-x"}}
			o.mdz.Spec.Resources = memShare(i32(4), "32Gi")
			sfInstructed(o.x1, sfAgent)
			sfInstructed(o.z1, sfAgent)
			x1UID := o.x1.UID
			tc.edit(o)
			objs := []client.Object{o.mdx, o.mdz, o.a, o.z1, o.id}
			if o.x1 != nil {
				objs = append(objs, o.x1)
			}
			w := &soWrites{}
			f := soFix(t, w, objs...)
			c := o.caller(sfAgent)
			sfRegister(t, f, c, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
			tc.leave(t, f)
			if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-z/z1" {
				t.Fatalf("the record holds %q after x1's claim left, want md-z/z1", got)
			}
			rs := soRefusals(t, f)
			if len(rs) != 1 || rs[0].Kind != "memory" || rs[0].RegisteredMiB != 40960 || rs[0].Allocation != "alloc-a" ||
				rs[0].AllocationUID != string(o.a.UID) || rs[0].Position != 0 || rs[0].KeptUID != string(x1UID) || rs[0].Instance != "z1" {
				t.Fatalf("refusal records %+v; want one: memory, 40960 MiB, alloc-a by its UID %s, position 0, x1's UID %s held, z1 found", rs, o.a.UID, x1UID)
			}
			if got := w.String(); got != "refusal,record" {
				t.Errorf("the writes ran %q, want the refusal record before the record's update: refusal,record", got)
			}
			if d := sfDesired(t, f, c); len(d.Instances) != 0 {
				t.Errorf("the desired state lists %d Instances after x1's claim left, want none: z1 was never held, and is never listed late", len(d.Instances))
			}
			if err := f.pass("md-z", shT0).instances(); err != nil {
				t.Fatal(err)
			}
			if got := f.inst("z1"); got.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
				t.Errorf("z1 ended %q (%s), want ShareDoesNotFit: the device overflowed with x1 held", got.Status.EndReason, got.Status.Phase)
			}
		})
	}
}

// TestARecordedOverflowIsNeverRecordedAgain: x1, the claim held when alloc-a's device overflowed, has left; its refusal
// record, written then (literal JSON: keptUID x1's, gpuMemory 80Gi), names alloc-a and position 0. z1's and w1's claims
// are left, 48Gi on the 40,960 MiB registered, and md-w, which declares no share and so reads no record for placement,
// ends w1 and removes its claim. Its pass finds the device overflowing as judged now (z1 first), reads the records,
// finds the device's, and writes no second one, which would name z1 as held: one record stays, and the Backend lists
// nothing for z1, never held.
func TestARecordedOverflowIsNeverRecordedAgain(t *testing.T) {
	t.Run("a deployment without a share", func(t *testing.T) { roNeverAgain(t, false) })
	t.Run("a deployment with a share, which read the records before another pass wrote the device's", func(t *testing.T) { roNeverAgain(t, true) })
}

// roNeverAgain is TestARecordedOverflowIsNeverRecordedAgain's row; with shared, md-w declares a share, so its pass reads
// the namespace's records when it observes, and the device's record is written after that, before it removes w1's claim.
func roNeverAgain(t *testing.T, shared bool) {
	o := sfObjects(0, 0)
	mdw := shMD("md-w")
	if shared {
		mdw.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-x", "md-z"}}
		mdw.Spec.Resources = memShare(i32(4), "32Gi")
	}
	w1 := shInst("w1", mdw, "alloc-a", v1alpha1.InstanceEnded)
	sfInstructed(o.z1, sfAgent)
	x1UID := o.x1.UID
	o.a.Annotations[shKey] = `[` + sfClaim("md-z", "z1", 0, o.z1.UID) + `,` + sfClaim("md-w", "w1", 0, w1.UID) + `]`
	w1.Annotations = map[string]string{apsJoined: string(o.a.UID)}
	rec := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "share-refused-0123456789abcdef", Namespace: rigNS,
		Labels: map[string]string{"hpcburst.groundnuty.github.io/record": "share-refused", v1alpha1.LabelProvider: rigProvider}}, Revision: 1,
		Data: runtime.RawExtension{Raw: []byte(`{"kind":"memory","provider":"` + rigProvider + `","partition":"gpu-part","gpuMemory":"80Gi","registeredMiB":40960,` +
			`"allocation":"alloc-a","allocationUID":"` + string(o.a.UID) + `","keptUID":"` + string(x1UID) + `","instance":"z1"}`)}}
	w := &soWrites{}
	objs := []client.Object{o.mdx, o.mdz, mdw, o.a, o.z1, w1, o.id}
	if !shared {
		objs = append(objs, rec)
	}
	f := soFix(t, w, objs...)
	c := o.caller(sfAgent)
	sfRegister(t, f, c, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
	p := f.pass("md-w", shT0)
	if shared {
		if err := f.c.Create(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.instances(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-z/z1" {
		t.Fatalf("the record holds %q after w1's claim left, want md-z/z1", got)
	}
	if rs := soRefusals(t, f); len(rs) != 1 || rs[0].KeptUID != string(x1UID) {
		t.Errorf("refusal records %+v; want the one written when the device overflowed, x1's UID held", rs)
	}
	if d := sfDesired(t, f, c); len(d.Instances) != 0 {
		t.Errorf("the desired state lists %d Instances, want none: z1 was not held when the device overflowed", len(d.Instances))
	}
}
