package lifecycle

import (
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

func memShare(cpus *int32, mem string) *v1alpha1.HostShare {
	s := &v1alpha1.HostShare{CPUsPerGPU: cpus}
	if mem != "" {
		q := resource.MustParse(mem)
		s.MemPerGPU = &q
	}
	return s
}

// The host share's sizing (HBEP-4, open question 11; HBEP-7, Provisioning; #834): a value it sets replaces the
// partition's before the QOS caps, one it leaves out is the partition's, a value above the partition's is refused on
// that Provider as an unsupported spec (never clamped), memory is compared as exact quantities, and with no share
// the parameters are exactly today's. The partition gives 16 CPUs and 120Gi per GPU (planProvider).
func TestHostShareSizing(t *testing.T) {
	t.Run("no share is today's sizing, exactly", func(t *testing.T) {
		// Today's values, written out (TestPartitionSizing's): 16 CPUs and 120Gi per GPU, the partition's 48h.
		for _, tc := range []struct {
			gpus, cpus int32
			mem        string
		}{{1, 16, "120Gi"}, {2, 32, "240Gi"}, {4, 64, "480Gi"}} {
			got, err := partitionSizingShare(planProvider(), tc.gpus, 1, nil, nil)
			if err != nil || got.GPUs != tc.gpus || got.CPUsPerTask != tc.cpus || got.Memory.Cmp(resource.MustParse(tc.mem)) != 0 || got.TimeLimit != "48h0m0s" {
				t.Fatalf("%d GPUs: %+v (%v), want %d CPUs, %s", tc.gpus, got, err, tc.cpus, tc.mem)
			}
		}
	})
	for _, tc := range []struct {
		name     string
		gpus     int32
		share    *v1alpha1.HostShare
		cpuCap   *int32
		wantCPUs int32
		wantMem  string
	}{
		{"cpusPerGpu 2 on 2 GPUs, the partition's memory", 2, memShare(i32(2), ""), nil, 4, "240Gi"},
		{"memPerGpu 64Gi on 2 GPUs, the partition's CPUs", 2, memShare(nil, "64Gi"), nil, 32, "128Gi"},
		{"both on 1 GPU", 1, memShare(i32(3), "40Gi"), nil, 3, "40Gi"},
		{"equal to the partition, written in another unit", 1, memShare(i32(16), "122880Mi"), nil, 16, "120Gi"},
		{"a QOS CPU cap still binds a lowered request", 2, memShare(i32(2), ""), i32(3), 3, "240Gi"},
		{"a QOS CPU cap above the lowered request doesn't bind", 2, memShare(i32(2), ""), i32(8), 4, "240Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv := planProvider()
			if tc.cpuCap != nil {
				pv.limits = v1alpha1.QOSLimits{MaxCPUsPerUser: tc.cpuCap, From: map[string]string{v1alpha1.LimitMaxCPUsPerUser: "example-qos"}}
			}
			got, err := partitionSizingShare(pv, tc.gpus, 1, nil, tc.share)
			if err != nil {
				t.Fatal(err)
			}
			if got.CPUsPerTask != tc.wantCPUs || got.Memory.Cmp(resource.MustParse(tc.wantMem)) != 0 {
				t.Fatalf("sized %d CPUs, %s; want %d, %s", got.CPUsPerTask, got.Memory.String(), tc.wantCPUs, tc.wantMem)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		share *v1alpha1.HostShare
		want  string
	}{
		{"cpusPerGpu above the partition", memShare(i32(17), ""), "resources.cpusPerGpu 17 is above partition gpu-part's cpusPerGpu 16"},
		{"memPerGpu above the partition", memShare(nil, "121Gi"), "resources.memPerGpu 121Gi is above partition gpu-part's memPerGpu 120Gi"},
		{"memPerGpu 120Gi plus one byte", memShare(nil, "128849018881"), "is above partition gpu-part's memPerGpu 120Gi"},
	} {
		t.Run("refused: "+tc.name, func(t *testing.T) {
			_, err := partitionSizingShare(planProvider(), 1, 1, nil, tc.share)
			var u *unsupported
			if !errors.As(err, &u) || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "Provider helios-gpu") {
				t.Fatalf("error %v, want an unsupported spec naming %q and the Provider", err, tc.want)
			}
		})
	}
}

// hostSharePass is a pass of a deployment with the given host share over the given allowed Providers, with one live
// Instance on each Provider named in hosting.
func hostSharePass(share *v1alpha1.HostShare, pvs []*providerView, hosting ...string) (*pass, *MemoryRecorder) {
	p, rec := crashPass(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC), nil)
	p.md.Spec.Instances = 1
	p.md.Spec.Resources = share
	p.providers = pvs
	for i, prov := range hosting {
		p.insts = append(p.insts, &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{
			Name: "in-" + prov, UID: types.UID("u-" + prov + string(rune('a'+i))), Labels: map[string]string{v1alpha1.LabelProvider: prov}}})
	}
	return p, rec
}

func shareProvider(name string, cpus int32) *providerView {
	pv := planProvider()
	pv.name = name
	pv.partition.CPUsPerGPU = i32(cpus)
	pv.hasClass = true // a batch Provider of the deployment's class, so usable unless a test sets a problem
	return pv
}

// specUnsupported is the pass's SpecUnsupported messages.
func specUnsupported(p *pass) []string {
	var out []string
	for _, d := range p.degraded {
		if d.reason == v1alpha1.ReasonSpecUnsupported {
			out = append(out, d.message)
		}
	}
	return out
}

func narrowedEvents(rec *MemoryRecorder) []RecordedEvent {
	var out []RecordedEvent
	for _, e := range rec.Events() {
		if e.Code == v1alpha1.EventReasonHostShareNarrowed {
			out = append(out, e)
		}
	}
	return out
}

// The every-pass check (HBEP-7, Provisioning: a host share above the profile): with no allowed Provider's partition
// fitting, the deployment is Degraded with SpecUnsupported at once, whether or not an Instance needs placing; while
// one fits it is not; a hosting Provider that stops fitting while another fits raises HostShareNarrowed, naming the
// Provider and both values, once each time it stops fitting; an ended or zero-instance deployment, or one with no
// host share, is not judged.
func TestHostShareEveryPass(t *testing.T) {
	share := memShare(i32(4), "")
	t.Run("no allowed Provider fits: SpecUnsupported at once, naming the values", func(t *testing.T) {
		p, rec := hostSharePass(share, []*providerView{shareProvider("a", 2), shareProvider("b", 3)}, "a")
		p.checkHostShare()
		if su := specUnsupported(p); len(su) != 1 || !strings.Contains(su[0], "cpusPerGpu 4 is above partition gpu-part's cpusPerGpu 2") || p.specErr != "" {
			t.Fatalf("degraded %+v, specErr %q; want one SpecUnsupported naming both values, and no specErr (the pass goes on)", p.degraded, p.specErr)
		}
		if n := len(narrowedEvents(rec)); n != 0 {
			t.Fatalf("%d HostShareNarrowed events with no Provider left that fits; SpecUnsupported says it", n)
		}
	})
	t.Run("one allowed Provider fits: no SpecUnsupported", func(t *testing.T) {
		p, _ := hostSharePass(share, []*providerView{shareProvider("a", 2), shareProvider("b", 4)})
		p.checkHostShare()
		if p.specErr != "" || len(p.degraded) != 0 {
			t.Fatalf("specErr %q, degraded %+v", p.specErr, p.degraded)
		}
	})
	t.Run("a Provider whose partition can't be read is neither", func(t *testing.T) {
		unknown := shareProvider("u", 8)
		unknown.partition = v1alpha1.PartitionProfile{}
		p, _ := hostSharePass(share, []*providerView{shareProvider("a", 2), unknown})
		p.checkHostShare()
		if len(specUnsupported(p)) != 1 {
			t.Fatalf("a Provider with no partition counted as fitting: %+v", p.degraded)
		}
	})
	t.Run("ended, zero instances, or no share: not judged", func(t *testing.T) {
		for name, mut := range map[string]func(*pass){
			"shut down":   func(p *pass) { p.shutdown = true },
			"instances 0": func(p *pass) { p.md.Spec.Instances = 0 },
			"no share":    func(p *pass) { p.md.Spec.Resources = nil },
		} {
			p, _ := hostSharePass(share, []*providerView{shareProvider("a", 2)}, "a")
			mut(p)
			p.checkHostShare()
			if p.specErr != "" || len(p.degraded) != 0 {
				t.Errorf("%s: specErr %q", name, p.specErr)
			}
		}
	})
	t.Run("a hosting Provider narrowed while another fits: one event, again only after it fits again", func(t *testing.T) {
		r := &Reconciler{Recorder: &MemoryRecorder{}}
		pass := func(aCPUs int32) (*pass, *MemoryRecorder) {
			p, _ := hostSharePass(share, []*providerView{shareProvider("a", aCPUs), shareProvider("b", 8)}, "a")
			p.r = r
			return p, r.Recorder.(*MemoryRecorder)
		}
		p, rec := pass(2)
		p.checkHostShare()
		ev := narrowedEvents(rec)
		if len(ev) != 1 || !ev[0].Warning || ev[0].Type != eventDegraded || ev[0].Name != p.md.Name ||
			!strings.Contains(ev[0].Message, "Provider a") || !strings.Contains(ev[0].Message, "cpusPerGpu 4 is above partition gpu-part's cpusPerGpu 2") || !strings.Contains(ev[0].Message, "go to b") {
			t.Fatalf("events %+v", ev)
		}
		if len(p.degraded) != 0 {
			t.Fatalf("Degraded while b fits: %+v", p.degraded)
		}
		p, rec = pass(2)
		p.checkHostShare()
		if n := len(narrowedEvents(rec)); n != 1 {
			t.Fatalf("a second pass, still narrowed: %d events, want still 1", n)
		}
		p, rec = pass(8) // a fits again
		p.checkHostShare()
		p, rec = pass(2) // and stops fitting again
		p.checkHostShare()
		if n := len(narrowedEvents(rec)); n != 2 {
			t.Fatalf("narrowed again after fitting: %d events, want 2", n)
		}
	})
	t.Run("a narrowed Provider that hosts nothing raises nothing", func(t *testing.T) {
		p, rec := hostSharePass(share, []*providerView{shareProvider("a", 2), shareProvider("b", 8)}, "b")
		p.checkHostShare()
		if n := len(narrowedEvents(rec)); n != 0 {
			t.Fatalf("%d events", n)
		}
	})
}

// setPartitionCPUs rewrites the rig's partition's cpusPerGpu.
func (rg *rig) setPartitionCPUs(cpus int32) {
	rg.t.Helper()
	var prof v1alpha1.PlatformProfile
	if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProfile}, &prof); err != nil {
		rg.t.Fatal(err)
	}
	prof.Spec.Partitions[0].CPUsPerGPU = &cpus
	if err := rg.c.Update(rg.ctx, &prof); err != nil {
		rg.t.Fatal(err)
	}
}

// Through the whole controller (the fake Slurm rig): a deployment with spec.resources cpusPerGpu 4 on a partition
// of 16 is submitted with 4 CPUs for its one GPU and the partition's memory; when the profile is lowered to 2 under
// it, the next passes make it Degraded with SpecUnsupported, naming both values, while its Allocation and Instance
// keep serving and nothing more is submitted; when the profile is raised again, the condition clears. It fails a
// check run only when an Instance is placed, which a serving deployment never reaches.
func TestHostShareOnTheRig(t *testing.T) {
	rg := newRig(t)
	md := mdSpec("md")
	md.Spec.Resources = memShare(i32(4), "")
	rg.create(md)
	rg.until(5*time.Minute, 10*time.Second, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
	allocs := rg.allocations("md")
	if len(allocs) != 1 || allocs[0].Spec.ForProvider.Batch.CPUsPerTask != 4 || allocs[0].Spec.ForProvider.Batch.Memory.Cmp(resource.MustParse("120Gi")) != 0 {
		t.Fatalf("allocations %+v, want one with 4 CPUs and 120Gi", allocs)
	}
	subs := rg.submissions()

	rg.setPartitionCPUs(2)
	rg.run(time.Minute, 10*time.Second)
	c := provisionDegraded(rg, "md")
	if c.Status != metav1.ConditionTrue || c.Reason != v1alpha1.ReasonSpecUnsupported || !strings.Contains(c.Message, "cpusPerGpu 4 is above partition") || !strings.Contains(c.Message, "cpusPerGpu 2") {
		t.Fatalf("Degraded = %s/%s (%s), want True/SpecUnsupported naming both values", c.Status, c.Reason, c.Message)
	}
	if rg.readyCount("md") != 1 || len(rg.allocations("md")) != 1 || rg.submissions() != subs {
		t.Fatalf("while SpecUnsupported: %d ready, %d Allocations, %d submissions (was %d); want the running one to serve on and nothing new", rg.readyCount("md"), len(rg.allocations("md")), rg.submissions(), subs)
	}

	rg.setPartitionCPUs(16)
	rg.run(time.Minute, 10*time.Second)
	if c := provisionDegraded(rg, "md"); c.Status == metav1.ConditionTrue && c.Reason == v1alpha1.ReasonSpecUnsupported {
		t.Fatalf("after the profile was raised again: still %s (%s)", c.Reason, c.Message)
	}
}

// The narrowed set holds only the deployments narrowed now: a recreated deployment (same name, another UID) starts
// afresh, an entry goes when its Providers fit again, and a pass of a deployment that is gone, managed, unserved or
// without a host share forgets it (the reconcile pass calls forget). It fails a set keyed by UID alone, which would
// keep a deleted deployment's entry for ever.
func TestNarrowedSetHoldsOnlyWhatIsNarrowedNow(t *testing.T) {
	var n narrowedSet
	key := types.NamespacedName{Namespace: "ns", Name: "md"}
	if !n.mark(key, "uid-1", "a") || n.mark(key, "uid-1", "a") {
		t.Fatal("a Provider marked twice reported new twice, or not at all")
	}
	if !n.mark(key, "uid-2", "a") {
		t.Fatal("a recreated deployment (another UID) kept the old one's mark")
	}
	n.keepOnly(key, "uid-2", map[string]bool{})
	if n.size() != 0 {
		t.Fatalf("an entry whose Providers all fit again kept: %d", n.size())
	}
	n.mark(key, "uid-2", "a")
	n.forget(key)
	if n.size() != 0 {
		t.Fatalf("forget kept %d", n.size())
	}
	p, _ := hostSharePass(memShare(i32(4), ""), []*providerView{shareProvider("a", 2), shareProvider("b", 8)}, "a")
	p.key = key
	p.checkHostShare()
	if p.r.narrowed.size() != 1 {
		t.Fatalf("a narrowed hosting Provider not remembered: %d", p.r.narrowed.size())
	}
	p.md.Spec.Resources = nil
	p.checkHostShare()
	if p.r.narrowed.size() != 0 {
		t.Fatalf("a deployment without a host share kept its entry: %d", p.r.narrowed.size())
	}
}

// noProvider: a Provider that refused only the host share doesn't make the deployment SpecUnsupported while another
// allowed Provider's partition fits it but can't take the Instance now (unusable): that one's own condition
// (ProviderUnavailable) stands. With no partition fitting, the refusal is SpecUnsupported, as for a GPU count. It
// fails a noProvider that counts every sizing refusal alike.
func TestHostShareRefusalIsUnsupportedOnlyWhenNothingFits(t *testing.T) {
	setup := func(bCPUs int32) *pass {
		a, b := shareProvider("a", 2), shareProvider("b", bCPUs)
		b.problem = "Provider b is not Ready"
		p, _ := hostSharePass(memShare(i32(4), ""), []*providerView{a, b})
		p.r.Config.FrontConfigured = true
		p.sizingRefused = map[string]string{"a": "resources.cpusPerGpu 4 is above partition gpu-part's cpusPerGpu 2 on Provider a"}
		p.hostShareRefused = map[string]bool{"a": true}
		return p
	}
	p := setup(8) // b fits, but is not usable
	p.noProvider()
	if su := specUnsupported(p); len(su) != 0 || p.specErr != "" {
		t.Fatalf("SpecUnsupported %v while b's partition fits: b's own condition must stand", su)
	}
	p = setup(2) // nothing fits
	p.noProvider()
	if su := specUnsupported(p); len(su) == 0 || p.specErr == "" {
		t.Fatalf("no SpecUnsupported with no partition fitting: %+v", p.degraded)
	}
}

// The reconcile pass's own steps forget the narrowed entry: forgetNarrowedIfUnjudged for a deployment that is gone
// or managed, judgeHostShare for one whose spec fails checkServed. It fails a pass that keeps those entries.
func TestThePassForgetsTheNarrowedEntry(t *testing.T) {
	key := types.NamespacedName{Namespace: "ns", Name: "md"}
	narrowed := func(p *pass) *pass {
		p.key = key
		p.r.narrowed.mark(key, p.md.UID, "a")
		return p
	}
	for name, mut := range map[string]func(*pass){
		"gone": func(p *pass) { p.md = nil; p.forgetNarrowedIfUnjudged() },
		"managed": func(p *pass) {
			p.md.Spec.Source.Managed = &v1alpha1.ManagedCatalogEntry{}
			p.forgetNarrowedIfUnjudged()
		},
		"a spec that fails checkServed": func(p *pass) {
			p.specErr = "a data-parallel-size above 1"
			p.judgeHostShare()
		},
	} {
		p, _ := hostSharePass(memShare(i32(4), ""), []*providerView{shareProvider("a", 2), shareProvider("b", 8)}, "a")
		narrowed(p)
		mut(p)
		if n := p.r.narrowed.size(); n != 0 {
			t.Errorf("%s: the narrowed entry kept (%d)", name, n)
		}
	}
	p, _ := hostSharePass(memShare(i32(4), ""), []*providerView{shareProvider("a", 2), shareProvider("b", 8)}, "a")
	narrowed(p)
	p.forgetNarrowedIfUnjudged()
	if p.r.narrowed.size() != 1 {
		t.Error("a served deployment's entry forgotten by forgetNarrowedIfUnjudged")
	}
}
