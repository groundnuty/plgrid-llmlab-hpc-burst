package lifecycle

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// The rows of HBEP-7's Test plan "A fresh Provider plans from its first wait, or the default" (amended 2026-12-29;
// #834). The expected times are worked out by hand.

func freshAlloc(name, provider, job string, submit, start time.Time, queued bool) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1alpha1.LabelProvider: provider}}}
	if queued {
		a.Annotations = map[string]string{v1alpha1.AnnotationQueuedSuccessor: "primary-x"}
	}
	s, st := metav1.NewTime(submit), metav1.NewTime(start)
	a.Status.AtProvider.JobID, a.Status.AtProvider.SubmitTime, a.Status.AtProvider.StartTime = job, &s, &st
	return a
}

// A started Allocation's own wait counts while the Provider's status does not yet hold its job; once it does, it is
// not counted twice; a queued successor's pend never counts; an Allocation on another Provider, or one not started,
// adds nothing. It fails a plan from the status alone, and one that counts a queued successor's pend.
func TestPlanningWaitsCountTheOwnWait(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	pv := &providerView{name: "sano", prov: &v1alpha1.Provider{}}
	p := &pass{allocs: map[string]*v1alpha1.Allocation{
		"a-own":    freshAlloc("a-own", "sano", "101", t0, t0.Add(20*time.Minute), false),
		"a-queued": freshAlloc("a-queued", "sano", "102", t0, t0.Add(5*time.Hour), true),
		"a-other":  freshAlloc("a-other", "helios", "103", t0, t0.Add(3*time.Hour), false),
	}}
	p.allocs["a-pending"] = &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a-pending", Labels: map[string]string{v1alpha1.LabelProvider: "sano"}}}
	waits := p.planningWaits(pv)
	if len(waits) != 1 || waits[0].JobID != "101" || waits[0].Wait() != 20*time.Minute {
		t.Fatalf("waits %+v, want the own 20 min wait of job 101 alone", waits)
	}
	if w, observed := planningWait(waits); w != 20*time.Minute || !observed {
		t.Errorf("planning wait %s, observed %t; want 20 min, observed", w, observed)
	}
	pv.prov.Status.QueueWaits = []v1alpha1.QueueWait{{JobID: "101", SubmitTime: metav1.NewTime(t0), StartTime: metav1.NewTime(t0.Add(20 * time.Minute))}}
	if got := p.planningWaits(pv); len(got) != 1 {
		t.Errorf("waits %+v once the status holds job 101, want it once", got)
	}
	delete(p.allocs, "a-own")
	pv.prov.Status.QueueWaits = nil
	if w, observed := planningWait(p.planningWaits(pv)); w != time.Hour || observed {
		t.Errorf("only a queued successor's pend: planning wait %s, observed %t; want the 1 h default, not observed", w, observed)
	}
}

// Hedging never takes the default for an observed wait: with no wait known, a missing primary's hedge time is its
// deadline (its creation plus handoverMargin) and a replacement's is its deadline minus the margin, whatever the
// margin against the 1 h default, a 3 h margin included. With an observed wait over the time left, the member is
// predicted late (now). It fails a default that predicts every member on a fresh Provider late, and one that bounds
// the expected start at "at most" the deadline, which gives creation + 1 h under a 3 h margin.
func TestHedgeTimeNeverTakesTheDefaultForAnObservedWait(t *testing.T) {
	now := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	for _, margin := range []time.Duration{30 * time.Minute, 3 * time.Hour} {
		deadline := now.Add(margin) // a missing primary created now
		if got := hedgeTimeOf(now, nil, nil, deadline, margin, false); !got.Equal(deadline) {
			t.Errorf("margin %s, missing primary, no wait: hedge time %s, want its deadline %s", margin, got.Format(time.TimeOnly), deadline.Format(time.TimeOnly))
		}
		rdeadline := now.Add(6 * time.Hour)
		if got := hedgeTimeOf(now, &now, nil, rdeadline, margin, true); !got.Equal(rdeadline.Add(-margin)) {
			t.Errorf("margin %s, replacement, no wait: hedge time %s, want deadline minus margin %s", margin, got.Format(time.TimeOnly), rdeadline.Add(-margin).Format(time.TimeOnly))
		}
	}
	long := planWaits(120) // an observed 2 h wait against a 30 min margin: predicted late
	if got := hedgeTimeOf(now, &now, long, now.Add(30*time.Minute), 30*time.Minute, false); !got.Equal(now) {
		t.Errorf("an observed wait over the time left: hedge time %s, want now", got.Format(time.TimeOnly))
	}
}

// A fresh Provider (its status holds no wait at any pass, as when its write lags the Allocation's start) and a 72 h
// lease: the primary's job waited 20 min, so its replacement is planned from that own wait, at the drain start minus
// (20 min + start-to-ready + margin), and until then exactly one Allocation exists. It fails a plan at the primary's
// start (two GPUs for the whole lease) and a plan from no wait.
func TestAFreshProviderPlansFromThePrimarysOwnWait(t *testing.T) {
	rg := newRig(t, withMaxTime(72*time.Hour))
	rg.batch.Enqueue(pfake.Script{QueueWait: 20 * time.Minute})
	rg.create(mdSpec("md"))
	fresh := func() { hoSetWaits(rg) }
	for end := rg.clock.Now().Add(2 * time.Hour); rg.clock.Now().Before(end); {
		fresh()
		startStep(rg, "md", time.Minute)
		if n := len(rg.allocations("md")); n > 1 {
			t.Fatalf("at %s: %d Allocations, want the primary alone: no replacement at its start", rg.clock.Now().Format(time.TimeOnly), n)
		}
	}
	if rg.readyCount("md") != 1 {
		t.Fatal("the primary is not ready after 2 h")
	}
	a := rg.allocations("md")[0]
	in := rg.instances("md")[0]
	pv := rg.passOf("md").pvOf(in.Labels)
	ds, ok := rg.passOf("md").drainStart(&in, pv)
	if !ok || a.Status.AtProvider.StartTime == nil {
		t.Fatal("no drain start or job start")
	}
	s2r := startToReady(rg.md("md"), pv.class)
	due := ds.Add(-(20*time.Minute + s2r + pv.settings.handoverMargin))
	for rg.clock.Now().Before(due.Add(-10 * time.Minute)) {
		fresh()
		rg.clock.Advance(min(30*time.Minute, due.Add(-10*time.Minute).Sub(rg.clock.Now())))
		rg.Step()
		if n := len(rg.allocations("md")); n > 1 {
			t.Fatalf("at %s: %d Allocations, want the primary alone until %s", rg.clock.Now().Format(time.RFC3339), n, due.Format(time.RFC3339))
		}
	}
	for end := due.Add(10 * time.Minute); rg.clock.Now().Before(end) && len(rg.allocations("md")) < 2; {
		fresh()
		startStep(rg, "md", 30*time.Second)
	}
	if n := len(rg.allocations("md")); n != 2 {
		t.Errorf("%d Allocations by %s, want the replacement planned from the own 20 min wait at %s", n, rg.clock.Now().Format(time.RFC3339), due.Format(time.RFC3339))
	}
}
