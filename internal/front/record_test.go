package front

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/balancer"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/clock"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/inventory"
)

// HBEP-5, Request path, The routing record (amended 2026-12-29, #834): "The front publishes its view in the ConfigMap
// hpcburst-front-routing in hpcburst-system, which the launcher creates (HBEP-11): for each Instance it watches,
// {namespace, uid, name, deployment, member, eligible, paused, reason}, where reason, when it is not an eligible member,
// is the first that holds of this fixed list, in this order: [...]. It also holds the front's run ID [...] and the time it
// was written. The front writes the record only while it holds that Lease: at once when it takes it, then when the view
// changes, debounced about 2 s, and at least every 5 minutes; [...] a failed write is logged and made again at the next
// change or refresh." Every record here is made by the router from its real view (Router.Update, ReportConnect) and
// written by the real writer into client-go's fake clientset, on the front's fake clock: no write is made by hand and no
// test sleeps. The ConfigMap's name and namespace, the debounce and the refresh are the HBEP's, typed here.

const (
	recordNS   = "hpcburst-system"
	recordName = "hpcburst-front-routing"
)

// recFix is a router on the harness's fake clock with the record's writer over a fake clientset. Unless a test gives the
// writer a Lease keeper's check of the hold (newRecFixWith), the hold is the test's: the front does not hold its Lease
// until hold is called.
type recFix struct {
	t        *testing.T
	h        *harness
	cs       *kubefake.Clientset
	w        *recordWriter
	run      string
	held     atomic.Bool // the test's hold, when no keeper's is given
	outcomes chan error
	pokes    atomic.Int64 // the writes that fell due, counted as they fall due, on the clock's goroutine
	logs     *syncBuffer
}

// heldFunc is the writer's check of the hold (leaseKeeper.heldContext).
type heldFunc = func(context.Context) (context.Context, func(), string, bool)

// emptyRecordConfigMap is the ConfigMap as the launcher creates it: no data.
func emptyRecordConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: recordNS, Name: recordName}}
}

func newRecFix(t *testing.T, withConfigMap bool) *recFix {
	t.Helper()
	return newRecFixWith(t, withConfigMap, nil)
}

// newRecFixWith is newRecFix whose writer checks the hold with what held makes of the fixture (a keeper's heldContext);
// nil is the test's own hold (recFix.hold).
func newRecFixWith(t *testing.T, withConfigMap bool, held func(f *recFix) heldFunc) *recFix {
	t.Helper()
	h := newHarness(t, nil)
	cs := kubefake.NewSimpleClientset()
	if withConfigMap {
		if _, err := cs.CoreV1().ConfigMaps(recordNS).Create(context.Background(), emptyRecordConfigMap(), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	f := &recFix{t: t, h: h, cs: cs, run: newRunID(), outcomes: make(chan error, 64), logs: &syncBuffer{}}
	check := f.testHold
	if held != nil {
		check = held(f)
	}
	f.w = newRecordWriter(cs, h.clk, slog.New(slog.NewTextHandler(f.logs, nil)), check, h.router.routingEntries)
	f.w.written = func(err error) { f.outcomes <- err }
	f.w.onPoke = func() { f.pokes.Add(1) }
	h.router.mu.Lock()
	h.router.onRecord = f.w.changed
	h.router.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.w.run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return f
}

// testHold is the test's own hold: held, with a context that only the write's end cancels, and the fixture's run ID.
func (f *recFix) testHold(parent context.Context) (context.Context, func(), string, bool) {
	if !f.held.Load() {
		return nil, nil, "", false
	}
	ctx, cancel := context.WithCancel(parent)
	return ctx, cancel, f.run, true
}

// hold makes the front hold its Lease, as the keeper does when it takes it: the hold, then its word.
func (f *recFix) hold() {
	f.held.Store(true)
	f.w.taken()
}

// outcome waits for the next write that fell due, and returns its outcome.
func (f *recFix) outcome() error {
	f.t.Helper()
	select {
	case err := <-f.outcomes:
		return err
	case <-time.After(10 * time.Second):
		f.t.Fatal("no write followed")
		return nil
	}
}

// noOutcome says no write is pending or in progress: every write that fell due has reported.
func (f *recFix) noOutcome(what string) {
	f.t.Helper()
	select {
	case err := <-f.outcomes:
		f.t.Fatalf("%s: a write was made (%v), want none", what, err)
	default:
	}
}

// record reads the ConfigMap and decodes its record.
func (f *recFix) record() routingrecord.Record {
	f.t.Helper()
	cm, err := f.cs.CoreV1().ConfigMaps(recordNS).Get(context.Background(), recordName, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	r, err := routingrecord.Decode(cm.Data[routingrecord.DataKey])
	if err != nil {
		f.t.Fatalf("the ConfigMap's record: %v (data %v)", err, cm.Data)
	}
	return r
}

// configMapWrites counts the fake clientset's ConfigMap requests of a verb.
func (f *recFix) configMapWrites(verb string) int {
	n := 0
	for _, a := range f.cs.Actions() {
		if a.GetResource().Resource == "configmaps" && a.GetVerb() == verb {
			n++
		}
	}
	return n
}

// entry finds an Instance's entry by name.
func entryOf(t *testing.T, r routingrecord.Record, name string) routingrecord.Entry {
	t.Helper()
	for _, e := range r.Instances {
		if e.Name == name {
			return e
		}
	}
	t.Fatalf("the record has no entry for %s: %+v", name, r.Instances)
	return routingrecord.Entry{}
}

// recWorld adds to the harness the Providers, profiles and deployments the table below uses: Provider p on a batch
// profile, pm on a managed one, pnop naming a profile that does not exist, pbad on a profile whose drain window is no
// duration, and pother, which md does not select; md-bound has an invalid load bound; mm is managed.
func recWorld(h *harness) {
	h.profile("batch", v1alpha1.PlatformBatch, "", "")
	h.profile("managed", v1alpha1.PlatformManaged, "", "")
	h.profile("badwin", v1alpha1.PlatformBatch, "not a duration", "")
	for _, p := range [][2]string{{"p", "batch"}, {"pm", "managed"}, {"pnop", "absent"}, {"pbad", "badwin"}, {"pother", "batch"}} {
		h.batchProvider(p[0], p[1])
	}
	h.servedMD("md", "m", 1, "p", "pm", "pnop", "pbad")
	bound := h.servedMD("md-bound", "m2", 1, "p")
	tight := v1alpha1.LoadFactor("0.5")
	bound.Spec.Routing = &v1alpha1.Routing{LoadBound: &v1alpha1.LoadBound{Tight: &tight}}
	h.managedMD("mm", "m3", "llmlab", "m3")
}

// recInstance adds an Instance of md on provider, registered unless noTransport, and lets edit change it.
func recInstance(h *harness, md, name, provider string, o instanceOpts, noTransport bool, edit func(*v1alpha1.Instance)) types.UID {
	uid := h.instance(md, name, provider, nil, "", o)
	if !noTransport {
		h.trans.Set(uid, "127.0.0.1:9")
	}
	if edit != nil {
		edit(h.inst(uid))
	}
	return uid
}

// One Instance per reason of HBEP-5's list, and Instances where two hold, each with its entry as the HBEP says it: the
// first of the list that holds wins, also where the code that decides membership tests the two in the other order. The
// expected entries are written by hand from the HBEP. Every entry also has the reason empty exactly when it is an
// eligible member.
func TestTheRecordHoldsTheFirstReasonOfHBEP5sListForEachInstance(t *testing.T) {
	f := newRecFix(t, true)
	h := f.h
	recWorld(h)
	ready := instanceOpts{}
	deleting := func(in *v1alpha1.Instance) {
		in.DeletionTimestamp = &metav1.Time{Time: t0}
		in.Finalizers = []string{"example.test/hold"}
	}
	unreachable := func(in *v1alpha1.Instance) {
		in.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionAgentUnreachable, Status: metav1.ConditionTrue}}
	}
	noHealthy := func(in *v1alpha1.Instance) { in.Status.HealthyWorkers = ptr.To(int32(0)) }
	noOwner := func(in *v1alpha1.Instance) { in.OwnerReferences = nil }
	past := instanceOpts{leaseEnd: t0.Add(time.Minute)} // the default drain window is longer than a minute

	recInstance(h, "md", "eligible", "p", ready, false, nil)
	recInstance(h, "md", "deleting", "p", ready, false, deleting)
	recInstance(h, "md", "ended", "p", instanceOpts{phase: v1alpha1.InstanceEnded}, false, nil)
	recInstance(h, "md", "draining", "p", instanceOpts{phase: v1alpha1.InstanceDraining}, false, nil)
	recInstance(h, "mm", "switched-to-managed", "p", ready, false, nil)
	recInstance(h, "md", "deployment-deleted", "p", ready, false, noOwner)
	recInstance(h, "md", "no-lease-end", "p", instanceOpts{noLeaseEnd: true}, false, nil)
	recInstance(h, "md", "provider-unknown", "nosuch", ready, false, nil)
	recInstance(h, "md", "provider-managed", "pm", ready, false, nil)
	recInstance(h, "md", "profile-missing", "pnop", ready, false, nil)
	recInstance(h, "md", "not-selected", "pother", ready, false, nil)
	recInstance(h, "md", "drain-not-computable", "pbad", ready, false, nil)
	recInstance(h, "md", "past-drain", "p", past, false, nil)
	recInstance(h, "md-bound", "bad-bound", "p", ready, false, nil)
	recInstance(h, "md", "not-ready", "p", instanceOpts{phase: v1alpha1.InstanceStarting}, false, nil)
	recInstance(h, "md", "not-registered", "p", ready, true, nil)
	recInstance(h, "md", "agent-unreachable", "p", ready, false, unreachable)
	recInstance(h, "md", "no-healthy-worker", "p", ready, false, noHealthy)
	recInstance(h, "md", "paused", "p", ready, false, nil)
	// Two reasons at once.
	recInstance(h, "md", "deleting-and-ended", "p", instanceOpts{phase: v1alpha1.InstanceEnded}, false, deleting)
	recInstance(h, "md", "not-selected-and-past-drain", "pother", past, false, nil) // the code tests the drain start first
	recInstance(h, "md-bound", "bad-bound-and-no-lease-end", "p", instanceOpts{noLeaseEnd: true}, false, nil)
	recInstance(h, "md", "draining-and-deployment-deleted", "p", instanceOpts{phase: v1alpha1.InstanceDraining}, false, noOwner)
	recInstance(h, "md", "not-ready-and-not-registered", "p", instanceOpts{phase: v1alpha1.InstanceStarting}, true, nil)
	recInstance(h, "md", "unreachable-and-not-registered", "p", ready, true, unreachable)
	recInstance(h, "md", "no-healthy-worker-and-paused", "p", ready, false, noHealthy)
	recInstance(h, "md-bound", "bad-bound-and-not-ready", "p", instanceOpts{phase: v1alpha1.InstanceStarting}, false, nil)
	h.apply()
	for _, key := range []string{"ns/paused", "ns/no-healthy-worker-and-paused"} {
		for range h.cfg.PauseAfterFailures {
			h.router.ReportConnect(key, true)
		}
	}
	f.hold()
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	r := f.record()

	type want struct {
		member, eligible, paused bool
		reason                   string
	}
	for name, w := range map[string]want{
		"eligible":             {true, true, false, ""},
		"deleting":             {false, false, false, "deleting"},
		"ended":                {false, false, false, "ended"},
		"draining":             {false, false, false, "draining"},
		"switched-to-managed":  {false, false, false, "no_served_deployment"},
		"deployment-deleted":   {false, false, false, "no_served_deployment"},
		"no-lease-end":         {false, false, false, "no_lease_end"},
		"provider-unknown":     {false, false, false, "provider_unknown_or_managed"},
		"provider-managed":     {false, false, false, "provider_unknown_or_managed"},
		"profile-missing":      {false, false, false, "profile_missing"},
		"not-selected":         {false, false, false, "provider_not_selected"},
		"drain-not-computable": {false, false, false, "drain_start_not_computable"},
		"past-drain":           {false, false, false, "past_drain_start"},
		"bad-bound":            {false, false, false, "invalid_load_bound"},
		"not-ready":            {false, false, false, "not_ready"},
		"not-registered":       {false, false, false, "not_registered"},
		"agent-unreachable":    {true, false, false, "agent_unreachable"},
		"no-healthy-worker":    {true, false, false, "no_healthy_worker"},
		"paused":               {true, false, true, "paused"},

		"deleting-and-ended":              {false, false, false, "deleting"},
		"not-selected-and-past-drain":     {false, false, false, "provider_not_selected"},
		"bad-bound-and-no-lease-end":      {false, false, false, "no_lease_end"},
		"draining-and-deployment-deleted": {false, false, false, "draining"},
		"not-ready-and-not-registered":    {false, false, false, "not_ready"},
		"unreachable-and-not-registered":  {false, false, false, "not_registered"},
		"no-healthy-worker-and-paused":    {true, false, true, "no_healthy_worker"},
		"bad-bound-and-not-ready":         {false, false, false, "invalid_load_bound"},
	} {
		e := entryOf(t, r, name)
		got := want{e.Member, e.Eligible, e.Paused, string(e.Reason)}
		if got != w {
			t.Errorf("%s: member %v eligible %v paused %v reason %q, want %+v", name, e.Member, e.Eligible, e.Paused, e.Reason, w)
		}
	}
	for _, e := range r.Instances {
		if (e.Reason == "") != (e.Member && e.Eligible) {
			t.Errorf("%s: reason %q with member %v eligible %v: the reason is empty exactly for an eligible member", e.Name, e.Reason, e.Member, e.Eligible)
		}
		if e.Namespace != "ns" || e.UID == "" {
			t.Errorf("%s: namespace %q uid %q", e.Name, e.Namespace, e.UID)
		}
	}
	if e := entryOf(t, r, "eligible"); e.Deployment != "md" || e.UID != string(h.snap.Instances[0].UID) {
		t.Errorf("the eligible Instance's entry %+v: want deployment md and its UID", e)
	}
	if e := entryOf(t, r, "switched-to-managed"); e.Deployment != "mm" {
		t.Errorf("an Instance of a deployment switched to managed names %q, want its deployment mm", e.Deployment)
	}
	if e := entryOf(t, r, "deployment-deleted"); e.Deployment != "" {
		t.Errorf("an Instance with no deployment names %q, want none", e.Deployment)
	}
	if len(r.Instances) != len(h.snap.Instances) {
		t.Errorf("%d entries for %d watched Instances", len(r.Instances), len(h.snap.Instances))
	}
	if !slices.IsSortedFunc(r.Instances, func(a, b routingrecord.Entry) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	}) {
		t.Error("the entries are not sorted by namespace and name")
	}
	// The router's own eligibility agrees: the eligible one routes, the paused one is not eligible in its group.
	h.router.mu.Lock()
	g := h.router.groups["ns/md"]
	h.router.mu.Unlock()
	only := func(key string) balancer.Match { return func(m string, _ balancer.Attrs) bool { return m == key } }
	if !g.HasEligible(only("ns/eligible")) || g.HasEligible(only("ns/paused")) || g.HasEligible(only("ns/agent-unreachable")) {
		t.Error("the router's group disagrees with the record about the eligible, the paused or the unreachable Instance")
	}
}

// At once when it takes the Lease: the real keeper's take is followed by a write with no time passing, carrying the
// run ID the keeper wrote on the Lease. While a renewal fails the front does not hold the Lease, and a change of the
// view is not written; the renewal that holds it again writes at once, with the view of that moment.
func TestTheRecordIsWrittenAtOnceWhenTheLeaseIsTakenAndOnlyWhileItIsHeld(t *testing.T) {
	kclk := clock.NewFake(t0) // the keeper's own clock, so its beats are told apart from the writer's timers
	var kept *leaseKeeper
	f := newRecFixWith(t, true, func(f *recFix) heldFunc {
		kept = newLeaseKeeper(f.cs, kclk, &MemoryRecorder{}, f.h.router.lease, discardLog(), f.run)
		return kept.heldContext
	})
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()

	var mu sync.Mutex
	failing := false
	f.cs.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return true, nil, errors.New("the API server is away")
		}
		return false, nil, nil
	})
	k := kept
	k.onTake = f.w.taken
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); k.run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	beat := func() {
		errWaitFor(t, "the keeper to wait for its next beat", func() bool { return kclk.Pending() == 1 })
		kclk.Advance(10 * time.Second)
	}

	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	r := f.record()
	l, err := f.cs.CoordinationV1().Leases(recordNS).Get(context.Background(), "front", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Run != f.run || l.Annotations[runAnnotation] != f.run {
		t.Errorf("the record's run ID %q, the Lease's %q, want both this run's %q", r.Run, l.Annotations[runAnnotation], f.run)
	}
	if !r.Written.Equal(t0) {
		t.Errorf("the record was written at %s, want at once, %s: no time passed on the front's clock", r.Written, t0)
	}
	if e := entryOf(t, r, "a"); !e.Eligible {
		t.Errorf("entry %+v, want eligible", e)
	}

	mu.Lock()
	failing = true
	mu.Unlock()
	beat()
	errWaitFor(t, "the front to see it does not hold the Lease", func() bool { return !h.router.lease.held() })
	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); !errors.Is(err, errNotHeld) {
		t.Fatalf("the write while the Lease is not held: %v, want none made (errNotHeld)", err)
	}
	if e := entryOf(t, f.record(), "a"); !e.Eligible {
		t.Errorf("a change was written while the front did not hold its Lease: %+v", e)
	}
	updates := f.configMapWrites("update")

	mu.Lock()
	failing = false
	mu.Unlock()
	beat() // the renewal holds the Lease again
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	if e := entryOf(t, f.record(), "a"); e.Eligible || e.Reason != routingrecord.NotReady {
		t.Errorf("after the Lease is held again the entry is %+v, want the change written: not ready", e)
	}
	if n := f.configMapWrites("update"); n != updates+1 {
		t.Errorf("%d updates after the Lease was held again, want one more than %d", n, updates)
	}
}

// A change is written once its debounce of 2 s has passed, not before, and changes that come while it waits make one
// write between them. A rebuild that changes nothing in the record writes nothing.
func TestAChangeIsWrittenAfterItsDebounceAndChangesTogetherMakeOneWrite(t *testing.T) {
	f := newRecFix(t, true)
	h := f.h
	recWorld(h)
	a := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	b := recInstance(h, "md", "b", "p", instanceOpts{}, false, nil)
	h.apply()
	f.hold()
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	pokes := f.pokes.Load()

	h.inst(a).Status.Phase = v1alpha1.InstanceStarting
	h.apply() // the first change, at t0
	h.clk.Advance(time.Second)
	h.inst(b).Status.Phase = v1alpha1.InstanceStarting
	h.apply() // the second, 1 s later
	h.clk.Advance(time.Second - time.Nanosecond)
	if n := f.pokes.Load(); n != pokes {
		t.Fatalf("%d writes fell due before the debounce of the first change passed, want none", n-pokes)
	}
	f.noOutcome("before the debounce passed")
	h.clk.Advance(time.Nanosecond)
	if n := f.pokes.Load(); n != pokes+1 {
		t.Fatalf("%d writes fell due when the debounce passed, want one", n-pokes)
	}
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	r := f.record()
	if ea, eb := entryOf(t, r, "a"), entryOf(t, r, "b"); ea.Reason != routingrecord.NotReady || eb.Reason != routingrecord.NotReady {
		t.Errorf("after the debounce: a %+v, b %+v, want both changes in the one write", ea, eb)
	}
	if !r.Written.Equal(t0.Add(2 * time.Second)) {
		t.Errorf("written at %s, want %s", r.Written, t0.Add(2*time.Second))
	}

	// A rebuild whose record is the same arms nothing.
	pokes = f.pokes.Load()
	h.router.Refresh()
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if n := f.pokes.Load(); n != pokes {
		t.Errorf("%d writes fell due after rebuilds that changed nothing, want none", n-pokes)
	}
	f.noOutcome("after rebuilds that changed nothing")
}

// With no change, the record is written again every 5 minutes, its write time moving on.
func TestTheRecordIsWrittenAtLeastEveryFiveMinutes(t *testing.T) {
	f := newRecFix(t, true)
	h := f.h
	recWorld(h)
	recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	f.hold()
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		pokes := f.pokes.Load()
		h.clk.Advance(5*time.Minute - time.Nanosecond)
		if n := f.pokes.Load(); n != pokes {
			t.Fatalf("refresh %d: a write fell due before 5 minutes passed", i)
		}
		f.noOutcome("before the refresh")
		h.clk.Advance(time.Nanosecond)
		if err := f.outcome(); err != nil {
			t.Fatal(err)
		}
		if w := f.record().Written; !w.Equal(t0.Add(time.Duration(i) * 5 * time.Minute)) {
			t.Errorf("refresh %d written at %s, want %s", i, w, t0.Add(time.Duration(i)*5*time.Minute))
		}
	}
}

// A failed write is logged, never retried at once, and made again at the next change or the next refresh. The front
// never creates the ConfigMap, absent as it is before a launcher that makes it: its role has no create.
func TestAFailedWriteIsLoggedAndMadeAgainAtTheNextChangeOrRefresh(t *testing.T) {
	f := newRecFix(t, false)
	h := f.h
	recWorld(h)
	a := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	f.hold()
	if err := f.outcome(); err == nil || !apierrors.IsNotFound(errors.Unwrap(err)) {
		t.Fatalf("the write with no ConfigMap: %v, want its not-found", err)
	}
	if !strings.Contains(f.logs.String(), "the routing record was not written") {
		t.Errorf("the failure was not logged: %q", f.logs.String())
	}
	if n := f.configMapWrites("create"); n != 0 {
		t.Errorf("the front created a ConfigMap (%d creates): it must not", n)
	}
	pokes := f.pokes.Load()
	h.clk.Advance(routingrecord.Debounce)
	if n := f.pokes.Load(); n != pokes {
		t.Errorf("the failed write was made again at once (%d), want at the next change or refresh", n-pokes)
	}
	f.noOutcome("with no change")

	// The launcher creates the ConfigMap; the next change writes it.
	if _, err := f.cs.CoreV1().ConfigMaps(recordNS).Create(context.Background(), emptyRecordConfigMap(), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.inst(a).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); err != nil {
		t.Fatalf("the write at the next change: %v", err)
	}
	if e := entryOf(t, f.record(), "a"); e.Reason != routingrecord.NotReady {
		t.Errorf("entry %+v, want the change", e)
	}

	// An update that fails is made again at the next refresh.
	var mu sync.Mutex
	failing := true
	f.cs.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return true, nil, errors.New("the API server is away")
		}
		return false, nil, nil
	})
	h.clk.Advance(routingrecord.RefreshEvery)
	if err := f.outcome(); err == nil {
		t.Fatal("the refresh's update succeeded, want its failure")
	}
	mu.Lock()
	failing = false
	mu.Unlock()
	h.clk.Advance(routingrecord.RefreshEvery)
	if err := f.outcome(); err != nil {
		t.Fatalf("the next refresh: %v", err)
	}
	if w := f.record().Written; !w.Equal(h.clk.Now()) {
		t.Errorf("written at %s, want the second refresh's %s", w, h.clk.Now())
	}
	if n := f.configMapWrites("create"); n != 1 {
		t.Errorf("%d creates of a ConfigMap, want the one the test made as the launcher: the front never creates it", n)
	}
}

// Run draws one run ID per start, and the record it writes carries the ID that its Lease carries; a second start draws
// another, and its record and its Lease both carry the new one.
func TestRunWritesTheRecordWithTheRunIDOfItsLease(t *testing.T) {
	cs := kubefake.NewSimpleClientset(emptyRecordConfigMap())
	dir := t.TempDir()
	keys := filepath.Join(dir, "keys.json")
	writeMode600(t, keys, `{"keys":[{"id":"k","key":"client-key"}]}`)
	start := func() (string, string) {
		t.Helper()
		var front *Front
		var once sync.Once
		ready := make(chan struct{})
		o := Options{
			Config:  Config{ClientKeysFile: keys, UsageDir: filepath.Join(dir, "usage")}.WithDefaults(),
			Dynamic: fakeWatchClient(), Kube: cs, Recorder: &MemoryRecorder{}, Log: discardLog(),
			ClientListener: kernelListener(t), DialHomeListener: kernelListener(t),
			Ready: func(f *Front) { once.Do(func() { front = f; close(ready) }) },
		}
		ctx, cancel := context.WithCancel(context.Background())
		ran := make(chan error, 1)
		go func() { ran <- Run(ctx, o) }()
		<-ready
		var rec routingrecord.Record
		var lease *coordinationv1.Lease
		errWaitFor(t, "the record of this run", func() bool {
			cm, err := cs.CoreV1().ConfigMaps(recordNS).Get(context.Background(), recordName, metav1.GetOptions{})
			if err != nil {
				return false
			}
			r, err := routingrecord.Decode(cm.Data[routingrecord.DataKey])
			if err != nil || r.Run != front.RunID {
				return false
			}
			rec = r
			lease, err = cs.CoordinationV1().Leases(recordNS).Get(context.Background(), "front", metav1.GetOptions{})
			return err == nil
		})
		cancel()
		if err := <-ran; err != nil {
			t.Fatalf("Run: %v", err)
		}
		return rec.Run, lease.Annotations[runAnnotation]
	}
	rec1, lease1 := start()
	rec2, lease2 := start()
	if rec1 != lease1 || rec2 != lease2 {
		t.Errorf("record and Lease carry %q and %q in the first run, %q and %q in the second: want the same ID in each", rec1, lease1, rec2, lease2)
	}
	if rec1 == rec2 {
		t.Errorf("both starts drew the run ID %q", rec1)
	}
}

// keeperFix is a recFix whose writer checks the hold of a real Lease keeper on the harness's own clock, driven beat by beat
// by the test (beat), never by its loop. leases is the keeper's clientset: the writer's, or one of its own.
func keeperFix(t *testing.T, ownLeases bool) (*recFix, *leaseKeeper, *kubefake.Clientset) {
	t.Helper()
	var k *leaseKeeper
	var leases *kubefake.Clientset
	f := newRecFixWith(t, true, func(f *recFix) heldFunc {
		leases = f.cs
		if ownLeases {
			leases = kubefake.NewSimpleClientset()
		}
		k = newLeaseKeeper(leases, f.h.clk, &MemoryRecorder{}, f.h.router.lease, discardLog(), f.run)
		return k.heldContext
	})
	k.onTake = f.w.taken
	return f, k, leases
}

// switchable is a reactor that answers err while it is on, and passes the request on otherwise.
type switchable struct {
	mu  sync.Mutex
	err error
}

func (s *switchable) set(err error) { s.mu.Lock(); s.err = err; s.mu.Unlock() }

func (s *switchable) react(clienttesting.Action) (bool, runtime.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return true, nil, s.err
	}
	return false, nil, nil
}

func (f *recFix) leaseRun(leases *kubefake.Clientset) string {
	f.t.Helper()
	l, err := leases.CoordinationV1().Leases(recordNS).Get(context.Background(), "front", metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	return l.Annotations[runAnnotation]
}

// inventoryRouting is what hpcburst inventory makes of the ConfigMap and the Lease the front left, at now: the lister of
// internal/inventory over a client that holds those two objects as they are.
func (f *recFix) inventoryRouting(leases *kubefake.Clientset, now time.Time) inventory.Fact {
	f.t.Helper()
	cm, err := f.cs.CoreV1().ConfigMaps(recordNS).Get(context.Background(), recordName, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	l, err := leases.CoordinationV1().Leases(recordNS).Get(context.Background(), "front", metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(s); err != nil {
			f.t.Fatal(err)
		}
	}
	cm.ResourceVersion, l.ResourceVersion = "", ""
	r := ctrlfake.NewClientBuilder().WithScheme(s).WithObjects(cm, l).Build()
	inv, err := inventory.List(context.Background(), r, inventory.Options{Namespace: "ns"}, now)
	if err != nil {
		f.t.Fatalf("the inventory: %v", err)
	}
	return inv.RoutingRecord
}

// HBEP-5, Request path, The routing record, amended 2026-12-29 (#899): the run ID is drawn "at each start and at each
// retake of its Lease after losing it". After a loss and a retake, the Lease carries a new ID from the write that retakes
// it; while the record written before the loss is still there (here the next write fails), the inventory reads it as
// another run's, "not known"; the next write carries the new ID, and the record is current again.
func TestARetakeAfterALossDrawsANewRunIDAndTheRecordBeforeTheLossIsAnotherRuns(t *testing.T) {
	f, k, leases := keeperFix(t, false)
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	leaseFail, mapFail := &switchable{}, &switchable{}
	f.cs.PrependReactor("update", "leases", leaseFail.react)
	f.cs.PrependReactor("update", "configmaps", mapFail.react)
	ctx := context.Background()

	k.beat(ctx) // the first take, at t0: the start's run ID
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	if r := f.record(); r.Run != f.run || f.leaseRun(leases) != f.run {
		t.Fatalf("after the first take the record's run ID is %q and the Lease's %q, want the start's %q", r.Run, f.leaseRun(leases), f.run)
	}
	if rr := f.inventoryRouting(leases, h.clk.Now()); rr.IsUnknown() {
		t.Fatalf("the inventory says %v after the first write, want the record current", rr)
	}

	leaseFail.set(errors.New("the API server is away"))
	h.clk.Advance(10 * time.Second)
	k.beat(ctx) // the renewal fails: the Lease is lost
	leaseFail.set(nil)
	mapFail.set(errors.New("the API server is away"))
	h.clk.Advance(10 * time.Second)
	k.beat(ctx) // the retake, and its write at once, which fails
	if err := f.outcome(); err == nil {
		t.Fatal("the write after the retake succeeded, want it to fail here")
	}
	retaken := f.leaseRun(leases)
	if retaken == f.run || len(retaken) != 32 {
		t.Fatalf("after the retake the Lease carries the run ID %q, want a new one (the start's was %q)", retaken, f.run)
	}
	if r := f.record(); r.Run != f.run {
		t.Fatalf("the record holds %q, want the one written before the loss, %q", r.Run, f.run)
	}
	rr := f.inventoryRouting(leases, h.clk.Now())
	if !rr.IsUnknown() || !strings.Contains(rr.String(), "another run") {
		t.Errorf("the inventory reads the record before the loss as %v, want not known: another run", rr)
	}

	mapFail.set(nil)
	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	if r := f.record(); r.Run != retaken {
		t.Errorf("the next record carries %q, want the retake's %q", r.Run, retaken)
	}
	if rr := f.inventoryRouting(leases, h.clk.Now()); rr.IsUnknown() {
		t.Errorf("the inventory says %v after the retake's record, want it current", rr)
	}
}

// The hold ends at the last take or renewal plus the Lease's 30 s, on the front's clock: while a renewal stalls, the
// front writes until then and not after (#899, Carbon's major 3).
func TestAStalledRenewalStopsTheWriterAtTheHoldsEnd(t *testing.T) {
	f, k, leases := keeperFix(t, true) // the Lease's own clientset: the fake holds its lock while a reactor stalls
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	ctx := context.Background()
	k.beat(ctx) // the take, at t0: held until t0 + 30 s
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	stalled := make(chan struct{})
	var stallOnce sync.Once
	leases.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		stallOnce.Do(func() { close(stalled); <-release }) // the first renewal stalls; the retake after it does not
		return false, nil, nil
	})
	h.clk.Advance(10 * time.Second)
	renewed := make(chan struct{})
	go func() { defer close(renewed); k.beat(ctx) }() // the renewal at t0 + 10 s, which stalls
	<-stalled

	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce) // t0 + 12 s: still held
	if err := f.outcome(); err != nil {
		t.Fatalf("the write inside the hold: %v", err)
	}
	updates := f.configMapWrites("update")
	h.clk.Advance(30*time.Second - 12*time.Second) // t0 + 30 s: the hold has ended
	h.inst(uid).Status.Phase = v1alpha1.InstanceReady
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); !errors.Is(err, errNotHeld) {
		t.Errorf("the write at %s, after the hold ended under a stalled renewal: %v, want none made", h.clk.Now().Sub(t0), err)
	}
	if n := f.configMapWrites("update"); n != updates {
		t.Errorf("%d updates after the hold ended, want none", n-updates)
	}
	// The stalled renewal lands at t0 + 32 s, after the hold it renewed ended: a lapse. The keeper retakes at once, under
	// a new run ID, and the record is written under it.
	close(release)
	<-renewed
	if err := f.outcome(); err != nil {
		t.Fatalf("the write after the retake: %v", err)
	}
	if run, r := f.leaseRun(leases), f.record(); run == f.run || r.Run != run {
		t.Errorf("after the stalled renewal landed late the Lease carries %q and the record %q, want both a new run ID (the start's was %q)", run, r.Run, f.run)
	}
}

// A Lease lost while a write is in flight cancels that write: the beat that loses it cancels the write's context, and the
// update is not sent (with a real client the request is cut; the fake answers a cancelled context too, so the writer's own
// check before the update is what shows it here).
func TestALeaseLostDuringAWriteCancelsIt(t *testing.T) {
	f, k, leases := keeperFix(t, true)
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	ctx := context.Background()
	k.beat(ctx)
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	updates := f.configMapWrites("update")
	var once sync.Once
	leases.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), "front", errors.New("changed under the front"))
	})
	f.cs.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { k.beat(ctx) }) // the write has read the ConfigMap; meanwhile the renewal loses the Lease
		return false, nil, nil
	})
	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); !errors.Is(err, context.Canceled) {
		t.Fatalf("the write during which the Lease was lost: %v, want it cancelled", err)
	}
	if n := f.configMapWrites("update"); n != updates {
		t.Errorf("%d updates sent after the Lease was lost, want none", n-updates)
	}
}

// The write's context ends when the hold does, on the front's clock: a write still in flight when the hold's end passes
// sends no update.
func TestAWriteInFlightWhenTheHoldEndsSendsNoUpdate(t *testing.T) {
	f, k, _ := keeperFix(t, true)
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	k.beat(context.Background()) // held until t0 + 30 s
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	updates := f.configMapWrites("update")
	var once sync.Once
	f.cs.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { h.clk.Advance(time.Minute) }) // the read is answered after the hold has ended
		return false, nil, nil
	})
	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce) // t0 + 2 s: held when the write starts
	if err := f.outcome(); !errors.Is(err, context.Canceled) {
		t.Fatalf("the write in flight when the hold ended: %v, want it cancelled", err)
	}
	if n := f.configMapWrites("update"); n != updates {
		t.Errorf("%d updates sent after the hold ended, want none", n-updates)
	}
}

// "At least every 5 minutes", strictly: the refresh counts from the start of the last attempt, so a write that takes a
// minute does not push the next one to six (#899).
func TestTheRefreshCountsFromTheStartOfTheLastAttempt(t *testing.T) {
	f := newRecFix(t, true)
	h := f.h
	recWorld(h)
	recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	var once sync.Once
	f.cs.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { h.clk.Advance(time.Minute) }) // the first write's read takes a minute
		return false, nil, nil
	})
	f.hold() // the attempt starts at t0
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	pokes := f.pokes.Load()
	h.clk.Advance(5*time.Minute - time.Minute - time.Nanosecond)
	if n := f.pokes.Load(); n != pokes {
		t.Fatalf("a write fell due before 5 minutes from the last attempt's start")
	}
	h.clk.Advance(time.Nanosecond) // t0 + 5 min
	if n := f.pokes.Load(); n != pokes+1 {
		t.Fatalf("no write fell due 5 minutes after the last attempt began (it ended a minute later)")
	}
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
}

// leaseWriteCount counts the creates and updates of the Lease the keeper sent.
func leaseWriteCount(leases *kubefake.Clientset) int {
	n := 0
	for _, a := range leases.Actions() {
		if a.GetResource().Resource == "leases" && (a.GetVerb() == "update" || a.GetVerb() == "create") {
			n++
		}
	}
	return n
}

// slowOnce makes the next request of verb on the Lease take d on the harness's clock: the clock moves on while the API
// server answers it.
func slowOnce(leases *kubefake.Clientset, verb string, clk *clock.Fake, d time.Duration) {
	var once sync.Once
	leases.PrependReactor(verb, "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { clk.Advance(d) })
		return false, nil, nil
	})
}

// #899's delta review: a renewal that lands after the end of the hold it renews is a lapse, not a renewal. The take at t0
// holds until t0 + 30 s; the renewal sent at t0 + 21 s lands at t0 + 31 s. The keeper retakes at once with a new run ID,
// in a second update, and the record is written under it at once (here that write fails, and its attempt is read); until
// a write succeeds the record from before the lapse reads "not known (another run)".
func TestARenewalThatLandsAfterTheHoldEndedIsARetake(t *testing.T) {
	f, k, leases := keeperFix(t, true)
	h := f.h
	recWorld(h)
	uid := recInstance(h, "md", "a", "p", instanceOpts{}, false, nil)
	h.apply()
	ctx := context.Background()
	k.beat(ctx)
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	mapFail := &switchable{}
	var attempted []string
	var amu sync.Mutex
	f.cs.PrependReactor("update", "configmaps", func(a clienttesting.Action) (bool, runtime.Object, error) {
		cm := a.(interface{ GetObject() runtime.Object }).GetObject().(*corev1.ConfigMap)
		if r, err := routingrecord.Decode(cm.Data[routingrecord.DataKey]); err == nil {
			amu.Lock()
			attempted = append(attempted, r.Run)
			amu.Unlock()
		}
		return mapFail.react(a)
	})
	h.clk.Advance(21 * time.Second)
	slowOnce(leases, "update", h.clk, 10*time.Second)
	mapFail.set(errors.New("the API server is away"))
	writes := leaseWriteCount(leases)
	k.beat(ctx) // sent at t0 + 21 s, lands at t0 + 31 s, after the hold ended at t0 + 30 s
	retaken := f.leaseRun(leases)
	if retaken == f.run {
		t.Fatalf("after the late renewal the Lease still carries the run ID from before the lapse, %q", retaken)
	}
	if n := leaseWriteCount(leases) - writes; n != 2 {
		t.Errorf("the beat wrote the Lease %d times, want 2: the late renewal, then the retake", n)
	}
	if err := f.outcome(); err == nil {
		t.Fatal("the record's write after the retake succeeded, want it to fail here")
	}
	amu.Lock()
	last := attempted[len(attempted)-1]
	amu.Unlock()
	if last != retaken {
		t.Errorf("the write after the retake carried the run ID %q, want the retake's %q", last, retaken)
	}
	if rr := f.inventoryRouting(leases, h.clk.Now()); !rr.IsUnknown() || !strings.Contains(rr.String(), "another run") {
		t.Errorf("the record from before the lapse reads %v, want not known: another run", rr)
	}
	mapFail.set(nil)
	h.inst(uid).Status.Phase = v1alpha1.InstanceStarting
	h.apply()
	h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	if r := f.record(); r.Run != retaken {
		t.Errorf("the record carries %q, want the retake's %q", r.Run, retaken)
	}
	if rr := f.inventoryRouting(leases, h.clk.Now()); rr.IsUnknown() {
		t.Errorf("the inventory reads %v after the retake's record, want it current", rr)
	}
}

// drainChange lets the change the world's first build made fall due before the Lease is taken: it is not written, as the
// front holds no Lease yet, so no debounce is left armed to fall due while a slow take moves the clock.
func drainChange(f *recFix) {
	f.t.Helper()
	f.h.clk.Advance(routingrecord.Debounce)
	if err := f.outcome(); !errors.Is(err, errNotHeld) {
		f.t.Fatalf("the change before the take: %v, want no write (errNotHeld)", err)
	}
}

// A take that takes the Lease's whole 30 s lands with its renewTime already stale: it is not held, and the retake follows
// at once under a new run ID, with the record written under it. When the retake lands late too, the front does not hold
// the Lease and writes nothing; the next beat retakes.
func TestATakeOrRenewalThatTakes30SecondsIsNotHeldAndTheRetakeFollows(t *testing.T) {
	t.Run("the retake in time", func(t *testing.T) {
		f, k, leases := keeperFix(t, true)
		recWorld(f.h)
		recInstance(f.h, "md", "a", "p", instanceOpts{}, false, nil)
		f.h.apply()
		drainChange(f)
		slowOnce(leases, "create", f.h.clk, 30*time.Second)
		k.beat(context.Background())
		run := f.leaseRun(leases)
		if run == f.run {
			t.Fatalf("the Lease carries the start's run ID %q after a take that landed late, want a retake's", run)
		}
		if n := leaseWriteCount(leases); n != 2 {
			t.Errorf("%d writes of the Lease, want the late take and the retake", n)
		}
		if err := f.outcome(); err != nil {
			t.Fatal(err)
		}
		if r := f.record(); r.Run != run {
			t.Errorf("the record carries %q, want the retake's %q", r.Run, run)
		}
	})
	t.Run("the retake late too", func(t *testing.T) {
		f, k, leases := keeperFix(t, true)
		recWorld(f.h)
		recInstance(f.h, "md", "a", "p", instanceOpts{}, false, nil)
		f.h.apply()
		drainChange(f)
		slowOnce(leases, "create", f.h.clk, 30*time.Second)
		slowOnce(leases, "update", f.h.clk, 30*time.Second)
		var takes atomic.Int64
		k.onTake = func() { takes.Add(1); f.w.taken() }
		k.beat(context.Background())
		if _, _, _, ok := k.heldContext(context.Background()); ok {
			t.Fatal("the front holds the Lease after a take and a retake that both landed late")
		}
		if n := takes.Load(); n != 0 || f.h.router.lease.held() {
			t.Fatalf("after a take and a retake that both landed late: %d takes told, the Lease reference held %v; want none, and not held", n, f.h.router.lease.held())
		}
		f.noOutcome("after a take and a retake that both landed late")
		lateRun := f.leaseRun(leases)
		f.h.clk.Advance(10 * time.Second)
		k.beat(context.Background()) // the next beat retakes, in time
		if n := takes.Load(); n != 1 {
			t.Errorf("%d takes told after the next beat's retake, want 1", n)
		}
		if err := f.outcome(); err != nil {
			t.Fatal(err)
		}
		run := f.leaseRun(leases)
		if run == f.run || run == lateRun {
			t.Errorf("the next beat's retake carries %q, want a new run ID (the start's %q, the late retake's %q)", run, f.run, lateRun)
		}
		if r := f.record(); r.Run != run {
			t.Errorf("the record carries %q, want the retake's %q", r.Run, run)
		}
	})
}

// A renewal well inside the hold keeps the run ID, writes the Lease once, and makes no write of the record: the lapse rule
// never redraws in healthy operation.
func TestARenewalInsideTheHoldKeepsTheRunIDAndWritesNothingMore(t *testing.T) {
	f, k, leases := keeperFix(t, true)
	recWorld(f.h)
	recInstance(f.h, "md", "a", "p", instanceOpts{}, false, nil)
	f.h.apply()
	k.beat(context.Background())
	if err := f.outcome(); err != nil {
		t.Fatal(err)
	}
	slowOnce(leases, "update", f.h.clk, 5*time.Second) // a renewal that takes 5 s, well inside the hold
	for i := 1; i <= 3; i++ {
		writes, pokes := leaseWriteCount(leases), f.pokes.Load()
		f.h.clk.Advance(10 * time.Second)
		k.beat(context.Background())
		if run := f.leaseRun(leases); run != f.run {
			t.Fatalf("renewal %d: the Lease carries %q, want the run ID kept, %q", i, run, f.run)
		}
		if n := leaseWriteCount(leases) - writes; n != 1 {
			t.Errorf("renewal %d wrote the Lease %d times, want once", i, n)
		}
		if n := f.pokes.Load() - pokes; n != 0 {
			t.Errorf("renewal %d made %d writes of the record fall due, want none", i, n)
		}
		f.noOutcome("after a renewal inside the hold")
	}
}
