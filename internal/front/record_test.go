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

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/balancer"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/clock"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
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

// recFix is a router on the harness's fake clock with the record's writer over a fake clientset. The front does not
// hold its Lease until hold is called.
type recFix struct {
	t        *testing.T
	h        *harness
	cs       *kubefake.Clientset
	w        *recordWriter
	run      string
	outcomes chan error
	pokes    atomic.Int64 // the writes that fell due, counted as they fall due, on the clock's goroutine
	logs     *syncBuffer
}

// emptyRecordConfigMap is the ConfigMap as the launcher creates it: no data.
func emptyRecordConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: recordNS, Name: recordName}}
}

func newRecFix(t *testing.T, withConfigMap bool) *recFix {
	t.Helper()
	h := newHarness(t, nil)
	cs := kubefake.NewSimpleClientset()
	if withConfigMap {
		if _, err := cs.CoreV1().ConfigMaps(recordNS).Create(context.Background(), emptyRecordConfigMap(), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	f := &recFix{t: t, h: h, cs: cs, run: newRunID(), outcomes: make(chan error, 64), logs: &syncBuffer{}}
	f.w = newRecordWriter(cs, h.clk, slog.New(slog.NewTextHandler(f.logs, nil)), f.run, h.router.lease.held, h.router.routingEntries)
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

// hold makes the front hold its Lease, as the keeper does when it takes it: the Lease reference, then its word.
func (f *recFix) hold() {
	f.h.router.lease.set(true, "lease-uid")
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
	f := newRecFix(t, true)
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
	kclk := clock.NewFake(t0) // the keeper's own clock, so its beats are told apart from the writer's timers
	k := newLeaseKeeper(f.cs, kclk, &MemoryRecorder{}, h.router.lease, discardLog(), f.run)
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
