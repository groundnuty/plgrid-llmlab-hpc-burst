package lifecycle

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// Fair yielding (beta; HBEP-7, Fair yielding; open question 17; #843). A Provider's fairShare caps our running GPUs on it
// while another user's GPU job has waited longer than othersWaitAfter. Over the cap, one step at a time per Provider: an
// empty Allocation of a deployment that opts in (releaseForFairShare) is released, the one idle longest first; else the
// primary with a ready replacement whose natural drain start is nearest, within earlyHandoverWithin, of a deployment that
// opts in or is ReleaseWhenIdle, drains now. Unknown contention never applies the cap.
//
// Every pass of a ModelDeployment with an Allocation on that Provider decides, under the Provider's lock (slots.go), from
// ONE snapshot of every namespace's Allocations and Instances, the ModelDeployments they name and the unfinished
// Operations, which step comes next: one pure function (fairShareStep) over the same data, so every pass picks the same
// step. Only the owner's pass writes it: the step mark first, under the lock, then the drain or the release once the lock
// is let go. Another pass that picks it requeues the owner and acts on nothing. A step is in progress while a marked
// Allocation's job is Running, so a restarted controller, reading the marks, takes no second one.

// fairShareStale is how old the last good pending-queue read may get before contention is unknown: three of the
// Provider controller's poll intervals (HBEP-7, Fair yielding, Unknown; open question 17 (10)).
const fairShareStale = 3 * v1alpha1.ProviderPollInterval

// fsCap is a Provider's fair-share cap as it applies at one moment.
type fsCap struct {
	max     int32
	within  time.Duration
	waiting int32
	oldest  time.Time
}

// fairShareOf reads pv's cap from its Provider's spec and status alone, with no API read: in force while the last
// good read, fresh, shows another user waiting longer than othersWaitAfter (strictly). stale reports a read that would
// put it in force but is older than fairShareStale: the cap then stands aside (contention is unknown). A setting that
// can't be read (a bad duration), a ContentionUnknown condition that is True, no read yet, or no waiter's time: no cap.
func fairShareOf(pv *providerView, now time.Time) (c fsCap, inForce, stale bool) {
	if pv == nil || pv.prov == nil || pv.prov.Spec.FairShare == nil {
		return fsCap{}, false, false
	}
	fs := pv.prov.Spec.FairShare
	after, err := fs.OthersWaitAfter.AsDuration()
	if err != nil || after <= 0 || fs.MaxGPUsWhileOthersWait < 1 {
		return fsCap{}, false, false
	}
	within := v1alpha1.DefaultEarlyHandoverWithin
	if fs.EarlyHandoverWithin != nil {
		if within, err = fs.EarlyHandoverWithin.AsDuration(); err != nil || within <= 0 {
			return fsCap{}, false, false
		}
	}
	st := pv.prov.Status
	if apimeta.IsStatusConditionTrue(st.Conditions, v1alpha1.ConditionContentionUnknown) {
		return fsCap{}, false, false
	}
	cont := st.Contention
	if cont == nil || cont.OthersWaiting < 1 || cont.OldestWaitingSince == nil {
		return fsCap{}, false, false
	}
	c = fsCap{max: fs.MaxGPUsWhileOthersWait, within: within, waiting: cont.OthersWaiting, oldest: cont.OldestWaitingSince.Time}
	waitedLong := now.Sub(c.oldest) > after
	if now.Sub(cont.ReadTime.Time) > fairShareStale {
		return c, false, waitedLong
	}
	return c, waitedLong, false
}

// fairShareWindowExcluded is the one-off serving window's exclusion (#838): a windowed deployment's primary is never an
// early handover's candidate, whatever its replacement (HBEP-7, Fair yielding, Stated limits); it still counts toward
// the cap.
func fairShareWindowExcluded(md *v1alpha1.ModelDeployment) bool { return windowed(md) }

// releaseForFairShareOf reports whether the deployment's current retention sets releaseForFairShare (read live, as
// releaseWhenUnusable is).
func releaseForFairShareOf(md *v1alpha1.ModelDeployment) bool {
	return md != nil && md.Spec.RetentionPolicy != nil && md.Spec.RetentionPolicy.ReleaseForFairShare
}

// fairShareFreeable reports whether the cap may free the deployment's capacity by an early handover: its retention
// sets releaseForFairShare, or is ReleaseWhenIdle (its own idle limit then releases the drained Allocation, with no
// approval). Under Keep without the field the cap never takes a step on it (open question 17 (11)).
func fairShareFreeable(md *v1alpha1.ModelDeployment) bool {
	return releaseForFairShareOf(md) || (md != nil && md.Spec.RetentionPolicy.EffectiveMode() == v1alpha1.RetentionReleaseWhenIdle)
}

// fsView is what the decision reads, all from one moment under the Provider's lock: the snapshot's Allocations and
// Instances of every namespace, the ModelDeployments they name (by namespace/name; a missing one is gone), and the
// unfinished Operations' committed target UIDs.
type fsView struct {
	allocs []*v1alpha1.Allocation
	insts  []*v1alpha1.Instance
	mds    map[string]*v1alpha1.ModelDeployment
	opUIDs map[types.UID]bool
}

// fsStepKind is the kind of a cap's step.
type fsStepKind int

const (
	fsNone fsStepKind = iota
	fsRelease
	fsHandover
	fsInProgress
)

// fsStep is the decision: the step and its target (the snapshot's objects), the deployment that owns it (namespace/name),
// the running GPUs and how many the cap is over by, and the GPUs held per deployment the cap may not free.
type fsStep struct {
	kind       fsStepKind
	alloc      *v1alpha1.Allocation
	inst       *v1alpha1.Instance
	owner      string
	drainStart time.Time
	running    int32
	over       int32
	unfreeable map[string]int32
}

// allocDeployment is the namespace/name of the ModelDeployment the Allocation belongs to.
func allocDeployment(a *v1alpha1.Allocation) string {
	if a.Spec.ModelDeploymentRef != nil && a.Spec.ModelDeploymentRef.Name != "" {
		return a.Namespace + "/" + a.Spec.ModelDeploymentRef.Name
	}
	return a.Namespace + "/" + a.Labels[v1alpha1.LabelModelDeployment]
}

// onFairShareProvider reports whether the Allocation is one of this controller's on the Provider: its providerConfigRef
// names it. A job of the Provider's login that is not one of our Allocations is never in the snapshot, so it counts
// neither as ours nor as another user's (open question 17 (12)).
func onFairShareProvider(a *v1alpha1.Allocation, provider string) bool {
	return a.Spec.ProviderConfigReference != nil && a.Spec.ProviderConfigReference.Name == provider
}

// fairShareStep decides the next step on provider, whose profile's drain window rules give each primary's natural
// drain start (drainStartOf), at now. It reads only v. Our running GPUs are the GPUs of our Allocations on the Provider
// whose jobs are Running, deleted or not, of every deployment. At or below the cap, or with a step in progress, nothing.
func fairShareStep(v fsView, provider string, c fsCap, now time.Time, drainStartOf func(*v1alpha1.Instance, *v1alpha1.ModelDeployment) (time.Time, bool)) fsStep {
	var s fsStep
	held := map[string]int32{}
	for _, a := range v.allocs {
		if !onFairShareProvider(a, provider) || a.Status.AtProvider.Phase != v1alpha1.AllocationRunning {
			continue
		}
		s.running += allocGPUs(a)
		held[allocDeployment(a)] += allocGPUs(a)
		if a.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
			s.kind, s.alloc, s.owner = fsInProgress, a, allocDeployment(a)
		}
	}
	if s.running <= c.max {
		return fsStep{running: s.running}
	}
	s.over = s.running - c.max
	s.unfreeable = map[string]int32{}
	for key, gpus := range held {
		if md := v.mds[key]; md != nil && !fairShareFreeable(md) {
			s.unfreeable[key] = gpus
		}
	}
	if s.kind == fsInProgress {
		return s
	}
	allocByName := map[string]*v1alpha1.Allocation{}
	for _, a := range v.allocs {
		allocByName[a.Namespace+"/"+a.Name] = a
	}
	// namespace/Allocation name of every live Instance, on the Allocation of that name it is on (boundTo): a joined
	// Instance of an earlier Allocation of the same name doesn't make this one live (HBEP-259, phase 1, The joined mark).
	live := map[string]bool{}
	for _, in := range v.insts {
		key := in.Namespace + "/" + in.Spec.AllocationRef.Name
		if a := allocByName[key]; !ended(in) && (a == nil || boundTo(in, a)) {
			live[key] = true
		}
	}
	// Step 1: an empty Allocation of ours on the Provider, of a deployment whose retention sets releaseForFairShare,
	// never one kept warm or an unfinished Operation's target; the one idle longest first, then by name. Never one with a
	// share record: a shared Allocation is never a step's target, though its GPUs count above (HBEP-259, phase 1, Phase 1
	// excludes; HBEP-7, Fair yielding: "neither step takes an Allocation with a share record").
	var empty []*v1alpha1.Allocation
	for _, a := range v.allocs {
		if !onFairShareProvider(a, provider) || a.Status.AtProvider.Phase != v1alpha1.AllocationRunning || !a.DeletionTimestamp.IsZero() ||
			live[a.Namespace+"/"+a.Name] || keptWarm(a) || v.opUIDs[a.UID] || !releaseForFairShareOf(v.mds[allocDeployment(a)]) || hasShareRecord(a) {
			continue
		}
		empty = append(empty, a)
	}
	sort.Slice(empty, func(i, j int) bool {
		ti, tj := idleSinceOf(empty[i]), idleSinceOf(empty[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return empty[i].Namespace+"/"+empty[i].Name < empty[j].Namespace+"/"+empty[j].Name
	})
	if len(empty) > 0 {
		s.kind, s.alloc, s.owner = fsRelease, empty[0], allocDeployment(empty[0])
		return s
	}
	// Step 2: an early handover. A ready primary on the Provider, not draining, its Allocation Running and not deleted,
	// with a ready replacement (an Instance naming it as its predecessor), of a deployment the cap may free and that is
	// not windowed, never an unfinished Operation's target, whose natural drain start is within earlyHandoverWithin; the
	// nearest drain start first, then by name.
	readyRepl := map[string]bool{} // namespace/predecessor name
	for _, in := range v.insts {
		pred := in.Annotations[v1alpha1.AnnotationPredecessor]
		if pred != "" && replacementServes(in, boundAlloc(in, allocByName[in.Namespace+"/"+in.Spec.AllocationRef.Name]), v.opUIDs) {
			readyRepl[in.Namespace+"/"+pred] = true
		}
	}
	type cand struct {
		in   *v1alpha1.Instance
		a    *v1alpha1.Allocation
		ds   time.Time
		name string
	}
	var cands []cand
	for _, in := range v.insts {
		if in.Labels[v1alpha1.LabelProvider] != provider || in.Status.Phase != v1alpha1.InstanceReady || !in.DeletionTimestamp.IsZero() ||
			!readyRepl[in.Namespace+"/"+in.Name] || v.opUIDs[in.UID] {
			continue
		}
		a := boundAlloc(in, allocByName[in.Namespace+"/"+in.Spec.AllocationRef.Name])
		if a == nil || !onFairShareProvider(a, provider) || a.Status.AtProvider.Phase != v1alpha1.AllocationRunning || !a.DeletionTimestamp.IsZero() || v.opUIDs[a.UID] {
			continue
		}
		// Never an Instance on an Allocation with a share record: draining it early frees no GPU while a co-tenant serves,
		// and its mark would stall every later step on the Provider (HBEP-259, phase 1, Phase 1 excludes; HBEP-7, Fair
		// yielding: "step 2 never drains an Instance on it early").
		if hasShareRecord(a) {
			continue
		}
		md := v.mds[deploymentKey(in)]
		if md == nil || !fairShareFreeable(md) || fairShareWindowExcluded(md) {
			continue
		}
		ds, ok := drainStartOf(in, md)
		if !ok || !ds.After(now) || ds.Sub(now) > c.within {
			continue
		}
		cands = append(cands, cand{in: in, a: a, ds: ds, name: in.Namespace + "/" + in.Name})
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].ds.Equal(cands[j].ds) {
			return cands[i].ds.Before(cands[j].ds)
		}
		return cands[i].name < cands[j].name
	})
	if len(cands) > 0 {
		s.kind, s.inst, s.alloc, s.owner, s.drainStart = fsHandover, cands[0].in, cands[0].a, deploymentKey(cands[0].in), cands[0].ds
	}
	return s
}

// replacementServes reports whether r, a live Instance naming a primary as its predecessor, serves in its place: ready,
// not being deleted, not ranked out, never an unfinished Operation's target, on an Allocation whose job is Running, not
// being deleted and not failed. An early handover drains a primary only beside such a replacement, so no request goes
// unserved (HBEP-7, Fair yielding, step 2).
func replacementServes(r *v1alpha1.Instance, ra *v1alpha1.Allocation, opUIDs map[types.UID]bool) bool {
	return r != nil && ra != nil && !ended(r) && r.Status.Phase == v1alpha1.InstanceReady && r.DeletionTimestamp.IsZero() &&
		r.Annotations[annotationRankedOut] == "" && !opUIDs[r.UID] && !opUIDs[ra.UID] &&
		ra.Status.AtProvider.Phase == v1alpha1.AllocationRunning && ra.DeletionTimestamp.IsZero() && !allocationFailed(ra)
}

// idleSinceOf is when the Allocation became idle, from its idle-since annotation, else its job's start, else zero.
func idleSinceOf(a *v1alpha1.Allocation) time.Time {
	if t, ok, err := v1alpha1.IdleSince(a); err == nil && ok {
		return t
	}
	if st := a.Status.AtProvider.StartTime; st != nil {
		return st.Time
	}
	return time.Time{}
}

// readFairShareView makes the decision's reads, under the Provider's lock, in the lock order's sequence (slots.go): the
// snapshot (every namespace's Allocations first, Instances second), one Get of each ModelDeployment an Allocation on the
// Provider or an Instance of one names, then the Operations of every namespace. One context bounds them all.
func readFairShareView(ctx context.Context, r client.Reader, provider string) (fsView, error) {
	snap, err := readSlotSnapshot(ctx, r, provider, true)
	if err != nil {
		return fsView{}, err
	}
	v := fsView{allocs: snap.allocs, insts: snap.insts, mds: map[string]*v1alpha1.ModelDeployment{}, opUIDs: map[types.UID]bool{}}
	want := map[string]bool{}
	for _, a := range v.allocs {
		if onFairShareProvider(a, provider) {
			want[allocDeployment(a)] = true
		}
	}
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		ns, name, _ := strings.Cut(key, "/")
		if name == "" {
			continue
		}
		var md v1alpha1.ModelDeployment
		if err := r.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &md); err != nil {
			if isNotFound(err) {
				continue // gone: its Allocations are released anyway (Release)
			}
			return fsView{}, fmt.Errorf("read ModelDeployment %s for Provider %s's fair-share cap: %w", key, provider, err)
		}
		v.mds[key] = &md
	}
	var ops v1alpha1.OperationList
	if err := r.List(ctx, &ops); err != nil {
		return fsView{}, fmt.Errorf("list Operations for Provider %s's fair-share cap: %w", provider, err)
	}
	for i := range ops.Items {
		op := &ops.Items[i]
		if !isExecuting(op) {
			continue
		}
		for _, t := range op.Status.Committed {
			v.opUIDs[t.UID] = true
		}
	}
	return v, nil
}
