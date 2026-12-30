package lifecycle

import (
	"fmt"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// Every deployment on an Allocation (HBEP-259, phase 1, Placement: The share record, Who sees whom, Retention; Failures
// and release). An Allocation that carries a share record (v1alpha1.AnnotationShares) may host Instances of several
// deployments, so a decision about it (its release, warm placement on it, keeping it, its idle anchor) counts the live
// Instances of every deployment on it, and its release waits until none lives. An Allocation without a record is decided
// exactly as before: nothing here reads more, writes more or decides otherwise while no Allocation carries one. Nothing
// in this build writes a claim (sharing is refused at admission and by the controller until placement turns it on), so
// only a record written by hand, or a test's, reaches these paths.

// shareView is the pass's view of one Allocation that carries a share record.
type shareView struct {
	// others are the Instances on the Allocation of every other deployment, ended ones included, as read in observe.
	// The pass only reads them: a pass never writes another deployment's Instance. This deployment's own are p.insts.
	others []*v1alpha1.Instance
	// mds are the Allocation's other deployments by name (the one that created it, those its record names, and those
	// with an Instance on it), each nil when it is gone. This deployment is p.md.
	mds map[string]*v1alpha1.ModelDeployment
}

// hasShareRecord reports whether the Allocation carries a share record, whatever it holds.
func hasShareRecord(a *v1alpha1.Allocation) bool {
	if a == nil {
		return false
	}
	_, ok := a.Annotations[v1alpha1.AnnotationShares]
	return ok
}

// loadShares reads, after observe's lists, what the share records need: an Allocation another deployment created that
// an Instance of this deployment is on (read by name; kept only when it carries a record), and, for every Allocation of
// the pass that carries a record, the Instances of every deployment on it and those deployments. Each read only happens
// for a record, except the read by name, which happens only for an Instance whose Allocation is not this deployment's
// (or is gone). A failed read, or a record that does not decode, fails the pass, as a failed list does: an unreadable
// record never reads as an Allocation with no co-tenant (v1alpha1.DecodeShares).
func (p *pass) loadShares() error {
	var names []string
	asked := map[string]bool{}
	for _, in := range p.insts {
		n := in.Spec.AllocationRef.Name
		if n == "" || asked[n] || p.allocs[n] != nil {
			continue
		}
		asked[n] = true
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		var a v1alpha1.Allocation
		err := p.r.Reader.Get(p.ctx, client.ObjectKey{Namespace: p.key.Namespace, Name: n}, &a)
		switch {
		case apierrors.IsNotFound(err):
			continue // gone: its Instance's pass reads it as today
		case err != nil:
			return fmt.Errorf("get Allocation %s: %w", n, err)
		}
		if !hasShareRecord(&a) {
			continue // not a shared Allocation: this deployment's Instance on it is read as today, with no Allocation
		}
		if p.foreign == nil {
			p.foreign = map[string]*v1alpha1.Allocation{}
		}
		p.foreign[n] = &a
	}
	var recorded []*v1alpha1.Allocation
	for _, name := range orderedKeys(p.allocs) {
		if a := p.allocs[name]; hasShareRecord(a) {
			recorded = append(recorded, a)
		}
	}
	for _, name := range orderedKeys(p.foreign) {
		recorded = append(recorded, p.foreign[name])
	}
	if len(recorded) == 0 {
		return nil
	}
	entries := map[string][]v1alpha1.ShareEntry{}
	for _, a := range recorded {
		e, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
		if err != nil {
			return fmt.Errorf("Allocation %s: %w", a.Name, err)
		}
		entries[a.Name] = e
	}
	var il v1alpha1.InstanceList
	if err := p.r.Reader.List(p.ctx, &il, client.InNamespace(p.key.Namespace)); err != nil {
		return fmt.Errorf("list the Instances on shared Allocations: %w", err)
	}
	own := map[types.UID]bool{}
	for _, in := range p.insts {
		own[in.UID] = true
	}
	read := map[string]*v1alpha1.ModelDeployment{}
	p.shares = map[string]*shareView{}
	for _, a := range recorded {
		sv := &shareView{mds: map[string]*v1alpha1.ModelDeployment{}}
		deployments := map[string]bool{}
		if ref := a.Spec.ModelDeploymentRef; ref != nil && ref.Name != "" {
			deployments[ref.Name] = true
		}
		for i := range il.Items {
			in := &il.Items[i]
			if in.Spec.AllocationRef.Name != a.Name || own[in.UID] {
				continue
			}
			sv.others = append(sv.others, in)
			if d, ok := controllerDeployment(in); ok {
				deployments[d] = true
			}
		}
		for _, e := range entries[a.Name] {
			deployments[e.Deployment] = true
		}
		delete(deployments, p.key.Name)
		for _, d := range orderedKeys(deployments) {
			md, ok := read[d]
			if !ok {
				var err error
				if md, err = p.readDeployment(d); err != nil {
					return err
				}
				read[d] = md
			}
			sv.mds[d] = md
		}
		p.shares[a.Name] = sv
	}
	return nil
}

// readDeployment reads another ModelDeployment of the namespace; nil when it is gone.
func (p *pass) readDeployment(name string) (*v1alpha1.ModelDeployment, error) {
	var md v1alpha1.ModelDeployment
	err := p.r.Reader.Get(p.ctx, client.ObjectKey{Namespace: p.key.Namespace, Name: name}, &md)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("get ModelDeployment %s, a deployment on a shared Allocation: %w", name, err)
	}
	return &md, nil
}

// allocNamed is the pass's Allocation of that name: this deployment's own, or a shared one another deployment created
// that an Instance of this deployment is on (loadShares); nil when neither.
func (p *pass) allocNamed(name string) *v1alpha1.Allocation {
	if a := p.allocs[name]; a != nil {
		return a
	}
	return p.foreign[name]
}

// occupants returns the live Instances on an Allocation of every deployment on it (HBEP-259, phase 1, Who sees whom), for
// a decision about the Allocation: its release, warm placement on it, keeping it, its idle anchor, an Operation's release
// of it. Another deployment's Instances are only read: an act on Instances (a drain, a mark) takes liveOn, this
// deployment's own. Without a share record it is liveOn.
func (p *pass) occupants(alloc string) []*v1alpha1.Instance {
	out := p.liveOn(alloc)
	if sv := p.shares[alloc]; sv != nil {
		for _, in := range sv.others {
			if !ended(in) {
				out = append(out, in)
			}
		}
	}
	return out
}

// instsOn returns every Instance on the Allocation, ended ones included: this deployment's, then, with a share record,
// every other deployment's.
func (p *pass) instsOn(alloc string) []*v1alpha1.Instance {
	var out []*v1alpha1.Instance
	for _, in := range p.insts {
		if in.Spec.AllocationRef.Name == alloc {
			out = append(out, in)
		}
	}
	if sv := p.shares[alloc]; sv != nil {
		out = append(out, sv.others...)
	}
	return out
}

// shareHeld is the release gate (HBEP-259, phase 1, The share record: "the release writes it, by compare-and-swap, only
// when the share record lists no live Instance"): an Allocation whose record is there and on which an Instance of any
// deployment lives, or whose record holds a claim whose Instance is not made yet (pendingClaim), is not released. The
// one rule for every release on a shared Allocation follows from it: a failure, a deletion or a cancel ends its own
// Instance and leaves the Allocation to the co-tenant (endAlone). The gate reads the record from the object whose
// resourceVersion the release cause's Update carries (deleteAllocation), so a claim written since the pass read it fails
// that Update, and the release is decided again on a fresh read; a claim refuses an Allocation that carries a release
// cause. A record that does not decode, or one the pass did not read with its co-tenants, holds the Allocation and
// fails the pass. Without a record nothing holds it.
func (p *pass) shareHeld(a *v1alpha1.Allocation) (bool, error) {
	raw, ok := a.Annotations[v1alpha1.AnnotationShares]
	if !ok {
		return false, nil
	}
	entries, err := v1alpha1.DecodeShares(raw)
	if err != nil {
		return true, fmt.Errorf("Allocation %s is not released: %w", a.Name, err)
	}
	sv := p.shares[a.Name]
	if sv == nil {
		return true, fmt.Errorf("Allocation %s is not released: the pass did not read its share record with the Instances on it", a.Name)
	}
	if len(p.occupants(a.Name)) > 0 {
		return true, nil
	}
	for _, e := range entries {
		if p.pendingClaim(a.Name, sv, e) {
			return true, nil
		}
	}
	return false, nil
}

// pendingClaim reports whether a claim's Instance is still to be made (HBEP-259, phase 1, The share record: "A claim ...
// is written before that Instance is created"): no Instance of that name is on the Allocation, and the claim's deployment
// exists and is not being deleted. Such a claim holds the Allocation as a live Instance does: keeping is the cautious
// direction, and the claim and the release race by compare-and-swap.
func (p *pass) pendingClaim(alloc string, sv *shareView, e v1alpha1.ShareEntry) bool {
	for _, in := range p.instsOn(alloc) {
		if in.Name == e.Instance {
			return false
		}
	}
	md := p.md
	if e.Deployment != p.key.Name {
		md = sv.mds[e.Deployment]
	}
	return md != nil && md.DeletionTimestamp.IsZero()
}

// endAlone removes an ended Instance's claim from its Allocation's share record while the Allocation stays (HBEP-259,
// phase 1, The share record: "An entry goes when its Instance ends"). After a failure whose release the gate held, a
// co-tenant living, the Instance has ended alone (Failures and release: "Otherwise it ends that Instance alone"), and
// with its claim goes the release the failure would owe (owesRelease): once the co-tenant ends too, the Allocation
// follows its retention, and the failed deployment never places on it again (neverBack). The write is a
// compare-and-swap on the Allocation, as every write of the record is: two Instances failing at once in two passes,
// each seeing the other live, are decided one after the other, since the second write fails and its pass, reading
// again, finds no co-tenant and releases the Allocation. It writes nothing without a record, once the Allocation is
// released or gone, or when the record holds no claim for the Instance; an end whose release goes ahead leaves its
// claim, so a release cut short is owed again by the tombstone.
func (p *pass) endAlone(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	if alloc == nil || !alloc.DeletionTimestamp.IsZero() || !hasShareRecord(alloc) {
		return nil
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return fmt.Errorf("Allocation %s: %w", alloc.Name, err)
	}
	var kept []v1alpha1.ShareEntry
	for _, e := range entries {
		if e.Instance != in.Name {
			kept = append(kept, e)
		}
	}
	if len(kept) == len(entries) {
		return nil
	}
	v, err := v1alpha1.EncodeShares(kept)
	if err != nil {
		return err
	}
	next := alloc.DeepCopy()
	next.Annotations[v1alpha1.AnnotationShares] = v
	if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("remove Instance %s's claim from the share record of Allocation %s: %w", in.Name, alloc.Name, err)
	}
	*alloc = *next
	return nil
}

// owesRelease reports whether an ended Instance's Allocation must be released for it (releaseRequired), now that a
// share record may have ended it alone: a failed Instance whose claim is no longer in its Allocation's record ended while
// a co-tenant lived (endAlone), so it owes no release, neither by its tombstone nor as warm placement's pending release.
// Without a record it is releaseRequired. A record that does not decode owes the release: the gate refuses it anyway.
func (p *pass) owesRelease(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) bool {
	if !releaseRequired(in) || !hasShareRecord(alloc) {
		return releaseRequired(in)
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return true
	}
	for _, e := range entries {
		if e.Instance == in.Name {
			return true
		}
	}
	return false
}

// neverBack reports whether this deployment may never place on the Allocation again (HBEP-259, phase 1, Failures and
// release: "a deployment never places on an Allocation where its ended Instance failed (the tombstone says so)"): it
// carries a share record and an Instance of this deployment on it ended with a failure that was not kept (a kept failure
// is keep on failure's retry, which places on it by design). Without a record it is false, so placement is as today.
// The claim that turns sharing on refuses a claim by such a deployment on the same reading.
func (p *pass) neverBack(a *v1alpha1.Allocation) bool {
	if !hasShareRecord(a) {
		return false
	}
	for _, in := range p.insts {
		if in.Spec.AllocationRef.Name == a.Name && !p.stale[in.UID] && releaseRequired(in) {
			return true
		}
	}
	return false
}

// releaseEmptyShared is releaseEmpty for an empty Allocation that carries a share record (HBEP-259, phase 1, Retention):
// each of its deployments decides by its own policy (retentionFate, with that deployment's retention policy, end time
// and deletion), and the Allocation is released only when every one of them releases it, which is at the latest of
// their release times (keeping is the cautious direction). A deployment that is gone or being deleted releases it for
// its part, so a deletion releases it only when every one of its deployments is being deleted or gone. What belongs to
// the Allocation (its job's end, a relay ended for good, an unstarted job, its hard end, the profile's maxIdle, its kept
// marks, the idle anchor) reads the same for each. The creator's decision is the one retentionView gives today, with the
// policy the Allocation was created with. The cause is the deployments' one cause when they agree (a job's end, a
// deletion of them all), else each deployment's by name, the creator first.
func (p *pass) releaseEmptyShared(a *v1alpha1.Allocation, sv *shareView) (bool, string, error) {
	type member struct {
		name string
		a    *v1alpha1.Allocation
		v    fateView
	}
	base := p.retentionView(a)
	members := []member{{name: p.key.Name, a: a, v: base}}
	for _, name := range orderedKeys(sv.mds) {
		md := sv.mds[name]
		c := *a
		c.Spec.RetentionPolicy = nil
		if md != nil {
			c.Spec.RetentionPolicy = md.Spec.RetentionPolicy
		}
		v := base
		v.deleted = md == nil || !md.DeletionTimestamp.IsZero()
		v.heldByKeptWarm = false
		v.endTime = memberEndTime(md)
		v.fairShareRelease = base.fairShareStep != "" && releaseForFairShareOf(md)
		v.releaseWhenUnusable, v.unusableNeed, v.opTargeted = releaseWhenUnusableOf(md), nil, false
		if pv := p.pvOf(a.Labels); v.releaseWhenUnusable && pv != nil && pv.profile != nil && pv.hasClass {
			need := warmLeaseNeed(pv, md)
			v.unusableNeed = &need
		}
		members = append(members, member{name: name, a: &c, v: v})
	}
	var idle *time.Time
	all := true
	var named []string
	whys := map[string]bool{}
	for _, m := range members {
		release, at, w, needIdle := retentionFate(m.a, m.v, p.now, idle)
		if needIdle {
			t, err := p.idleAnchor(a)
			if err != nil {
				return false, "", err
			}
			idle = &t
			release, at, w, _ = retentionFate(m.a, m.v, p.now, idle)
		}
		if !at.IsZero() {
			p.at(at)
		}
		if !release {
			all = false
			continue
		}
		named = append(named, m.name+": "+w)
		whys[w] = true
	}
	if !all {
		return false, "", nil
	}
	if len(whys) == 1 {
		for w := range whys {
			return true, w, nil
		}
	}
	return true, strings.Join(named, "; "), nil
}

// memberEndTime is another deployment's end time for its retention: its recorded end while one is recorded, else
// spec.endTime (HBEP-7, The recorded end). A deployment with a share has no serving window (refused at admission).
func memberEndTime(md *v1alpha1.ModelDeployment) *time.Time {
	if md == nil {
		return nil
	}
	if deploymentspec.Ended(md) {
		t := md.Status.Ended.Time.Time
		return &t
	}
	if md.Spec.EndTime == nil {
		return nil
	}
	t := md.Spec.EndTime.Time
	return &t
}
