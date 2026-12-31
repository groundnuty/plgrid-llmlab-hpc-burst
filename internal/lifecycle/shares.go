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
// exactly as before: nothing here writes more or decides otherwise while no Allocation carries one, and the only read it
// adds then is one Get by name of an Allocation an Instance of this deployment is on that is not this deployment's, whose
// failure, like a NotFound, leaves that Instance read as before (its Allocation lost). Only the placement of a
// deployment that declares a share writes a claim (placeshare.go).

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
// (or is gone). A record that does not decode fails the pass, as a failed list does: an unreadable record never reads as
// an Allocation with no co-tenant (v1alpha1.DecodeShares). So does a failed read by name, but only when an Allocation of
// the pass carries a record, whose co-tenant's Allocation the failed read may have been. With no record anywhere in the
// pass the failed read, like a NotFound, finds no Allocation, and the Instance is read as it was before the record
// existed (its Allocation lost): nothing here makes an unshared pass fail.
//
// An Allocation a joined Instance of the pass names (annotationJoined; HBEP-259, phase 1, The joined mark) is never
// read so: a failed read of it fails the pass, record or not, so nothing is ended and no drain finalizer is dropped on a
// guess; and one found with no share record, or with a UID other than the mark's, is read as gone, never as an
// unshared Allocation. Only an Instance placed under a claim carries the mark, so an unshared pass is as before.
func (p *pass) loadShares() error {
	var failedGet error // the first failed read by name (the names are sorted); decided once the records are known
	var names []string
	asked := map[string]bool{}
	marks := map[string]map[types.UID]bool{} // by Allocation name, the UIDs the joined Instances naming it carry
	unmarked := map[string]bool{}            // the Allocation names an Instance without the mark names
	for _, in := range p.insts {
		n := in.Spec.AllocationRef.Name
		if u := joinedOf(in); n != "" && u != "" {
			if marks[n] == nil {
				marks[n] = map[types.UID]bool{}
			}
			marks[n][u] = true
		} else {
			unmarked[n] = true
		}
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
		case err != nil && len(marks[n]) > 0:
			return fmt.Errorf("get Allocation %s, which a joined Instance names: %w", n, err)
		case err != nil:
			if failedGet == nil {
				failedGet = fmt.Errorf("get Allocation %s: %w", n, err)
			}
			continue // whether it carried a record is unknown: decided below, by whether any Allocation of the pass does
		}
		if !hasShareRecord(&a) {
			continue // not a shared Allocation: this deployment's Instance on it is read as today, with no Allocation
		}
		if !unmarked[n] && !marks[n][a.UID] {
			continue // no joined Instance naming it joined this one: gone for each of them (allocFor), never unshared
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
		// No record anywhere in the pass: a failed read by name is a NotFound's twin, not a failure of the pass, so an
		// unshared pass reads, writes and decides exactly as before (the Instance's Allocation is nil: AllocationLost).
		return nil
	}
	if failedGet != nil {
		return failedGet // a record is present: the Allocation the read failed on may be a co-tenant's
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
			// On it as boundTo binds it: another deployment's joined Instance of an earlier Allocation of this name is not
			// on it, and neither holds its release nor makes its deployment one of its deployments (The joined mark).
			if !boundTo(in, a) || own[in.UID] {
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

// instsOn returns every Instance on the Allocation, ended ones included: this deployment's (onNamed: a joined Instance
// of an earlier Allocation of the same name isn't on it), then, with a share record, every other deployment's.
func (p *pass) instsOn(alloc string) []*v1alpha1.Instance {
	var out []*v1alpha1.Instance
	for _, in := range p.insts {
		if p.onNamed(in, alloc) {
			out = append(out, in)
		}
	}
	if sv := p.shares[alloc]; sv != nil {
		out = append(out, sv.others...)
	}
	return out
}

// shareHeld is the release gate (HBEP-259, phase 1, The share record: "the release writes it, by compare-and-swap, only
// when no Instance on the Allocation lives, of any of its deployments, other than the one whose end asks for the
// release"): an Allocation that carries a record and on which an Instance of any deployment lives, listed in the record
// or not, the Instance except aside (the one whose end asks for the release), is not released. The one rule
// for every release on a shared Allocation follows from it: a failure, a deletion or a cancel ends its own Instance
// and leaves the Allocation to its co-tenant (endAlone). The gate is read from the object whose resourceVersion the
// release cause's Update carries (deleteAllocation), so a claim written since the pass read it fails that Update and
// the release is decided again on a fresh read. A claim whose Instance is not made yet is no live Instance and holds
// nothing here (an Allocation with one live Instance is released as before); placement, which writes claims, decides
// what a claim racing a release wins. A record that does not decode, or one the pass did not read with the Instances on
// it, holds the Allocation and fails the pass. Without a record nothing holds it.
func (p *pass) shareHeld(a *v1alpha1.Allocation, except types.UID) (bool, error) {
	raw, ok := a.Annotations[v1alpha1.AnnotationShares]
	if !ok {
		return false, nil
	}
	if _, err := v1alpha1.DecodeShares(raw); err != nil {
		return true, fmt.Errorf("Allocation %s is not released: %w", a.Name, err)
	}
	if p.shares[a.Name] == nil {
		return true, fmt.Errorf("Allocation %s is not released: the pass did not read its share record with the Instances on it", a.Name)
	}
	for _, in := range p.occupants(a.Name) {
		if in.UID != except {
			return true, nil
		}
	}
	return false, nil
}

// annotationEndedAlone, on an Instance, names the shared Allocation on which it failed while a co-tenant lived, so it
// ended alone (endAlone). The lifecycle controller writes it once, on its own Instance, just before the compare-and-swap
// that removes the Instance's claim from the record; nothing removes it. The two together say the Instance ended alone:
// the mark, and its claim gone from the record (owesRelease). An Instance of an Allocation without a share record never
// carries it. It is a lifecycle-owned annotation, as the drain-started one is.
const annotationEndedAlone = v1alpha1.Group + "/ended-alone"

// endAlone removes an ended Instance's claim from its Allocation's share record while the Allocation stays (HBEP-259,
// phase 1, The share record: "An entry goes when its Instance ends"). For a failure whose release the gate held, a
// co-tenant living, the Instance ends alone (Failures and release: "Otherwise it ends that Instance alone"), and the
// release its failure would owe goes with its claim: it is marked first (annotationEndedAlone), then its claim is removed
// by a compare-and-swap on the Allocation, as every write of the record is, and only both together discharge it
// (owesRelease). So a pass cut short between the two leaves a marked Instance whose claim is still there, which still
// owes its release, and its tombstone either removes the claim (a co-tenant still lives) or makes the release (none
// does); and two Instances failing at once in two passes, each seeing the other live, are decided one after the other:
// the second removal fails, its Instance still owes, and its next pass, reading again, finds no co-tenant and releases the
// Allocation. A failure with no co-tenant, or with no claim in the record (an Instance placed without one), is neither
// marked nor discharged: it owes its release as without a record, and the tombstone makes it once nothing lives on the
// Allocation. It writes nothing without a record, or once the Allocation is released or gone.
func (p *pass) endAlone(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	if alloc == nil || !alloc.DeletionTimestamp.IsZero() || !hasShareRecord(alloc) {
		return nil
	}
	failed := p.owesRelease(in, alloc)
	if failed && len(p.occupants(alloc.Name)) == 0 {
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
	if failed && in.Annotations[annotationEndedAlone] != alloc.Name {
		if err := p.setMeta(in, func(n *v1alpha1.Instance) {
			if n.Annotations == nil {
				n.Annotations = map[string]string{}
			}
			n.Annotations[annotationEndedAlone] = alloc.Name
		}); err != nil {
			return err
		}
	}
	// A device that overflowed keeps its judgement once this claim has left (recordOverflow): its refusal record first;
	// with the job's agent not registered with this controller, the claim stays until it is (a mark written above stays,
	// and the next pass resumes, as for a pass cut short between the two writes).
	if dropsConfirmed(entries, kept) {
		removable, err := p.recordOverflow(alloc, entries, kept, p.instsOn(alloc.Name))
		if err != nil || !removable {
			return err
		}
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

// annotationReleasedByFailure, on an Instance marked ended-alone, is the UID of the shared Allocation whose owed release
// its failure made (HBEP-259, phase 1, Failures and release: The failure that released it). The lifecycle controller
// writes it once, on its own Instance, after the release's cause and just before the delete (markReleasedByFailure);
// nothing removes it. Once the Allocation is gone a marked Instance owes nothing (owesRelease), so this is what lets an
// Operation's outcome still name the failure that released its target first (failureOn). An Instance of an Allocation
// without a share record never carries it.
const annotationReleasedByFailure = v1alpha1.Group + "/released-by-failure"

// markReleasedByFailure writes annotationReleasedByFailure, the Allocation's UID, on a marked Instance whose owed
// release is being made (tombstone, through deleteAllocation, between the cause and the delete). An Instance without
// the ended-alone mark is left as it is: it owes its release whether or not the Allocation exists, so the outcome names
// it as before.
func (p *pass) markReleasedByFailure(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	if in.Annotations[annotationEndedAlone] == "" || !hasShareRecord(alloc) || in.Annotations[annotationReleasedByFailure] == string(alloc.UID) {
		return nil
	}
	return p.setMeta(in, func(n *v1alpha1.Instance) {
		if n.Annotations == nil {
			n.Annotations = map[string]string{}
		}
		n.Annotations[annotationReleasedByFailure] = string(alloc.UID)
	})
}

// owesRelease reports whether an ended Instance's Allocation must be released for it (releaseRequired), unless the
// Instance ended alone on that shared Allocation: it carries the mark naming it (annotationEndedAlone) and its claim is
// gone from the Allocation's record (endAlone). Its failure then owes no release, neither by its tombstone nor as warm
// placement's pending release. A marked Instance whose Allocation is gone owes nothing either: its failure released
// nothing. Without a share record no Instance is marked, and it is releaseRequired.
func (p *pass) owesRelease(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) bool {
	if !releaseRequired(in) || in.Annotations[annotationEndedAlone] == "" {
		return releaseRequired(in)
	}
	if alloc == nil {
		return false
	}
	if in.Annotations[annotationEndedAlone] != alloc.Name || !hasShareRecord(alloc) {
		return true
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return true // the gate refuses an unreadable record anyway
	}
	for _, e := range entries {
		if e.Instance == in.Name {
			return true // marked, and its claim's removal has not landed: it still owes
		}
	}
	return false
}

// keepsFinalizer reports whether an ended Instance keeps its drain finalizer for now (HBEP-259, phase 1, Failures and
// release: The held finalizer): it owes its Allocation a release that a co-tenant holds back (a shared Allocation, not
// released), so it must not vanish before the release is made. Both callers ask it only after the release was tried, so
// an owed release on an Allocation not being deleted is one the gate held. The hold ends when the release is made, or
// when the Instance has ended alone (owesRelease). Without a share record it is false.
func (p *pass) keepsFinalizer(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) bool {
	return alloc != nil && hasShareRecord(alloc) && alloc.DeletionTimestamp.IsZero() && p.owesRelease(in, alloc)
}

// neverBack reports whether this deployment may never place on the Allocation again (HBEP-259, phase 1, Failures and
// release: "a deployment never places on an Allocation where its ended Instance failed (the tombstone's `ended-alone`
// mark says so)"): an Instance of this deployment failed on it while a co-tenant lived and was marked to end alone there
// (annotationEndedAlone). A failure that owes its release keeps the Allocation from warm placement anyway
// (releasePending), and a kept failure
// is keep on failure's retry, which places on it by design. Without a share record it is false, so placement is as
// before. The claim that turns sharing on refuses a claim by such a deployment on the same reading.
func (p *pass) neverBack(a *v1alpha1.Allocation) bool {
	for _, in := range p.insts {
		if boundTo(in, a) && !p.stale[in.UID] && in.Annotations[annotationEndedAlone] == a.Name {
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
	base := p.retentionView(a)
	members := p.sharedMembers(a, sv, base, func(md *v1alpha1.ModelDeployment) fateView {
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
		return v
	})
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

// sharedMember is one deployment of an Allocation with a share record as retention decides for it (releaseEmptyShared):
// its name, the Allocation with that deployment's retention policy, and its view.
type sharedMember struct {
	name string
	a    *v1alpha1.Allocation
	v    fateView
}

// sharedMembers are an Allocation's deployments, as the pass read them with its share record (sv), each with its own
// retention: this deployment first, by own, then every other one by name, its policy in a copy of the Allocation and its
// view given by viewOf (nil for one that is gone). releaseEmptyShared and an Operation's plan (planFate) read them so.
func (p *pass) sharedMembers(a *v1alpha1.Allocation, sv *shareView, own fateView, viewOf func(*v1alpha1.ModelDeployment) fateView) []sharedMember {
	members := []sharedMember{{name: p.key.Name, a: a, v: own}}
	for _, name := range orderedKeys(sv.mds) {
		md := sv.mds[name]
		c := *a
		c.Spec.RetentionPolicy = nil
		if md != nil {
			c.Spec.RetentionPolicy = md.Spec.RetentionPolicy
		}
		members = append(members, sharedMember{name: name, a: &c, v: viewOf(md)})
	}
	return members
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
