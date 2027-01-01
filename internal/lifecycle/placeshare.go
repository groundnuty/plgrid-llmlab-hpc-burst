package lifecycle

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// Placement of a share group's members (HBEP-259, phase 1, Placement: The group, Joining only before a job starts, The
// share record, its claims, An entry goes, the release gate, The confirm and The joined mark; amended 2026-12-30).
//
// It runs only for a deployment that declares a share (sharesPlacement). Its readers are gated on what only this
// placement writes: the joined mark on an Instance (annotationJoined), and the shareable mark on an Allocation.
//
// A placement of a member, its first, a replacement or a move, first tries its group's Allocations whose jobs haven't
// started (placeInGroup), under the group's lock (groupLocks), and only when none has room creates its own through
// the submit steps, still under the lock:
//   - on an Allocation that exists it is three steps: a claim written by compare-and-swap on the Allocation's share
//     record (claimOn), the Instance created under it, with the claim's name and the joined mark, and the confirm, a
//     second compare-and-swap that writes the Instance's UID into its claim (confirm). The confirm is refused once the
//     Allocation carries a release cause, is being deleted or its job has started, or once the claim is gone, so a
//     release decided before the Instance existed either lands first and refuses the confirm, or fails its own
//     compare-and-swap against the confirm, and its fresh read then finds the Instance live (shareHeld). Only a
//     confirmed Instance is ever instructed (pending), so only a confirmed Instance is ever listed in a desired state.
//     A claim with no Instance is reused by the next placement of its deployment (a retry after a failed create, or a
//     restart between the two), never a confirmed one, which is spent once its Instance is gone;
//   - a creator creates its Instance first, as HBEP-7's provisioning does, then the Allocation, whose create request
//     carries the shareable mark and the creator's claim, already confirmed with that Instance's UID
//     (markShareable): no release can be decided before the Allocation exists.
//
// An Instance created under a claim and not yet confirmed (a pass cut short between the create and the confirm, or a
// confirm refused) is confirmed by its deployment's next pass before it can be instructed (the resume rule, in
// instance), and ends Drained, owing nothing, when the confirm is refused. The placing pass never ends it itself: it
// found the Allocation by the group read, with no view of the other deployments' Instances on it (loadShares), so the
// end's idle anchor and claim removal could act on a partial view.
//
// Lock order: a group's lock is taken first, at the start of a member's placement (provisionWith), then the
// Provider's slot lock inside it (slots.go: the reservation, and the joined Instance's create); a slot lock is never
// held when a group's lock is taken.

// annotationJoined, on an Instance, is the UID of the Allocation it was placed on under a claim, an Allocation that
// already existed (HBEP-259, phase 1, The share record: The joined mark). The lifecycle controller writes it in the
// Instance's create request and never changes it. A pass reads it as the evidence that the Instance's Allocation is a
// shared one it joined (loadShares): a failed read of that Allocation fails the pass, an Allocation found with no share
// record or with another UID is read as gone, and no Allocation is ever created under a joined Instance's name
// (instance). A creator's Instance carries none. It is a lifecycle-owned annotation, as ended-alone is.
const annotationJoined = v1alpha1.Group + "/joined"

// casAttempts bounds the compare-and-swap retries of one write of a share record: each conflict is followed by a fresh
// read and the write's checks again, and a write still in conflict after that many fails the pass, which is retried.
const casAttempts = 5

// sharesPlacement reports whether the pass places as a member of a share group: the deployment declares a share. A pass
// of an unshared deployment reads nothing more.
func (p *pass) sharesPlacement() bool {
	return p.md != nil && p.md.Spec.Share != nil
}

// joinedOf is an Instance's joined mark: the UID of the Allocation it joined, "" for none.
func joinedOf(in *v1alpha1.Instance) types.UID {
	return types.UID(in.Annotations[annotationJoined])
}

// boundTo reports whether the Instance is on the Allocation a, as every reader that ties an Instance to its Allocation
// reads it (HBEP-259, phase 1, The joined mark): the Instance names a, and, when it carries the joined mark, a is the
// Allocation the mark names, by UID, and carries a share record. An Allocation of its name with another UID, or with no
// record, is not the one a joined Instance joined: it is gone for that Instance, never an unshared one, and never one it
// lives on. Without the mark it is the name, as before. Every reader binds through it, either way round: an Instance's
// Allocation (allocFor, boundAlloc), and the Instances on an Allocation (liveOn, instsOn, loadShares, instancesOn).
func boundTo(in *v1alpha1.Instance, a *v1alpha1.Allocation) bool {
	if a == nil || in.Spec.AllocationRef.Name != a.Name {
		return false
	}
	u := joinedOf(in)
	return u == "" || (a.UID == u && hasShareRecord(a))
}

// joinedElsewhere reports whether the Instance carries the joined mark and a, an Allocation of its name, is not the one
// the mark names (another UID, or no share record): for a reader that keeps its own lookup's meaning for every other
// Instance (the reserved slots, whose map holds entries for Allocations not listed yet).
func joinedElsewhere(in *v1alpha1.Instance, a *v1alpha1.Allocation) bool {
	u := joinedOf(in)
	return u != "" && a != nil && (a.UID != u || !hasShareRecord(a))
}

// boundAlloc is a, the Allocation of the Instance's name a view found, when the Instance is on it (boundTo); nil when
// it isn't: for a view that reads Allocations by name with no pass (the cluster-wide views, the metrics collector).
func boundAlloc(in *v1alpha1.Instance, a *v1alpha1.Allocation) *v1alpha1.Allocation {
	if a == nil || !boundTo(in, a) {
		return nil
	}
	return a
}

// allocFor is the pass's Allocation an Instance is on (allocNamed), read for that Instance (HBEP-259, phase 1, The joined
// mark): for a joined Instance, an Allocation of its name with no share record, or with a UID other than its mark's, is
// not the one it joined, so it is gone for it, never an unshared one (boundTo). Without the mark it is allocNamed. Every
// pass reader of an Instance's Allocation reads it here (allocOf among them).
func (p *pass) allocFor(in *v1alpha1.Instance) *v1alpha1.Allocation {
	return boundAlloc(in, p.allocNamed(in.Spec.AllocationRef.Name))
}

// onNamed reports whether the Instance is on the pass's Allocation of that name (allocNamed), bound by boundTo; with no
// Allocation of that name in the pass it is the name alone, as before (the Instance's Allocation is gone, and there is
// none of that name for it to be taken for).
func (p *pass) onNamed(in *v1alpha1.Instance, alloc string) bool {
	if in.Spec.AllocationRef.Name != alloc {
		return false
	}
	a := p.allocNamed(alloc)
	return a == nil || boundTo(in, a)
}

// sharedSizingRefusal is the controller's refusal of a share on a Provider, against its partition (HBEP-259, phase 1,
// Validation by the controller), a *unsupported for the sizing to record: sharing needs the partition's gpuMemory, a
// share above that gpuMemory minus a headroom of 5% of it is refused alone, and a share needs spec.resources with both
// values, which admission requires and the claim records.
func sharedSizingRefusal(pv *providerView, md *v1alpha1.ModelDeployment) error {
	part := pv.partition
	if r := md.Spec.Resources; r == nil || r.CPUsPerGPU == nil || r.MemPerGPU == nil {
		return refuse("a deployment with a share needs spec.resources with cpusPerGpu and memPerGpu, what its Instance needs inside the shared job (HBEP-259, phase 1, The declaration)")
	}
	gm := part.GPUMemory
	if gm == nil || gm.Sign() <= 0 {
		return refuse("partition %s of Provider %s gives no gpuMemory, and sharing needs it (HBEP-259, phase 1, Validation by the controller)", part.Name, pv.name)
	}
	share := md.Spec.Share.GPUMemory
	if !withinHeadroom(share.Value(), gm.Value()) {
		return refuse("share.gpuMemory %s is above the gpuMemory %s of partition %s of Provider %s minus a headroom of 5%% of it (HBEP-259, phase 1, Validation by the controller)", share.String(), gm.String(), part.Name, pv.name)
	}
	return nil
}

// withinHeadroom reports whether shares summing to sum bytes fit a device of gpuMemory bytes with a headroom of 5% of it
// left: sum at most 95% of gpuMemory, in integers, as floor(gpuMemory x 95 / 100) computed without overflow.
func withinHeadroom(sum, gpuMemory int64) bool {
	if sum < 0 || gpuMemory <= 0 {
		return false
	}
	return sum <= gpuMemory/100*95+gpuMemory%100*95/100
}

// shareGroup is a deployment's share group as a placement reads it (HBEP-259, phase 1, Placement: The group).
type shareGroup struct {
	// key is the group's lock key: the namespace and the members' sorted names.
	key string
	// members are the deployments that name each other with this one, this one included, by name.
	members map[string]*v1alpha1.ModelDeployment
}

// group reads the pass's share group: this deployment, and each deployment its spec.share.with names, in its namespace,
// that exists, isn't being deleted and names it back in its own spec.share.with. A name not returned forms no group, and
// its own name in with is ignored. Each is read by name from the API (readDeployment).
func (p *pass) group() (shareGroup, error) {
	g := shareGroup{members: map[string]*v1alpha1.ModelDeployment{p.key.Name: p.md}}
	for _, name := range p.md.Spec.Share.With {
		if name == p.key.Name || g.members[name] != nil {
			continue
		}
		md, err := p.readDeployment(name)
		if err != nil {
			return shareGroup{}, err
		}
		if md == nil || !md.DeletionTimestamp.IsZero() || !namesShare(md, p.key.Name) {
			continue
		}
		g.members[name] = md
	}
	g.key = p.key.Namespace + "/" + strings.Join(orderedKeys(g.members), ",")
	return g, nil
}

// namesShare reports whether a deployment declares a share that names another.
func namesShare(md *v1alpha1.ModelDeployment, name string) bool {
	return md.Spec.Share != nil && slices.Contains(md.Spec.Share.With, name)
}

// groupLocks are the share groups' locks, in the lifecycle controller's memory, one per group key (HBEP-259, phase 1,
// Placement: The group: "A group's first Allocation is serialised by a lock per group"). A member's placement holds its
// group's lock from the read of the group's Allocations through the claim's compare-and-swap, or through the creator's
// two creates (provisionWith), so two members applied together make one Allocation. Its residuals: a pass cut short
// between the creator's two creates, two leaders overlapping during a hand-over, and two deployments whose groups differ
// because naming isn't transitive (the key is each one's own group) can still make two Allocations; sharing resumes at
// the next placement. A lock is never removed: there is one per group seen since the controller started.
type groupLocks struct {
	mu sync.Mutex
	m  map[string]*groupLock
}

type groupLock struct {
	sync.Mutex
	// waiting counts the placements waiting for the lock now, for tests that wait on that state.
	waiting atomic.Int32
}

func (g *groupLocks) of(key string) *groupLock {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.m == nil {
		g.m = map[string]*groupLock{}
	}
	l := g.m[key]
	if l == nil {
		l = &groupLock{}
		g.m[key] = l
	}
	return l
}

// lock takes the group's lock and returns its unlock.
func (g *groupLocks) lock(key string) func() {
	l := g.of(key)
	l.waiting.Add(1)
	l.Lock()
	l.waiting.Add(-1)
	return l.Unlock
}

// waiters is how many placements wait for the group's lock now.
func (g *groupLocks) waiters(key string) int32 {
	return g.of(key).waiting.Load()
}

// claimFor is this deployment's claim for the Instance named name (HBEP-259, phase 1, The share record): its share and
// host share as its spec declares them now, on the device at position 0, the one GPU of a phase-1 Allocation (The agent:
// Devices: the record holds a position among the registered GPUs, which the controller maps to the registered index),
// and uid when the claim is confirmed as it is written (a creator's). sharedSizingRefusal has checked spec.resources.
func (p *pass) claimFor(name string, uid types.UID) v1alpha1.ShareEntry {
	r := p.md.Spec.Resources
	return v1alpha1.ShareEntry{
		Deployment: p.key.Name, Instance: name, GPUIndex: 0,
		GPUMemory: p.md.Spec.Share.GPUMemory.DeepCopy(), CPUsPerGPU: *r.CPUsPerGPU, MemPerGPU: r.MemPerGPU.DeepCopy(),
		UID: uid,
	}
}

// markShareable adds, to an Allocation about to be created for a member, the shareable mark and the share record with
// the creator's claim, already confirmed with its Instance's UID (HBEP-259, phase 1, The share record: a claim; The agent:
// Shareable): both in the create request, so no reader ever sees the Allocation without them, and no release can be
// decided before them. A joint replacement's carries, after it, an unconfirmed claim for each other member that will
// need a replacement (jointClaims; HBEP-259, phase 1, Handover).
func (p *pass) markShareable(a *v1alpha1.Allocation, creator *v1alpha1.Instance) error {
	if creator.UID == "" {
		return fmt.Errorf("Instance %s has no UID yet, so its claim on Allocation %s can't be confirmed", creator.Name, a.Name)
	}
	claims := []v1alpha1.ShareEntry{p.claimFor(creator.Name, creator.UID)}
	members, err := p.jointClaims(creator, a, claims[0])
	if err != nil {
		return err
	}
	v, err := v1alpha1.EncodeShares(append(claims, members...))
	if err != nil {
		return err
	}
	if a.Annotations == nil {
		a.Annotations = map[string]string{}
	}
	a.Annotations[v1alpha1.AnnotationShareable] = "true"
	a.Annotations[v1alpha1.AnnotationShares] = v
	return nil
}

// claimIndex is the index of the deployment's claim for the named Instance in a record, -1 for none.
func claimIndex(entries []v1alpha1.ShareEntry, deployment, instance string) int {
	for i, e := range entries {
		if e.Deployment == deployment && e.Instance == instance {
			return i
		}
	}
	return -1
}

// casRecord writes an Allocation's share record by compare-and-swap (HBEP-259, phase 1, The share record: "an update that
// fails when the object changed, retried after a read"). edit is given the Allocation and its decoded record (nil when it
// carries none) and returns the record to write, or write false for none; a record that doesn't decode fails it. The
// write is an Update carrying the resourceVersion of the object edit judged, so a write that lands is judged on the
// object it replaced. On a conflict it reads the Allocation again from the API and calls edit again, casAttempts times
// at most. It returns the Allocation as stored (written or judged), nil when it is gone, and whether it wrote.
func (p *pass) casRecord(a *v1alpha1.Allocation, what string, edit func(cur *v1alpha1.Allocation, entries []v1alpha1.ShareEntry) ([]v1alpha1.ShareEntry, bool, error)) (*v1alpha1.Allocation, bool, error) {
	cur := a
	for attempt := 1; ; attempt++ {
		var entries []v1alpha1.ShareEntry
		if hasShareRecord(cur) {
			var err error
			if entries, err = v1alpha1.DecodeShares(cur.Annotations[v1alpha1.AnnotationShares]); err != nil {
				return nil, false, fmt.Errorf("Allocation %s: %w", cur.Name, err)
			}
		}
		next, write, err := edit(cur, entries)
		if err != nil || !write {
			return cur, false, err
		}
		v, err := v1alpha1.EncodeShares(next)
		if err != nil {
			return nil, false, fmt.Errorf("%s on Allocation %s: %w", what, cur.Name, err)
		}
		obj := cur.DeepCopy()
		if obj.Annotations == nil {
			obj.Annotations = map[string]string{}
		}
		obj.Annotations[v1alpha1.AnnotationShares] = v
		err = p.r.Client.Update(p.ctx, obj, owner)
		switch {
		case err == nil:
			return obj, true, nil
		case apierrors.IsNotFound(err):
			return nil, false, nil
		case !apierrors.IsConflict(err) || attempt >= casAttempts:
			return nil, false, fmt.Errorf("%s on Allocation %s: %w", what, cur.Name, err)
		}
		var fresh v1alpha1.Allocation
		if err := p.r.Reader.Get(p.ctx, client.ObjectKeyFromObject(cur), &fresh); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("read Allocation %s again after a conflict (%s): %w", cur.Name, what, err)
		}
		cur = &fresh
	}
}

// confirm is the confirm of an Instance created under a claim on an Allocation that existed (HBEP-259, phase 1, The
// share record: The confirm): a compare-and-swap on the Allocation that writes the Instance's UID into its claim. It
// returns why it is refused ("" when the claim carries the UID, written now or before): the Allocation is gone, is being
// deleted, carries a release cause or its job has started, or the claim is gone or confirmed for another Instance of
// that name. On success the pass's view of the Allocation (*a) is the stored object.
func (p *pass) confirm(in *v1alpha1.Instance, a *v1alpha1.Allocation) (refused string, err error) {
	refused, _, err = p.confirmOn(in, a)
	return refused, err
}

// confirmOn is confirm, also returning the Allocation as last read (nil once it is gone). Only a confirm that holds
// makes it the pass's view (*a): a refusal read after a conflict leaves *a as the pass observed it, coherent with the
// pass's view of the other Instances on it (loadShares), which is older than that read.
func (p *pass) confirmOn(in *v1alpha1.Instance, a *v1alpha1.Allocation) (refused string, stored *v1alpha1.Allocation, err error) {
	if a == nil {
		return "its Allocation is gone", nil, nil
	}
	deployment := p.key.Name
	stored, _, err = p.casRecord(a, "confirm Instance "+in.Name, func(cur *v1alpha1.Allocation, entries []v1alpha1.ShareEntry) ([]v1alpha1.ShareEntry, bool, error) {
		i := claimIndex(entries, deployment, in.Name)
		if i >= 0 && entries[i].UID == in.UID {
			refused = ""
			return nil, false, nil // confirmed already: a pass cut short after its confirm landed
		}
		if refused = confirmRefusal(cur, entries, i); refused != "" {
			return nil, false, nil
		}
		next := slices.Clone(entries)
		next[i].UID = in.UID
		return next, true, nil
	})
	switch {
	case err != nil:
		return "", nil, err
	case stored == nil:
		return fmt.Sprintf("its Allocation %s is gone", a.Name), nil, nil
	}
	if refused == "" {
		*a = *stored
		return "", a, nil
	}
	return refused, stored, nil
}

// confirmRefusal is why a confirm is refused on the Allocation as read (HBEP-259, phase 1, The share record: The confirm:
// "refused when the Allocation carries a release cause, is being deleted or its job has started, or when the claim is
// gone"), "" for none. i is the claim's index in the record, -1 when it is gone. A claim that carries another UID was
// confirmed for an Instance of the same name that is gone: it is spent, so it is gone for this one.
func confirmRefusal(a *v1alpha1.Allocation, entries []v1alpha1.ShareEntry, i int) string {
	switch {
	case !a.DeletionTimestamp.IsZero():
		return fmt.Sprintf("Allocation %s is being deleted", a.Name)
	case a.Annotations[v1alpha1.AnnotationReleaseCause] != "":
		return fmt.Sprintf("Allocation %s carries a release cause (%s)", a.Name, a.Annotations[v1alpha1.AnnotationReleaseCause])
	case !notYetRunning(a):
		return fmt.Sprintf("Allocation %s's job has started (%s)", a.Name, a.Status.AtProvider.Phase)
	case i < 0:
		return fmt.Sprintf("its claim is gone from Allocation %s's share record", a.Name)
	case entries[i].UID != "":
		return fmt.Sprintf("its claim on Allocation %s was confirmed for another Instance of its name, which is gone", a.Name)
	}
	return ""
}

// unconfirmed reports whether a pending Instance this placement joined to an Allocation has no confirmed claim there yet
// (HBEP-259, phase 1, The confirm: the resume rule): it carries the joined mark, and its claim in the Allocation's share
// record is missing or lacks its UID. Such an Instance is never instructed (pending); its deployment's pass confirms it
// first, or ends it. A creator's Instance carries no mark, and its claim is confirmed in its
// Allocation's create request, so a hand-made claim with no uid under a creator's Instance (PR C's and E's records) is
// never read as unconfirmed. A record that doesn't decode reads as unconfirmed, and its confirm fails the pass.
func (p *pass) unconfirmed(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) bool {
	if joinedOf(in) == "" || alloc == nil || (in.Status.Phase != "" && in.Status.Phase != v1alpha1.InstancePending) {
		return false
	}
	if !hasShareRecord(alloc) {
		return true
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return true
	}
	i := claimIndex(entries, p.key.Name, in.Name)
	return i < 0 || entries[i].UID != in.UID
}

// resumeConfirm is the resume rule (HBEP-259, phase 1, The confirm): a pending Instance of this deployment joined to a
// group Allocation whose claim lacks its UID is confirmed before it can be instructed, and before anything else of the
// pass acts on it (instance), so a refusal is never taken for the Instance's failure. A conflict is retried on a fresh
// read (casRecord), and one that persists fails the pass; a refusal ends the Instance Drained, owing nothing: no release
// (nothing failed), so no ended-alone mark, no failure streak and no hold. The end is made with the Allocation as the
// pass read it, with the other deployments' Instances on it (loadShares), so its claim goes with the end (endAlone), or
// with the Allocation when it is being deleted. It reports whether the Instance ended.
//
// An Instance being deleted, of a deployment shutting down, or of an earlier deployment of the same name (stale) is never
// confirmed, since it is not one this deployment places, and it ends here, Drained and owing nothing, before any rule
// that follows could take it for a failure (allocationFailed) or release another deployment's Allocation for it. And
// when the confirm was refused on a read after a conflict, the pass's view of the other deployments' Instances on the
// Allocation is older than that read, so no idle anchor is written from it: the claim goes first, from the read
// Allocation, while the Instance still holds its drain finalizer, then the end is made without the Allocation.
func (p *pass) resumeConfirm(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) (bool, error) {
	if !p.unconfirmed(in, alloc) {
		return false, nil
	}
	if !in.DeletionTimestamp.IsZero() || p.shutdown || p.stale[in.UID] {
		return true, p.end(in, alloc, v1alpha1.ReasonDrained, fmt.Sprintf("it goes before its placement on Allocation %s was confirmed", alloc.Name), false)
	}
	name, read := alloc.Name, alloc.ResourceVersion
	refused, stored, err := p.confirmOn(in, alloc)
	if err != nil || refused == "" {
		return false, err
	}
	msg := fmt.Sprintf("its placement on Allocation %s was not confirmed: %s", name, refused)
	if stored == nil || stored.ResourceVersion == read {
		return true, p.end(in, stored, v1alpha1.ReasonDrained, msg, false)
	}
	if err := p.endAlone(in, stored.DeepCopy()); err != nil {
		return true, err
	}
	return true, p.end(in, nil, v1alpha1.ReasonDrained, msg, false)
}

// endJoinedWithoutAllocation ends a joined Instance whose Allocation is gone (HBEP-259, phase 1, The joined mark): no
// Allocation is ever created under its name, as ensureAllocation would for a pending Instance cut off from its Allocation;
// it ends Drained if it never had a start instruction (its group's Allocation went before its job started), owing
// nothing, else AllocationLost, as today. An Instance an executing Operation committed to waits for that Operation's act,
// as a pending Instance with no Allocation does.
func (p *pass) endJoinedWithoutAllocation(in *v1alpha1.Instance) error {
	if in.Status.StartInstructionTime != nil {
		return p.end(in, nil, v1alpha1.ReasonAllocationLost, "its Allocation no longer exists", true)
	}
	if p.committedInstance(in) {
		return nil
	}
	return p.end(in, nil, v1alpha1.ReasonDrained, "the shared Allocation it joined is gone, before its job started", false)
}

// groupAllocs reads, from the API, the Allocations of every member of the group, by each one's model-deployment label
// and its spec.modelDeploymentRef as observe reads its own, oldest first.
func (p *pass) groupAllocs(g shareGroup) ([]*v1alpha1.Allocation, error) {
	var out []*v1alpha1.Allocation
	for _, name := range orderedKeys(g.members) {
		var al v1alpha1.AllocationList
		if err := p.r.Reader.List(p.ctx, &al, client.InNamespace(p.key.Namespace), client.MatchingLabels{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(name)}); err != nil {
			return nil, fmt.Errorf("list the Allocations of %s, of the share group: %w", name, err)
		}
		for i := range al.Items {
			if a := &al.Items[i]; a.Spec.ModelDeploymentRef != nil && a.Spec.ModelDeploymentRef.Name == name {
				out = append(out, a)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.CreationTimestamp.Before(&b.CreationTimestamp)
		}
		return a.Name < b.Name
	})
	return out, nil
}

// instancesOn reads, from the API, the Instances of the namespace on each of the Allocations, by Allocation name: an
// Instance on one (boundTo), so a joined Instance of an earlier Allocation of the same name isn't taken for one on it.
func (p *pass) instancesOn(allocs []*v1alpha1.Allocation) (map[string][]*v1alpha1.Instance, error) {
	byName := map[string]*v1alpha1.Allocation{}
	for _, a := range allocs {
		byName[a.Name] = a
	}
	var il v1alpha1.InstanceList
	if err := p.r.Reader.List(p.ctx, &il, client.InNamespace(p.key.Namespace)); err != nil {
		return nil, fmt.Errorf("list the Instances on the share group's Allocations: %w", err)
	}
	out := map[string][]*v1alpha1.Instance{}
	for i := range il.Items {
		in := &il.Items[i]
		if a := byName[in.Spec.AllocationRef.Name]; a != nil && boundTo(in, a) {
			out[a.Name] = append(out[a.Name], in)
		}
	}
	return out, nil
}

// placeInGroup is a member's group step (HBEP-259, phase 1, Placement: Joining only before a job starts), the first of
// its placement, under its group's lock (provisionWith). It reads the group's Allocations, removes the claims on them
// that can no longer be used (cleanClaims), and then:
//  1. reuses its own unused claim (an entry with no uid and no Instance of that name) on one whose job hasn't started,
//     creating the Instance under it: a retry after a failed create, or a restart between the claim and the create,
//     places once;
//  2. otherwise claims room on the first, oldest first, that has room for its share (noRoom), by compare-and-swap,
//     and creates its Instance under the claim;
//  3. otherwise passes, and the submit steps create its own Allocation, with its confirmed claim and the shareable mark.
//
// An Instance created here is confirmed at once (createJoined). It returns stepPlaced when it created an Instance,
// stepPassed when it created none, stepStopped on an error or a deployment gone.
func (p *pass) placeInGroup(g shareGroup, pred *v1alpha1.Instance, o placeOpts) (stepResult, error) {
	allocs, err := p.groupAllocs(g)
	if err != nil || len(allocs) == 0 {
		return stepPassed, err
	}
	on, err := p.instancesOn(allocs)
	if err != nil {
		return stepStopped, err
	}
	var kept []*v1alpha1.Allocation
	for _, a := range allocs {
		stored, err := p.cleanClaims(a, on[a.Name], g)
		if err != nil {
			return stepStopped, err
		}
		if stored != nil {
			kept = append(kept, stored)
		}
	}
	for _, a := range kept {
		name, ok := p.unusedClaim(a)
		if !ok {
			continue
		}
		pv, t := p.joinTarget(a, o)
		if t == nil || joinRefusal(a) != "" {
			continue
		}
		return p.createJoined(pv, t, pred, a, name, o)
	}
	name, err := randomName(truncate(p.md.Name, 40))
	if err != nil {
		return stepStopped, err
	}
	for _, a := range kept {
		pv, t := p.joinTarget(a, o)
		if t == nil {
			continue
		}
		mine := p.claimFor(name, "") // only once the sizing passed, which checks spec.resources (sharedSizingRefusal)
		if p.noRoom(a, pv, t, on[a.Name], g, mine) != "" {
			continue
		}
		claimed, wrote, err := p.claimOn(a, pv, t, on[a.Name], g, mine)
		if err != nil {
			return stepStopped, err
		}
		if !wrote {
			continue
		}
		return p.createJoined(pv, t, pred, claimed, name, o)
	}
	return stepPassed, nil
}

// joinTarget is the per-Provider check of a placement on a group Allocation: its Provider is one the deployment allows,
// a batch Provider this placement may try (o's filters, as placementOrder's), and it passes targetOf (usable, its
// class's current ID, no pause, the sizing). nil when it doesn't.
func (p *pass) joinTarget(a *v1alpha1.Allocation, o placeOpts) (*providerView, *placeTarget) {
	pv := p.pvOf(a.Labels)
	if pv == nil || !slices.Contains(p.providers, pv) || pv.name == o.skip || o.skipProviders[pv.name] || (o.only != "" && pv.name != o.only) {
		return nil, nil
	}
	t := p.targetOf(pv, o, false)
	if t == nil {
		return nil, nil
	}
	return pv, t
}

// joinRefusal is why an Allocation takes no member's Instance now, from what it carries, "" for none (HBEP-259, phase 1,
// Placement: Joining only before a job starts, and the release gate): it is being deleted, carries a release cause, is
// marked kept warm by an Operation, its job has started, or it isn't marked shareable with a share record.
func joinRefusal(a *v1alpha1.Allocation) string {
	switch {
	case !a.DeletionTimestamp.IsZero():
		return "it is being deleted"
	case a.Annotations[v1alpha1.AnnotationReleaseCause] != "":
		return "it carries a release cause"
	case a.Annotations[v1alpha1.AnnotationKeptWarm] != "":
		return "an Operation marked it kept warm"
	case !notYetRunning(a):
		return "its job has started"
	case a.Annotations[v1alpha1.AnnotationShareable] != "true" || !hasShareRecord(a):
		return "it is not marked shareable"
	}
	return ""
}

// noRoom is why the Allocation has no room for this deployment's claim mine, "" when it has (HBEP-259, phase 1, Placement:
// The group and Joining only before a job starts; Validation by the controller): joinRefusal; this deployment may never
// place on it again (neverBack); its job's request doesn't fit this deployment's sizing; this deployment is on it
// already (its creator, a claim or a live Instance); a deployment on it (its creator, a claim or an Instance) isn't in the
// group, which is read as a clique; the shares on mine's device, with mine, sum to more than the partition's gpuMemory
// minus a headroom of 5% of it; or the claims' host shares, with mine, sum to more than the job's request.
func (p *pass) noRoom(a *v1alpha1.Allocation, pv *providerView, t *placeTarget, onA []*v1alpha1.Instance, g shareGroup, mine v1alpha1.ShareEntry) string {
	if why := joinRefusal(a); why != "" {
		return why
	}
	if p.neverBack(a) {
		return "an Instance of this deployment failed on it"
	}
	if !fits(a, t.params) {
		return "its job's request doesn't fit this deployment's"
	}
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return "its share record doesn't decode"
	}
	on := map[string]bool{}
	if ref := a.Spec.ModelDeploymentRef; ref != nil && ref.Name != "" {
		on[ref.Name] = true
	}
	for _, in := range onA {
		// Another deployment's Instance, live or ended, makes it a deployment on the Allocation (Who sees whom); this
		// deployment's own ended Instance doesn't keep it off: only never-back does, for one that failed there.
		if d, ok := controllerDeployment(in); ok && (d != p.key.Name || !ended(in)) {
			on[d] = true
		}
	}
	var device int64
	var cpus int64
	mem := resource.Quantity{}
	for _, e := range entries {
		on[e.Deployment] = true
		if e.GPUIndex == mine.GPUIndex {
			device += e.GPUMemory.Value()
		}
		cpus += int64(e.CPUsPerGPU)
		mem.Add(e.MemPerGPU)
	}
	if on[p.key.Name] {
		return "this deployment is on it already"
	}
	for _, d := range orderedKeys(on) {
		if g.members[d] == nil {
			return fmt.Sprintf("deployment %s, on it, and this one don't name each other", d)
		}
	}
	if gm := pv.partition.GPUMemory; gm == nil || !withinHeadroom(device+mine.GPUMemory.Value(), gm.Value()) {
		return "the shares on its device would exceed its gpuMemory minus a headroom of 5%"
	}
	mem.Add(mine.MemPerGPU)
	if b := a.Spec.ForProvider.Batch; cpus+int64(mine.CPUsPerGPU) > int64(b.CPUsPerTask) || mem.Cmp(b.Memory) > 0 {
		return "the claims' host shares would exceed its job's request"
	}
	return ""
}

// claimOn writes this deployment's claim mine into the Allocation's share record by compare-and-swap, judged again on
// each fresh read after a conflict (noRoom), so a concurrent claim that took the room first wins and this one passes on
// (HBEP-259, phase 1, Placement: Joining; The share record). It returns the Allocation as stored and whether the claim was
// written.
func (p *pass) claimOn(a *v1alpha1.Allocation, pv *providerView, t *placeTarget, onA []*v1alpha1.Instance, g shareGroup, mine v1alpha1.ShareEntry) (*v1alpha1.Allocation, bool, error) {
	stored, wrote, err := p.casRecord(a, "claim room for Instance "+mine.Instance, func(cur *v1alpha1.Allocation, entries []v1alpha1.ShareEntry) ([]v1alpha1.ShareEntry, bool, error) {
		if p.noRoom(cur, pv, t, onA, g, mine) != "" {
			return nil, false, nil
		}
		return append(slices.Clone(entries), mine), true, nil
	})
	if err != nil || !wrote {
		return nil, false, err
	}
	return stored, true, nil
}

// unusedClaim returns the name of this deployment's unused claim on the Allocation: an entry with no uid and no Instance
// of this deployment of that name (HBEP-259, phase 1, The share record: "A pass that finds its deployment's own entry with
// no Instance of that name creates the Instance under it"; "Only an unconfirmed entry is reused so").
func (p *pass) unusedClaim(a *v1alpha1.Allocation) (string, bool) {
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return "", false
	}
	for _, e := range entries {
		if e.Deployment == p.key.Name && e.UID == "" && p.instanceNamed(e.Instance) == nil {
			return e.Instance, true
		}
	}
	return "", false
}

// createJoined creates this deployment's Instance under its claim on an Allocation that exists, with the claim's name and
// the joined mark, under the Provider's slot lock, as a warm placement's create is (a new primary changes the reserved
// slots and the admission headroom: placeOnWarm), and then confirms it (confirm). A refused confirm leaves the Instance
// pending and unconfirmed for its deployment's next pass, which reads the Allocation's other Instances and ends it Drained
// (resumeConfirm); a failed create leaves the claim for the next placement to reuse.
func (p *pass) createJoined(pv *providerView, t *placeTarget, pred *v1alpha1.Instance, a *v1alpha1.Allocation, name string, o placeOpts) (stepResult, error) {
	o.name, o.joined = name, a.UID
	l := p.r.slots().slotLock(pv.name)
	l.Lock()
	in, err := p.createInstance(pv, t.cid, pred, a.Name, o)
	l.Unlock()
	if err != nil {
		if errors.Is(err, errDeploymentGone) {
			return stepStopped, nil
		}
		return stepStopped, err
	}
	refused, err := p.confirm(in, a)
	if err != nil {
		return stepPlaced, err
	}
	if refused != "" {
		p.at(p.now.Add(time.Second))
	}
	return stepPlaced, nil
}

// cleanClaims removes from a group Allocation's share record the claims that can no longer be used (HBEP-259, phase 1,
// The share record: An entry goes), when a member places (placeInGroup), reading by name each deployment with a claim
// there that isn't of the group (removeUnusable). It returns the Allocation as stored, nil once it is gone.
func (p *pass) cleanClaims(a *v1alpha1.Allocation, onA []*v1alpha1.Instance, g shareGroup) (*v1alpha1.Allocation, error) {
	if !hasShareRecord(a) || !a.DeletionTimestamp.IsZero() {
		return a, nil
	}
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return nil, fmt.Errorf("Allocation %s: %w", a.Name, err)
	}
	gone := map[string]bool{}
	for d, md := range g.members {
		if d != p.key.Name {
			gone[d] = wantsNone(md, p.now)
		}
	}
	for _, e := range entries {
		if e.Deployment == p.key.Name || g.members[e.Deployment] != nil || gone[e.Deployment] {
			continue
		}
		md, err := p.readDeployment(e.Deployment)
		if err != nil {
			return nil, err
		}
		gone[e.Deployment] = wantsNone(md, p.now)
	}
	return p.removeUnusable(a, onA, gone)
}

// cleanRecords is "An entry goes" on every pass (HBEP-259, phase 1, The share record: "any pass
// removes an entry whose deployment is gone or being deleted, or no longer wants that Instance"): from each share record
// the pass read with the Instances on it and its deployments (p.shares, loadShares), it removes the claims that can no
// longer be used (removeUnusable), with no read beyond loadShares'. This deployment's own claims count as such a
// deployment's while it wants no Instance (wantsNone).
func (p *pass) cleanRecords() error {
	if len(p.shares) == 0 {
		return nil
	}
	for _, name := range orderedKeys(p.shares) {
		a := p.allocNamed(name)
		if a == nil {
			continue
		}
		gone := map[string]bool{p.key.Name: wantsNone(p.md, p.now)}
		for d, md := range p.shares[name].mds {
			gone[d] = wantsNone(md, p.now)
		}
		stored, err := p.removeUnusable(a, p.instsOn(name), gone)
		if err != nil {
			return err
		}
		if stored != nil {
			*a = *stored
		}
	}
	return nil
}

// wantsNone reports whether a deployment wants no Instance (HBEP-259, phase 1, An entry goes: "whose deployment is gone or
// being deleted, or no longer wants that Instance"): it is gone, being deleted, managed, ended or past its end time, or
// asks for no Instance (deploymentspec.ShutsDown).
func wantsNone(md *v1alpha1.ModelDeployment, now time.Time) bool {
	down, _ := deploymentspec.ShutsDown(md, now)
	return down
}

// removeUnusable removes from the Allocation's share record, by compare-and-swap, the claims that can no longer be used
// (claimUnusable): this deployment's unconfirmed claim with no Instance once the Allocation's job has started or it
// carries a release cause, its confirmed claim whose Instance is gone (spent), and a claim of a deployment that wants no
// Instance (gone; wantsNone) whose Instance is gone or ended cleanly: a failed Instance's claim goes only by its own
// deployment's pass (endAlone), and a live one's when it ends. Nothing is written on an Allocation being deleted: its
// claims go with it. It returns the Allocation as stored, nil once it is gone.
func (p *pass) removeUnusable(a *v1alpha1.Allocation, onA []*v1alpha1.Instance, gone map[string]bool) (*v1alpha1.Allocation, error) {
	if !hasShareRecord(a) || !a.DeletionTimestamp.IsZero() {
		return a, nil
	}
	stored, _, err := p.casRecord(a, "remove the claims that can no longer be used", func(cur *v1alpha1.Allocation, entries []v1alpha1.ShareEntry) ([]v1alpha1.ShareEntry, bool, error) {
		if !cur.DeletionTimestamp.IsZero() {
			return nil, false, nil
		}
		var kept []v1alpha1.ShareEntry
		for _, e := range entries {
			if !p.claimUnusable(cur, e, onA, gone) {
				kept = append(kept, e)
				continue
			}
			if e.Deployment == p.key.Name && !gone[p.key.Name] {
				continue // this deployment's own claim, judged on its own Instances, which no other pass creates
			}
			// Another deployment's claim: its Instance may have been created since the pass listed the Instances, so it
			// is read again, and the claim stays while that Instance lives or failed (a failed one's goes only by its
			// own deployment's pass).
			var in v1alpha1.Instance
			switch err := p.r.Reader.Get(p.ctx, client.ObjectKey{Namespace: cur.Namespace, Name: e.Instance}, &in); {
			case apierrors.IsNotFound(err) && e.UID == "":
				// An unconfirmed claim with no Instance is its deployment's next placement's: whether that deployment wants
				// no Instance is read again, since the pass read it before it read this record (a deployment scaled up or
				// created again since may have just written it).
				md, err := p.readDeployment(e.Deployment)
				if err != nil {
					return nil, false, err
				}
				if !wantsNone(md, p.now) {
					kept = append(kept, e)
				}
			case apierrors.IsNotFound(err):
			case err != nil:
				return nil, false, fmt.Errorf("read Instance %s before removing its claim from Allocation %s: %w", e.Instance, cur.Name, err)
			case claimsInstance(&in, e, cur) && (!ended(&in) || releaseRequired(&in)):
				kept = append(kept, e)
			}
		}
		if len(kept) == len(entries) {
			return nil, false, nil
		}
		// A device that overflowed keeps its judgement once these claims have left (recordOverflow): its refusal record
		// first, judged on the record this write replaces; with the job's agent not registered with this controller, the
		// confirmed claims stay until it is, and only the unconfirmed ones go.
		if dropsConfirmed(entries, kept) {
			removable, err := p.recordOverflow(cur, entries, kept, onA)
			if err != nil {
				return nil, false, err
			}
			if !removable {
				var held []v1alpha1.ShareEntry
				for _, e := range entries {
					if e.UID != "" || claimIndex(kept, e.Deployment, e.Instance) >= 0 {
						held = append(held, e)
					}
				}
				if len(held) == len(entries) {
					return nil, false, nil
				}
				kept = held
			}
		}
		return kept, true, nil
	})
	return stored, err
}

// claimUnusable reports whether removeUnusable removes the claim e from the Allocation's record.
func (p *pass) claimUnusable(a *v1alpha1.Allocation, e v1alpha1.ShareEntry, onA []*v1alpha1.Instance, gone map[string]bool) bool {
	if e.Deployment == p.key.Name && !gone[p.key.Name] {
		own := p.instanceNamed(e.Instance)
		if e.UID != "" {
			return own == nil || own.UID != e.UID
		}
		return own == nil && (!notYetRunning(a) || a.Annotations[v1alpha1.AnnotationReleaseCause] != "")
	}
	if !gone[e.Deployment] {
		return false
	}
	for _, in := range onA {
		if in.Name == e.Instance && claimsInstance(in, e, a) && (!ended(in) || releaseRequired(in)) {
			return false
		}
	}
	return true
}

// claimsInstance reports whether the Instance is the one the claim e on the Allocation a names: of the claim's
// deployment, on that Allocation (for a joined Instance, the one its mark names), and, for a confirmed claim, of the
// claim's UID.
func claimsInstance(in *v1alpha1.Instance, e v1alpha1.ShareEntry, a *v1alpha1.Allocation) bool {
	d, ok := controllerDeployment(in)
	return ok && d == e.Deployment && in.Spec.AllocationRef.Name == a.Name &&
		(joinedOf(in) == "" || joinedOf(in) == a.UID) && (e.UID == "" || in.UID == e.UID)
}
