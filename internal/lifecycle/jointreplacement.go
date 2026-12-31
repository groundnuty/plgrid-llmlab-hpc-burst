package lifecycle

import (
	"encoding/json"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// A shared Allocation's handover (HBEP-259, phase 1, Handover: One slot; One time, every member at once; HBEP-7,
// Provisioning, Per-user limits).
//
//   - One slot: a shared Allocation reserves one replacement slot while at least one of its members would reserve one
//     (reservedAndReadsFrom), which the joint replacement takes.
//   - One time: a primary on a shared Allocation takes its replacement's planned time as the earliest of its members'
//     own planned times (jointTime), so every member reaches the joint replacement's time together, before its job
//     starts. The first member to reach it creates it, as any replacement is created, and its create request carries,
//     beside its own claim confirmed (markShareable), an unconfirmed claim for every other member that will need a
//     replacement (jointClaims), each naming an Instance by a name the first member chooses.
//   - A member with a seat on a group Allocation whose job hasn't started (its own unused claim there, or room for its
//     claim) needs no slot and no room under the per-user caps for its replacement, since no job is submitted for it
//     (groupSeat): its replacement is placed beside its primary there, under its claim, and confirmed (placeInGroup).
//     A member whose seat is gone (the job started before it confirmed) hands over by HBEP-7's rules, at host-dialed
//     mode's cap of 2 with no-overlap mode's planned gap.
//
// Every read here happens only for a primary on an Allocation with a share record, or for a member of a share group.

// jointMember is another deployment's Instance on a shared Allocation whose replacement HBEP-7 would plan, with its own
// planned replacement time.
type jointMember struct {
	md *v1alpha1.ModelDeployment
	in *v1alpha1.Instance
	at time.Time
}

// jointMembers are, for a shared Allocation a the pass read with its deployments (p.shares), on the Provider pv, every
// other deployment's Instance on it whose replacement HBEP-7 would plan: countable (not draining, ended or deleting),
// its deployment existing and not being deleted, serving past that Instance's drain start (servesPast, which a windowed
// or ended deployment never does), and not held by a crash-loop hold of that Instance's deployment ID in the
// Provider's class ("the joint replacement claims no room for" a held member). Each comes with its own planned time:
// its drain start (its lease end, else the Allocation's hard end, by its own routing), its own start-to-ready, and the
// Provider's planning wait and margin (replacementTime).
func (p *pass) jointMembers(a *v1alpha1.Allocation, pv *providerView) ([]jointMember, error) {
	sv := p.shares[a.Name]
	if sv == nil || !hasShareRecord(a) || pv == nil || pv.profile == nil || !pv.hasClass || a.Status.AtProvider.StartTime == nil {
		return nil, nil
	}
	var out []jointMember
	for _, in := range sv.others {
		if !countable(in) {
			continue
		}
		d, ok := controllerDeployment(in)
		md := sv.mds[d]
		if !ok || md == nil || !md.DeletionTimestamp.IsZero() {
			continue
		}
		leaseEnd := in.Status.LeaseEnd
		if leaseEnd == nil {
			leaseEnd = a.Status.AtProvider.HardEnd
		}
		if leaseEnd == nil {
			continue
		}
		ds, err := v1alpha1.DrainStart(leaseEnd.Time, pv.profile.Spec, md.Spec.Routing)
		if err != nil || !servesPast(md, ds) {
			continue
		}
		held, err := p.memberHeld(md, in, pv.class)
		if err != nil {
			return nil, err
		}
		if held {
			continue
		}
		at := replacementTime(ds, a.Status.AtProvider.StartTime.Time, p.planningWaits(pv), startToReady(md, pv.class), pv.settings.handoverMargin)
		out = append(out, jointMember{md: md, in: in, at: at})
	}
	return out, nil
}

// memberHeld reports whether another deployment's Instance is held by a crash-loop hold (HBEP-7, The crash-loop hold):
// an unlifted hold record of that deployment for the Instance's deployment ID in the class, as its own pass reads its
// records (applyHolds).
func (p *pass) memberHeld(md *v1alpha1.ModelDeployment, in *v1alpha1.Instance, class v1alpha1.AcceleratorClass) (bool, error) {
	var list appsv1.ControllerRevisionList
	if err := p.r.Reader.List(p.ctx, &list, client.InNamespace(md.Namespace), client.MatchingLabels{
		v1alpha1.LabelRecord:          v1alpha1.RecordCrashLoopHold,
		v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(md.Name),
	}); err != nil {
		return false, fmt.Errorf("list the crash-loop hold records of %s, a deployment on a shared Allocation: %w", md.Name, err)
	}
	for _, rec := range list.Items {
		if rec.Annotations[v1alpha1.AnnotationModelDeployment] != md.Name || rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] != "" {
			continue
		}
		var d holdData
		if json.Unmarshal(rec.Data.Raw, &d) != nil {
			continue
		}
		if d.DeploymentID == in.Spec.DeploymentID && d.Class == class {
			return true, nil
		}
	}
	return false, nil
}

// jointTime is the planned time of the replacement of a primary on a shared Allocation a: the earliest of own, the
// primary's own planned time, and its members' (jointMembers), so the joint replacement is due when the first member
// needs it, and every member reaches it before its job starts (HBEP-259, phase 1, Handover: "The joint replacement is
// due at the earliest of the members' planned times"). For any other Allocation it is own.
func (p *pass) jointTime(a *v1alpha1.Allocation, pv *providerView, own time.Time) (time.Time, error) {
	ms, err := p.jointMembers(a, pv)
	if err != nil {
		return own, err
	}
	for _, m := range ms {
		if m.at.Before(own) {
			own = m.at
		}
	}
	return own, nil
}

// jointClaims are the claims a joint replacement's create request carries for every other member that will need a
// replacement (HBEP-259, phase 1, Handover: "in its create request claims room on it for every member that will need
// a replacement ... each other member's unconfirmed, naming an Instance by a name the first member chooses"): creator
// is the new Instance, the replacement of a primary on a shared Allocation the pass read with its deployments, and a
// the Allocation about to be created for it, whose create request carries creator's own claim, mine. A member is
// another deployment's Instance on the primary's Allocation whose replacement HBEP-7 would plan (jointMembers), of the
// share group this placement holds the lock of (a clique), with no live replacement of its own, in its order there; its
// claim is its spec's share and host share now, at position 0, and it is claimed only while it fits beside the claims
// before it: the shares within the partition's gpuMemory minus 5%, the host shares within the job's request (as a claim
// on an existing Allocation is judged, noRoom). nil for any other Instance.
func (p *pass) jointClaims(creator *v1alpha1.Instance, a *v1alpha1.Allocation, mine v1alpha1.ShareEntry) ([]v1alpha1.ShareEntry, error) {
	if p.placingGroup == nil {
		return nil, nil
	}
	pred := p.instanceNamed(creator.Annotations[v1alpha1.AnnotationPredecessor])
	if pred == nil {
		return nil, nil
	}
	old := p.allocFor(pred)
	if old == nil || !hasShareRecord(old) {
		return nil, nil
	}
	ms, err := p.jointMembers(old, p.pvOf(old.Labels))
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	pv, b := p.pvOf(a.Labels), a.Spec.ForProvider.Batch
	if pv == nil || pv.partition.GPUMemory == nil || b == nil {
		return nil, nil
	}
	var il v1alpha1.InstanceList
	if err := p.r.Reader.List(p.ctx, &il, client.InNamespace(p.key.Namespace)); err != nil {
		return nil, fmt.Errorf("list the Instances of the members of the joint replacement %s: %w", a.Name, err)
	}
	replaced := map[string]bool{} // deployment/Instance name of a member's Instance that has a live replacement
	for i := range il.Items {
		in := &il.Items[i]
		if d, ok := controllerDeployment(in); ok && !ended(in) && in.Annotations[v1alpha1.AnnotationPredecessor] != "" {
			replaced[d+"/"+in.Annotations[v1alpha1.AnnotationPredecessor]] = true
		}
	}
	device, cpus := mine.GPUMemory.Value(), int64(mine.CPUsPerGPU)
	mem := mine.MemPerGPU.DeepCopy()
	var out []v1alpha1.ShareEntry
	for _, m := range ms {
		r := m.md.Spec.Resources
		if p.placingGroup.members[m.md.Name] == nil || replaced[m.md.Name+"/"+m.in.Name] || m.md.Spec.Share == nil ||
			r == nil || r.CPUsPerGPU == nil || r.MemPerGPU == nil {
			continue
		}
		share := m.md.Spec.Share.GPUMemory
		next := mem.DeepCopy()
		next.Add(*r.MemPerGPU)
		if !withinHeadroom(device+share.Value(), pv.partition.GPUMemory.Value()) || cpus+int64(*r.CPUsPerGPU) > int64(b.CPUsPerTask) || next.Cmp(b.Memory) > 0 {
			continue
		}
		name, err := randomName(truncate(m.md.Name, 40))
		if err != nil {
			return nil, err
		}
		device, cpus, mem = device+share.Value(), cpus+int64(*r.CPUsPerGPU), next
		out = append(out, v1alpha1.ShareEntry{Deployment: m.md.Name, Instance: name, GPUIndex: 0,
			GPUMemory: share.DeepCopy(), CPUsPerGPU: *r.CPUsPerGPU, MemPerGPU: r.MemPerGPU.DeepCopy()})
	}
	return out, nil
}

// groupSeat reports whether this deployment, a member of a share group, has a seat for a new Instance on one of its
// group's Allocations whose job hasn't started: its own unused claim there, or room for its claim (noRoom), on an
// Allocation it may join (joinRefusal, joinTarget). Such a placement submits no job, so it needs no slot and no room
// under the per-user caps (decideOverlap). It reads what placement reads (groupAllocs, instancesOn), and removes the
// claims that can no longer be used as placement does (cleanClaims), with no lock: the placement judges again under the
// group's lock.
func (p *pass) groupSeat() (bool, error) {
	if !p.sharesPlacement() || p.md.Spec.Resources == nil || p.md.Spec.Resources.CPUsPerGPU == nil || p.md.Spec.Resources.MemPerGPU == nil {
		return false, nil
	}
	g, err := p.group()
	if err != nil {
		return false, err
	}
	allocs, err := p.groupAllocs(g)
	if err != nil || len(allocs) == 0 {
		return false, err
	}
	on, err := p.instancesOn(allocs)
	if err != nil {
		return false, err
	}
	for _, a := range allocs {
		// The claims that can no longer be used go first, as placement removes them (cleanClaims): this deployment's
		// unconfirmed claim on a group Allocation whose job started, a joint replacement's it never used, is one.
		stored, err := p.cleanClaims(a, on[a.Name], g)
		if err != nil {
			return false, err
		}
		if stored == nil {
			continue
		}
		a = stored
		pv, t := p.joinTarget(a, placeOpts{})
		if t == nil || joinRefusal(a) != "" {
			continue
		}
		if _, ok := p.unusedClaim(a); ok {
			return true, nil
		}
		if p.noRoom(a, pv, t, on[a.Name], g, p.claimFor("", "")) == "" {
			return true, nil
		}
	}
	return false, nil
}
