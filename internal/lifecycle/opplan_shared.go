package lifecycle

// An Operation's plan for an Allocation with a share record (HBEP-259, phase 1, Retention; HBEP-7, Retention, In an
// Operation's plan). Retention releases an empty shared Allocation only when every one of its deployments releases it
// by its own policy, so at the latest of their release times (releaseEmptyShared); the plan says so too, so it never
// says "release" for an Allocation another member's Keep holds, and an approved release never takes it from under that
// member. While an Instance of another deployment lives on it, it is kept: the plan takes none of them. Like the rest
// of the planner it is pure: it writes nothing, asks for no pass and reads no clock.

import (
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// sharedPlanMembers are, for an Allocation with a share record that the pass read with its deployments (p.shares),
// every one of its deployments as the plan reads its retention: this deployment by the plan's view v (b.view), every
// other one structurally, as a plan reads any policy: its deletion, its end time, the profile's maxIdle and its
// releaseWhenUnusable, its policy in a copy of the Allocation (sharedMembers). nil for any other Allocation, whose plan
// is as before.
func (b *planBuilder) sharedPlanMembers(a *v1alpha1.Allocation, v fateView) []sharedMember {
	if a == nil || !hasShareRecord(a) {
		return nil
	}
	sv := b.p.shares[a.Name]
	if sv == nil {
		return nil
	}
	return b.p.sharedMembers(a, sv, v, func(md *v1alpha1.ModelDeployment) fateView {
		o := fateView{deleted: md == nil || !md.DeletionTimestamp.IsZero(), endTime: memberEndTime(md), maxIdle: v.maxIdle}
		o.releaseWhenUnusable = !o.deleted && releaseWhenUnusableOf(md)
		return o
	})
}

// sharedFate is allocationFate for a shared Allocation's deployments: released at once only when every one of them
// releases it (the effect is this deployment's, the first: cancelled when its job hasn't started, else released); else
// kept, until the latest of the keep dates, or until its hard end when any of them keeps it until then.
func sharedFate(members []sharedMember, at time.Time) (v1alpha1.PlanEffect, time.Time) {
	var until time.Time
	keep, hard := false, false
	for _, m := range members {
		e, u := allocationFate(m.a, m.v, at)
		if e != v1alpha1.PlanEffectKeep {
			continue
		}
		keep = true
		if u.IsZero() {
			hard = true
		} else if u.After(until) {
			until = u
		}
	}
	switch {
	case !keep:
		return allocationFate(members[0].a, members[0].v, at)
	case hard:
		return v1alpha1.PlanEffectKeep, time.Time{}
	}
	return v1alpha1.PlanEffectKeep, until
}

// sharedKeepNeeds is shutdownKeepNeeds for a shared Allocation the shutdown keeps and takes no Instance on: its
// retention then releases it before its hard end only when every one of its deployments does (releasesBeforeHardEnd,
// each by its own view; endsNow is this deployment's alone).
func sharedKeepNeeds(members []sharedMember, endsNow bool, until time.Time) (bool, string) {
	for i, m := range members {
		if !releasesBeforeHardEnd(m.a, m.v, endsNow && i == 0) {
			return false, ruleKeep + ", until " + keepDate(until)
		}
	}
	return true, ruleKeepReleased + ", until " + keepDate(until)
}

// liveCoTenant is an Instance of another deployment that lives on the shared Allocation, as the pass read them
// (p.shares), nil for none: the plan takes no other deployment's Instance, so the Allocation stays while it lives.
func (b *planBuilder) liveCoTenant(a *v1alpha1.Allocation) *v1alpha1.Instance {
	if sv := b.p.shares[a.Name]; sv != nil {
		for _, in := range sv.others {
			if !ended(in) {
				return in
			}
		}
	}
	return nil
}
