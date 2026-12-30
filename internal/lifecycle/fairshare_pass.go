package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The pass's part of fair yielding (fairshare.go): for each Provider with a cap in force on which this deployment has an
// Allocation, decide under the Provider's lock and, as the step's owner, mark, then act; resume a step of ours a pass cut
// short; report what the cap can't free.

// fairShare runs the cap for this pass. It runs in every pass of a deployment that exists, a shutdown pass included,
// after placement (a placed-on warm Allocation is no longer empty, and its GPUs were counted already) and before
// retention, which releases a marked empty Allocation (retentionFate). Its failure does not hold back retention or the
// status write.
func (p *pass) fairShare() error {
	if p.md == nil {
		return nil
	}
	var errs []error
	errs = append(errs, p.resumeFairShareSteps())
	// Every Provider this deployment holds an Allocation on, the ones it no longer allows included (pvByName holds the
	// referenced ones too): its pass is the only one that acts on its own step there, so skipping one would leave every
	// other deployment's pass picking that step and acting on nothing.
	for _, name := range orderedKeys(p.pvByName) {
		pv := p.pvByName[name]
		if pv == nil || pv.managed || pv.prov == nil || pv.prov.Spec.FairShare == nil || !p.hasAllocationOn(pv.name) {
			continue
		}
		c, inForce, stale := fairShareOf(pv, p.now)
		if stale {
			p.fairShareEvent(pv.name, eventDegraded, v1alpha1.ReasonFairShareStale, fmt.Sprintf(
				"Provider %s's fair-share cap stands aside: its last good pending-queue read, showing %d waiting since %s, was made at %s, more than %s ago, so contention is unknown",
				pv.name, c.waiting, c.oldest.UTC().Format(time.RFC3339), pv.prov.Status.Contention.ReadTime.UTC().Format(time.RFC3339), fairShareStale))
			continue
		}
		if !inForce {
			continue
		}
		errs = append(errs, p.fairShareOn(pv, c))
	}
	return errors.Join(errs...)
}

// hasAllocationOn reports whether this deployment has an Allocation on the Provider.
func (p *pass) hasAllocationOn(provider string) bool {
	for _, a := range p.allocs {
		if onFairShareProvider(a, provider) {
			return true
		}
	}
	return false
}

// fairShareOn decides the next step on pv under its lock and, when this deployment owns it, marks it there and acts once
// the lock is let go. A step another deployment owns requeues that deployment.
func (p *pass) fairShareOn(pv *providerView, c fsCap) error {
	own := p.key.Namespace + "/" + p.key.Name
	l := p.r.slots().slotLock(pv.name)
	l.Lock()
	ctx, cancel := context.WithTimeout(p.ctx, p.r.slots().listTimeout)
	v, err := readFairShareView(ctx, p.r.Reader, pv.name)
	cancel()
	if err != nil {
		l.Unlock()
		return err
	}
	s := fairShareStep(v, pv.name, c, p.now, func(in *v1alpha1.Instance, md *v1alpha1.ModelDeployment) (time.Time, bool) {
		return naturalDrainStart(in, pv, md)
	})
	var marked bool
	var markErr error
	if (s.kind == fsRelease || s.kind == fsHandover) && s.owner == own {
		marked, markErr = p.markFairShareStep(pv.name, s)
	}
	l.Unlock()
	if gpus := s.unfreeable[own]; gpus > 0 {
		p.fairShareEvent(pv.name, eventDegraded, v1alpha1.ReasonFairShareUnfreeable, fmt.Sprintf(
			"Provider %s's fair-share cap is in force (%d waiting since %s): our running GPUs there are %d, %d over its cap of %d; this deployment holds %d of them, and its retention sets neither releaseForFairShare nor ReleaseWhenIdle, so the cap frees none of them (an approved Release Operation may)",
			pv.name, c.waiting, c.oldest.UTC().Format(time.RFC3339), s.running, s.over, c.max, gpus))
	} else {
		p.mem.forget(fairShareEventKey(p.key, pv.name, v1alpha1.ReasonFairShareUnfreeable))
	}
	if markErr != nil {
		return markErr
	}
	switch {
	case s.kind == fsNone || s.kind == fsInProgress:
		return nil
	case s.owner != own:
		if p.r.Backend != nil && p.r.Backend.Enqueue != nil {
			ns, name := splitKey(s.owner)
			p.r.Backend.Enqueue(types.NamespacedName{Namespace: ns, Name: name})
		}
		return nil
	case !marked:
		return nil
	case s.kind == fsRelease:
		a := p.allocs[s.alloc.Name]
		if a == nil {
			return nil
		}
		return p.deleteAllocation(a, fairShareCause(pv.name))
	default: // fsHandover
		in := p.instanceNamed(s.inst.Name)
		if in == nil {
			return nil
		}
		if err := p.startDrain(in); err != nil {
			return err
		}
		p.r.Recorder.Event(p.md, in, eventReplaced, v1alpha1.EventReasonEarlyHandover, fmt.Sprintf(
			"Provider %s's fair-share cap: our running GPUs there are %d, over its cap of %d, and %d of another user's GPU jobs have waited since %s; Instance %s drains now, %s before its natural drain start, its replacement ready",
			pv.name, s.running, c.max, c.waiting, c.oldest.UTC().Format(time.RFC3339), in.Name, s.drainStart.Sub(p.now).Round(time.Second)))
		return nil
	}
}

// markFairShareStep writes the step mark, the Provider and the time, on the step's Allocation and, for an early handover,
// then on its Instance (HBEP-7, Fair yielding, The step mark). It is called under the Provider's lock, so the next pass to
// take it sees the mark in its snapshot. It reports whether the Allocation carries the mark.
func (p *pass) markFairShareStep(provider string, s fsStep) (bool, error) {
	mark := fmt.Sprintf("%s at %s", provider, p.now.UTC().Format(time.RFC3339))
	a := p.allocs[s.alloc.Name]
	if a == nil {
		return false, nil
	}
	if a.Annotations[v1alpha1.AnnotationFairShareStep] == "" {
		next := a.DeepCopy()
		if next.Annotations == nil {
			next.Annotations = map[string]string{}
		}
		next.Annotations[v1alpha1.AnnotationFairShareStep] = mark
		if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
			return false, fmt.Errorf("mark Allocation %s as the fair-share cap's step on %s: %w", a.Name, provider, err)
		}
		*a = *next
	}
	if s.kind == fsHandover {
		if in := p.instanceNamed(s.inst.Name); in != nil && in.Annotations[v1alpha1.AnnotationFairShareStep] == "" {
			if err := p.setMeta(in, func(n *v1alpha1.Instance) {
				if n.Annotations == nil {
					n.Annotations = map[string]string{}
				}
				n.Annotations[v1alpha1.AnnotationFairShareStep] = mark
			}); err != nil {
				return true, fmt.Errorf("mark Instance %s as the fair-share cap's early handover on %s: %w", in.Name, provider, err)
			}
		}
	}
	return true, nil
}

// resumeFairShareSteps carries on, or abandons, a step of this deployment that a pass cut short, from the marks alone (no
// lock is needed: the mark already makes the step in progress on its Provider):
//   - a marked Allocation whose deployment no longer lets the cap free it (neither releaseForFairShare nor ReleaseWhenIdle,
//     the opt-in removed) has its mark cleared, so it follows its retention again and the Provider's next step may come
//     (HBEP-7, Fair yielding, The step mark, as amended by #861);
//   - a marked Allocation whose Instance drains, or has ended, is a step in progress: nothing to do here, and a marked
//     empty Allocation is released by retention (retentionFate) under releaseForFairShare, else by its idle limit;
//   - a marked Allocation hosting a ready Instance that is not draining is an early handover cut short between the mark
//     and the drain: it drains now only while its replacement still serves (replacementServes) and no unfinished
//     Operation takes it; otherwise the step is abandoned, its marks cleared, as it is for an Instance in any other phase
//     (a restart since): a step that can't go on never stays in progress.
func (p *pass) resumeFairShareSteps() error {
	var errs []error
	opUIDs := p.unfinishedOperationTargets()
	for _, a := range p.allocs {
		mark := a.Annotations[v1alpha1.AnnotationFairShareStep]
		if mark == "" || !a.DeletionTimestamp.IsZero() {
			continue
		}
		if !fairShareFreeable(p.md) {
			errs = append(errs, p.clearFairShareMark(a, nil))
			continue
		}
		for _, in := range p.liveOn(a.Name) {
			if in.Status.Phase == v1alpha1.InstanceDraining || !in.DeletionTimestamp.IsZero() {
				continue // the step goes on: the drain runs, or the Instance is on its way out
			}
			if in.Status.Phase != v1alpha1.InstanceReady || opUIDs[in.UID] || opUIDs[a.UID] || !p.replacementStillServes(in, opUIDs) {
				errs = append(errs, p.clearFairShareMark(a, in))
				break
			}
			if in.Annotations[v1alpha1.AnnotationFairShareStep] == "" {
				if err := p.setMeta(in, func(n *v1alpha1.Instance) {
					if n.Annotations == nil {
						n.Annotations = map[string]string{}
					}
					n.Annotations[v1alpha1.AnnotationFairShareStep] = mark
				}); err != nil {
					errs = append(errs, err)
					continue
				}
			}
			errs = append(errs, p.startDrain(in))
		}
	}
	return errors.Join(errs...)
}

// replacementStillServes reports whether the primary has a replacement that serves in its place, by the pass's reads.
func (p *pass) replacementStillServes(in *v1alpha1.Instance, opUIDs map[types.UID]bool) bool {
	for _, r := range p.replacementMembers(in) {
		if replacementServes(r, p.allocNamed(r.Spec.AllocationRef.Name), opUIDs) {
			return true
		}
	}
	return false
}

// unfinishedOperationTargets is the UIDs every unfinished Operation of the pass committed to.
func (p *pass) unfinishedOperationTargets() map[types.UID]bool {
	out := map[types.UID]bool{}
	for _, op := range p.ops {
		if !isExecuting(op) {
			continue
		}
		for _, t := range op.Status.Committed {
			out[t.UID] = true
		}
	}
	return out
}

// clearFairShareMark removes the step mark from the Allocation and, when given, from its Instance.
func (p *pass) clearFairShareMark(a *v1alpha1.Allocation, in *v1alpha1.Instance) error {
	if in != nil && in.Annotations[v1alpha1.AnnotationFairShareStep] != "" {
		if err := p.setMeta(in, func(n *v1alpha1.Instance) { delete(n.Annotations, v1alpha1.AnnotationFairShareStep) }); err != nil {
			return fmt.Errorf("clear the fair-share step mark of Instance %s: %w", in.Name, err)
		}
	}
	next := a.DeepCopy()
	delete(next.Annotations, v1alpha1.AnnotationFairShareStep)
	if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
		return fmt.Errorf("clear the fair-share step mark of Allocation %s: %w", a.Name, err)
	}
	*a = *next
	return nil
}

// naturalDrainStart is the primary's drain start by the drain rule: its lease end minus the drain window its Provider's
// profile and its deployment's routing give (v1alpha1.DrainStart).
func naturalDrainStart(in *v1alpha1.Instance, pv *providerView, md *v1alpha1.ModelDeployment) (time.Time, bool) {
	if in.Status.LeaseEnd == nil || pv == nil || pv.profile == nil {
		return time.Time{}, false
	}
	var routing *v1alpha1.Routing
	if md != nil {
		routing = md.Spec.Routing
	}
	ds, err := v1alpha1.DrainStart(in.Status.LeaseEnd.Time, pv.profile.Spec, routing)
	if err != nil {
		return time.Time{}, false
	}
	return ds, true
}

// fairShareCause is the release cause of an Allocation the cap releases (HBEP-7, Fair yielding, The cap's release).
func fairShareCause(provider string) string { return "the fair-share cap on " + provider }

// fairShareEventKey prefixes the memory keys of one deployment's events of one reason on one Provider.
func fairShareEventKey(key types.NamespacedName, provider, reason string) string {
	return "fair-share/" + key.Namespace + "/" + key.Name + "/" + provider + "/" + reason + "/"
}

// fairShareEvent raises the event once per change of its message, remembered in the Reconciler's memory: again once
// after a controller restart, never at every pass.
func (p *pass) fairShareEvent(provider, action, reason, msg string) {
	if p.mem.onceFor(fairShareEventKey(p.key, provider, reason), msg) {
		p.r.Recorder.Event(p.md, nil, action, reason, msg)
	}
}

func splitKey(key string) (string, string) {
	for i := 0; i < len(key); i++ {
		if key[i] == '/' {
			return key[:i], key[i+1:]
		}
	}
	return "", key
}
