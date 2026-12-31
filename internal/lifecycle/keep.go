package lifecycle

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// Keep on failure (beta; HBEP-7, Keep on failure; open question 19; #844). On a Provider with keepOnFailure, an Instance
// that fails while its Allocation's job still runs, for a reason that is not the spec's fault, leaves the Allocation kept
// as warm capacity for a retry on it, when warm placement could place the deployment's next Instance there. The retry
// needs no new path: warm placement takes it. The mark, written before the failed Instance's end and keyed by UID, bounds
// the retries; retention bounds the idle time; the hard end bounds the rest.

// keptMark is the kept-after-failure mark's value on an Allocation: the failure's reason, the time of its first kept
// failure, and the UID of each failed Instance on it, the failed retries being the UIDs after the first.
type keptMark struct {
	Reason string      `json:"reason"`
	Since  time.Time   `json:"since"`
	UIDs   []types.UID `json:"uids"`
}

// keptMarkOf reads the Allocation's mark; ok is false when it has none, or one that does not parse (which then holds
// nothing: the Allocation follows the rules it would without one).
func keptMarkOf(a *v1alpha1.Allocation) (keptMark, bool) {
	if a == nil {
		return keptMark{}, false
	}
	raw := a.Annotations[v1alpha1.AnnotationKeptAfterFailure]
	if raw == "" {
		return keptMark{}, false
	}
	var m keptMark
	if err := json.Unmarshal([]byte(raw), &m); err != nil || m.Since.IsZero() || len(m.UIDs) == 0 {
		return keptMark{}, false
	}
	return m, true
}

func (m keptMark) encode() string {
	b, _ := json.Marshal(m)
	return string(b)
}

// keepSettings is a Provider's keepOnFailure with its defaults applied; ok is false when it has none, or one whose idle
// limit can't be read (no keep).
func keepSettings(pv *providerView) (idle time.Duration, maxRetries int32, ok bool) {
	if pv == nil || pv.prov == nil || pv.prov.Spec.KeepOnFailure == nil {
		return 0, 0, false
	}
	k := pv.prov.Spec.KeepOnFailure
	idle, maxRetries = v1alpha1.DefaultKeepIdleLimit, v1alpha1.DefaultKeepMaxRetries
	if k.IdleLimit != nil {
		d, err := k.IdleLimit.AsDuration()
		if err != nil || d <= 0 {
			return 0, 0, false
		}
		idle = d
	}
	if k.MaxRetries != nil {
		if *k.MaxRetries < 1 {
			return 0, 0, false
		}
		maxRetries = *k.MaxRetries
	}
	return idle, maxRetries, true
}

// keepableReason reports whether a failure's reason is one keep on failure keeps (HBEP-7, Keep on failure, What is
// kept): a start that fails qualification, times out (its tunnel up or down) or spends its ladder, and a failed rehash of
// the checkpoint (rehash), a staging or node fault that stops no class. Never a VerificationFailed that stops its class, a
// RegistrationTimeout, a Requeued, or an Allocation failure: those never reach here as keepable.
func keepableReason(reason string, rehash bool) bool {
	switch reason {
	case v1alpha1.ReasonQualificationFailed, v1alpha1.ReasonStartTimeout, v1alpha1.ReasonTunnelNotConnected, v1alpha1.ReasonRestartLoop:
		return true
	case v1alpha1.ReasonVerificationFailed:
		return rehash
	}
	return false
}

// The release causes at keep on failure's bounds (HBEP-7, Keep on failure, The bounds).
func keptRetriesCause(provider string, maxRetries int32) string {
	return fmt.Sprintf("keepOnFailure's maxRetries (%d) on %s", maxRetries, provider)
}

func keptIdleCause(provider string, idle time.Duration) string {
	return fmt.Sprintf("keepOnFailure's idleLimit (%s) on %s", idle, provider)
}

// keptEventAction is the KeptAfterFailure event's action.
const keptEventAction = eventDegraded

// keptMarkSuperseded reports whether a retry on the Allocation became ready since the mark was written: an Instance the
// mark does not list, with a ReadyTime, that is either live (the mark is only written for the Allocation's last live
// Instance, so any live Instance on it came after) or ended, created after every listed Instance it can see (the API
// server's clock) and ready strictly after the mark's first failure. Read from the persisted status (the Instances stay
// while their Allocation exists), so a clear that failed before the retry left ready still counts, and an Instance that
// was ready on the Allocation before the failure never does (HBEP-7, Keep on failure, The mark: cleared when a retry
// becomes ready). A superseded mark holds nothing and counts no retry.
func (p *pass) keptMarkSuperseded(a *v1alpha1.Allocation, m keptMark) bool {
	for _, in := range p.insts {
		if in.Spec.AllocationRef.Name != a.Name || slices.Contains(m.UIDs, in.UID) || in.Status.ReadyTime == nil {
			continue
		}
		if !ended(in) {
			return true
		}
		if !in.Status.ReadyTime.Time.After(m.Since) {
			continue
		}
		after := true
		for _, f := range p.insts {
			if slices.Contains(m.UIDs, f.UID) && !in.CreationTimestamp.Time.After(f.CreationTimestamp.Time) {
				after = false
				break
			}
		}
		if after {
			return true
		}
	}
	return false
}

// activeKeptMark is the Allocation's mark unless a ready retry superseded it.
func (p *pass) activeKeptMark(a *v1alpha1.Allocation) (keptMark, bool) {
	m, ok := keptMarkOf(a)
	if !ok || p.keptMarkSuperseded(a, m) {
		return keptMark{}, false
	}
	// A listed Instance that ended cleanly was never a kept failure, whether or not clearKeptMarks has dropped it yet
	// (it may have ended later in this very pass): it counts for nothing.
	m.UIDs = slices.DeleteFunc(slices.Clone(m.UIDs), func(u types.UID) bool {
		for _, in := range p.insts {
			if in.UID == u {
				return ended(in) && cleanEnd(in.Status.EndReason)
			}
		}
		return false
	})
	if len(m.UIDs) == 0 {
		return keptMark{}, false
	}
	return m, true
}

// dropFromKeptMark removes the Instance from its kept-after-failure mark, the Allocation's (clearing the mark when no
// UID is left) and its own: an Instance that ends otherwise than as a kept failure (a mark written, then a pass cut short
// before the end, and the next pass ending it cleanly or releasing its Allocation) leaves no phantom failure to hold the
// Allocation or count as a retry, and keeps its release requirement (HBEP-7, Keep on failure, The mark).
func (p *pass) dropFromKeptMark(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	if in.Annotations[v1alpha1.AnnotationKeptAfterFailure] != "" {
		if err := p.setMeta(in, func(n *v1alpha1.Instance) { delete(n.Annotations, v1alpha1.AnnotationKeptAfterFailure) }); err != nil {
			return fmt.Errorf("clear the kept-after-failure mark of Instance %s: %w", in.Name, err)
		}
	}
	m, ok := keptMarkOf(alloc)
	if !ok || !slices.Contains(m.UIDs, in.UID) {
		return nil
	}
	m.UIDs = slices.DeleteFunc(slices.Clone(m.UIDs), func(u types.UID) bool { return u == in.UID })
	if len(m.UIDs) == 0 {
		return p.clearKeptMark(alloc)
	}
	next := alloc.DeepCopy()
	next.Annotations[v1alpha1.AnnotationKeptAfterFailure] = m.encode()
	if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
		return fmt.Errorf("drop Instance %s from the kept-after-failure mark of Allocation %s: %w", in.Name, alloc.Name, err)
	}
	*alloc = *next
	return nil
}

// failureReleaseCause is the cause a failed Instance's tombstone releases its Allocation with, when the end's own release
// failed or was cut short: the cause already written, if any (a bound of keep on failure writes its cause before the end,
// writeReleaseCause; deleteAllocation writes any cause before the delete), else the failure's.
func failureReleaseCause(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) string {
	if c := alloc.Annotations[v1alpha1.AnnotationReleaseCause]; c != "" {
		return c
	}
	return endCause(in, in.Status.EndReason, "")
}

// writeReleaseCause records the release cause on the Allocation before anything else of the release is written, so a
// release cut short and retried by the tombstone keeps it (HBEP-7, Keep on failure, The bounds: its cause, naming the
// bound, is recorded on the Allocation before the delete).
func (p *pass) writeReleaseCause(a *v1alpha1.Allocation, why string, failing types.UID) error {
	// A release cause refuses every claim, so it is written only past the release gate (shareHeld), as deleteAllocation
	// writes it, the failing Instance, not ended yet, aside; without a share record the gate holds nothing.
	if held, err := p.shareHeld(a, failing); held || err != nil {
		return err
	}
	cause := releaseCause(why)
	if a.Annotations[v1alpha1.AnnotationReleaseCause] == cause {
		return nil
	}
	next := a.DeepCopy()
	if next.Annotations == nil {
		next.Annotations = map[string]string{}
	}
	next.Annotations[v1alpha1.AnnotationReleaseCause] = cause
	if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
		return fmt.Errorf("write the release cause of Allocation %s (%s): %w", a.Name, cause, err)
	}
	*a = *next
	return nil
}

// keepWindowExcluded reports whether the one-off serving window rules out a retry for the failing Instance: no
// replacement will be made, so no retry is planned and keep on failure doesn't hold the failed Allocation (HBEP-7, The one-off
// serving window, During the window, as amended by #874). It is windowAllowsPrimary's answer as step 7 will give it once
// this Instance has ended: another live Instance makes no primary; before the start one is made; during the window only
// while the remainder, up to spec.endTime or start + servingWindow (the failing Instance's own drain start no longer bounds
// it, since it ends), is at least windowStartToReady.
func (p *pass) keepWindowExcluded(failing *v1alpha1.Instance) bool {
	if !windowed(p.md) {
		return false
	}
	for _, o := range p.insts {
		if o.UID != failing.UID && !p.stale[o.UID] && !ended(o) {
			return true
		}
	}
	start, started := p.windowStart()
	if !started {
		return false
	}
	var end time.Time
	if et := p.md.Spec.EndTime; et != nil {
		end = et.Time
	}
	if d, err := p.md.Spec.ServingWindow.AsDuration(); err == nil {
		if t := start.Add(d); end.IsZero() || t.Before(end) {
			end = t
		}
	}
	return !end.IsZero() && end.Sub(p.now) < p.windowStartToReady()
}

// keepDecision is the failure end's decision on the Allocation: keep it (with the mark to write), or release it, with
// the cause when a bound released it ("" for today's cause).
type keepDecision struct {
	keep  bool
	mark  keptMark
	cause string
}

// decideKeep decides whether the failed Instance's Allocation is kept (HBEP-7, Keep on failure). It is kept when its
// Provider has keepOnFailure, the reason is keepable, the job still runs, the Instance is the Allocation's last live one,
// the retries are within maxRetries, and the retry could be placed on it: its lease left above warm placement's need
// (warmLeaseNeed) and, for a failed replacement, its drain start later than its primary's by the lead (drainsAfter,
// judged against the primary, never the failed Instance); a no-overlap successor whose predecessor has drained needs no
// lead.
func (p *pass) decideKeep(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason string, rehash bool) keepDecision {
	pv := p.pvOf(in.Labels)
	_, maxRetries, ok := keepSettings(pv)
	// A deployment that is gone or shutting down places nothing more, so nothing is kept for it.
	if p.md == nil || p.shutdown || p.keepWindowExcluded(in) || !ok || !keepableReason(reason, rehash) || alloc == nil || !alloc.DeletionTimestamp.IsZero() ||
		alloc.Status.AtProvider.Phase != v1alpha1.AllocationRunning || allocationFailed(alloc) || p.foreign[alloc.Name] != nil ||
		alloc.Annotations[v1alpha1.AnnotationShareable] != "" {
		// Nor on a shared Allocation another deployment created: warm placement, which takes the retry, places only on
		// this deployment's own (HBEP-259). Nor on any Allocation marked shareable, even once one Instance on it lives:
		// a deployment with a share never places on warm capacity, so no retry could go on it, and its failure
		// releases it at once (HBEP-259, phase 1, Failures and release: No keeping and no warm placement).
		return keepDecision{}
	}
	for _, o := range p.occupants(alloc.Name) {
		if o.UID != in.UID {
			return keepDecision{} // a shared Allocation: kept only when the failed Instance was its last (HBEP-259)
		}
	}
	m, marked := p.activeKeptMark(alloc)
	if marked {
		var before int
		for _, u := range m.UIDs {
			if u != in.UID {
				before++
			}
		}
		// before is the first failure and the earlier failed retries; this failure is a retry's. Once maxRetries retries
		// have failed, the Allocation is released at once.
		if int32(before) >= maxRetries {
			return keepDecision{cause: keptRetriesCause(pv.name, maxRetries)}
		}
	} else {
		m = keptMark{Reason: reason, Since: p.now.UTC().Truncate(time.Second)}
	}
	if !slices.Contains(m.UIDs, in.UID) {
		m.UIDs = append(m.UIDs, in.UID)
	}
	he := alloc.Status.AtProvider.HardEnd
	if pv == nil || pv.profile == nil || !pv.hasClass || he == nil || leaseTooShort(he.Time, p.now, warmLeaseNeed(pv, p.md)) {
		return keepDecision{}
	}
	// A failed replacement is judged against the primary it was to replace (drainsAfter), never against itself; one whose
	// predecessor is gone or drained (a no-overlap successor) needs no lead. A failed retry is judged as its first failure
	// was: drainsAfter follows the mark to the Instance that one was to replace.
	if pred := in.Annotations[v1alpha1.AnnotationPredecessor]; pred != "" {
		if primary := p.instanceNamed(pred); primary != nil && !ended(primary) && !p.drainsAfter(pv, alloc, primary) {
			return keepDecision{}
		}
	}
	return keepDecision{keep: true, mark: m}
}

// markKept writes the mark on the Allocation, then on the failed Instance, before its end: written first and keyed by UID,
// a crash between the writes counts no failure twice and misses none (HBEP-7, Keep on failure, The mark).
func (p *pass) markKept(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, m keptMark) error {
	if v := m.encode(); alloc.Annotations[v1alpha1.AnnotationKeptAfterFailure] != v {
		next := alloc.DeepCopy()
		if next.Annotations == nil {
			next.Annotations = map[string]string{}
		}
		next.Annotations[v1alpha1.AnnotationKeptAfterFailure] = v
		if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
			return fmt.Errorf("mark Allocation %s kept after the failure of %s: %w", alloc.Name, in.Name, err)
		}
		*alloc = *next
	}
	if in.Annotations[v1alpha1.AnnotationKeptAfterFailure] != alloc.Name {
		if err := p.setMeta(in, func(n *v1alpha1.Instance) {
			if n.Annotations == nil {
				n.Annotations = map[string]string{}
			}
			n.Annotations[v1alpha1.AnnotationKeptAfterFailure] = alloc.Name
		}); err != nil {
			return fmt.Errorf("mark Instance %s as kept after its failure on %s: %w", in.Name, alloc.Name, err)
		}
	}
	return nil
}

// clearKeptMark clears the Allocation's mark when an Instance on it becomes ready: it is an ordinary Allocation again.
// The failed Instances keep theirs, so their tombstones never release it (HBEP-7, Keep on failure, The mark).
func (p *pass) clearKeptMark(alloc *v1alpha1.Allocation) error {
	if alloc == nil || alloc.Annotations[v1alpha1.AnnotationKeptAfterFailure] == "" {
		return nil
	}
	next := alloc.DeepCopy()
	delete(next.Annotations, v1alpha1.AnnotationKeptAfterFailure)
	if err := p.r.Client.Update(p.ctx, next, owner); err != nil {
		return fmt.Errorf("clear the kept-after-failure mark of Allocation %s: %w", alloc.Name, err)
	}
	*alloc = *next
	return nil
}

// clearKeptMarks clears, level-triggered, the mark of every Allocation of the pass that hosts a ready Instance (becomeReady
// clears it as the retry becomes ready, and this clears it whenever that clear failed or was cut short, so a stale mark
// never releases a recovered Allocation at idleLimit nor counts a later failure as a spent retry), and of every one whose
// Provider no longer sets keepOnFailure: the mark stops holding at once (the retention view ignores it), the Allocation
// follows its own retention, and the mark is cleared, so a re-enable starts fresh (HBEP-7, Keep on failure, The mark, as
// amended by #872). The failed Instances keep theirs, so their tombstones never release the Allocation for the failure.
func (p *pass) clearKeptMarks() error {
	var errs []error
	for _, a := range p.allocs {
		if a.Annotations[v1alpha1.AnnotationKeptAfterFailure] == "" {
			continue
		}
		if pv := p.pvOf(a.Labels); pv != nil && pv.prov != nil && pv.prov.Spec.KeepOnFailure == nil {
			errs = append(errs, p.clearKeptMark(a))
			continue
		}
		if m, ok := keptMarkOf(a); ok && p.keptMarkSuperseded(a, m) {
			errs = append(errs, p.clearKeptMark(a))
			continue
		}
		// A listed Instance that ended cleanly was never a kept failure (its pass was cut short between the mark and the
		// end): it is dropped from the mark.
		for _, in := range p.insts {
			if m, ok := keptMarkOf(a); ok && slices.Contains(m.UIDs, in.UID) && ended(in) && cleanEnd(in.Status.EndReason) {
				errs = append(errs, p.dropFromKeptMark(in, a))
			}
		}
		if a.Annotations[v1alpha1.AnnotationKeptAfterFailure] == "" {
			continue
		}
		for _, in := range p.liveOn(a.Name) {
			if in.Status.Phase == v1alpha1.InstanceReady {
				errs = append(errs, p.clearKeptMark(a))
				break
			}
		}
	}
	return errors.Join(errs...)
}

// keptEvent raises the KeptAfterFailure event on the deployment.
func (p *pass) keptEvent(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, m keptMark) {
	if p.md == nil {
		return
	}
	idle, maxRetries, _ := keepSettings(p.pvOf(in.Labels))
	p.r.Recorder.Event(p.md, in, keptEventAction, v1alpha1.EventReasonKeptAfterFailure, fmt.Sprintf(
		"Allocation %s is kept after Instance %s failed with %s, for a retry on it: %d of %d retries failed so far; released %s after its first kept failure (%s) with nothing placed, or at its hard end",
		alloc.Name, in.Name, m.Reason, len(m.UIDs)-1, maxRetries, idle, m.Since.Format(time.RFC3339)))
}
