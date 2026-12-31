package lifecycle

import (
	"errors"
	"fmt"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// instances advances every Instance (HBEP-7, Reconcile loop, steps 5 and 6):
// failed Allocations end their Instances; each Instance moves through its
// phases; health rules and the drain deadline apply.
//
// One Instance's failure does not stop the others: the pass goes on, and the
// failures are returned joined, item by item (HBEP-7, Goals).
func (p *pass) instances() error {
	var errs []error
	for _, in := range p.insts {
		if err := p.instance(in); err != nil {
			errs = append(errs, fmt.Errorf("Instance %s: %w", in.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (p *pass) instance(in *v1alpha1.Instance) error {
	alloc := p.allocFor(in)
	if ended(in) {
		return p.tombstone(in, alloc)
	}
	if alloc == nil {
		// A joined Instance whose Allocation is gone never gets an Allocation under its name (HBEP-259, phase 1, The joined
		// mark; placeshare.go).
		if joinedOf(in) != "" {
			return p.endJoinedWithoutAllocation(in)
		}
		if (in.Status.Phase == "" || in.Status.Phase == v1alpha1.InstancePending) && in.DeletionTimestamp.IsZero() && !p.shutdown && p.md != nil {
			// From an Operation's commit until its spec write lands the controller creates no Allocation, and none for an Instance
			// an Operation committed to: the Instance waits, and the Operation's act ends it (HBEP-7, Reconcile loop, steps 6 to 8).
			if p.creationHeld() || p.committedInstance(in) {
				return nil
			}
			// Created before its Allocation; the Allocation's create was cut
			// short (Provisioning): create it now, under the name the
			// Instance already holds.
			return p.ensureAllocation(in)
		}
		return p.end(in, nil, v1alpha1.ReasonAllocationLost, "its Allocation no longer exists", true)
	}
	// The resume rule, before anything else acts on it: a joined Instance whose claim lacks its UID is confirmed before
	// it can be instructed, or ends Drained, owing nothing, whatever its Allocation's state (HBEP-259, phase 1, The
	// confirm; placeshare.go). Nothing without the switch and the joined mark.
	if done, err := p.resumeConfirm(in, alloc); done || err != nil {
		return err
	}
	if err := p.copyLeaseEnd(in, alloc); err != nil {
		return err
	}
	if done, err := p.allocationFailed(in, alloc); done || err != nil {
		return err
	}
	if !in.DeletionTimestamp.IsZero() || p.shutdown || p.stale[in.UID] {
		return p.shutdownInstance(in, alloc)
	}
	if acted, err := p.resumeHoldEnd(in, alloc); acted || err != nil {
		return err
	}
	switch in.Status.Phase {
	case "", v1alpha1.InstancePending:
		return p.pending(in, alloc)
	default:
		return p.running(in, alloc)
	}
}

// copyLeaseEnd copies the Allocation's hard end into status.leaseEnd at every
// observe; a later hard end moves it, and with it the drain start (HBEP-7,
// Controllers).
func (p *pass) copyLeaseEnd(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	he := alloc.Status.AtProvider.HardEnd
	if he == nil || (in.Status.LeaseEnd != nil && in.Status.LeaseEnd.Equal(he)) {
		return nil
	}
	return p.setStatus(in, func(s *v1alpha1.InstanceStatus) { t := *he; s.LeaseEnd = &t })
}

// allocationFailed applies step 5: an Allocation that is Failed (a requeue
// included), Lost or Refused, that was submitted as another, or one of whose
// host-dialed relays ended for good (RelayEndedForGood, issue #304), ends its
// Instance with that reason and is released. The failure message of the two
// marks is the condition's own, which names what differed or ended (for
// SubmittedAsOther only when it has one, issue #338); one that ended early ends
// its Instance with AllocationEndedEarly and a failing event. An Allocation
// that reached its hard end ends its Instance as drained, with no event.
func (p *pass) allocationFailed(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) (bool, error) {
	obs := alloc.Status.AtProvider
	reason := ""
	switch obs.Phase {
	case v1alpha1.AllocationFailed:
		reason = v1alpha1.ReasonAllocationFailed
		if obs.Requeued || obs.Reason == v1alpha1.ReasonRequeued {
			reason = v1alpha1.ReasonRequeued
		}
	case v1alpha1.AllocationLost:
		reason = v1alpha1.ReasonAllocationLost
	case v1alpha1.AllocationRefused:
		reason = v1alpha1.ReasonAllocationRefused
	}
	if c := alloc.GetCondition(v1alpha1.ConditionSubmittedAsOther); reason == "" && c.Status == "True" {
		if c.Message != "" {
			// The Provider's controller wrote what differed (HBEP-4, Read-back:
			// each field with both values), which the generic text below, built
			// from the job's phase and observed reason, cannot say (issue #338).
			return true, p.fail(in, alloc, string(v1alpha1.ConditionSubmittedAsOther), fmt.Sprintf("Allocation %s: %s", alloc.Name, c.Message))
		}
		reason = string(v1alpha1.ConditionSubmittedAsOther)
	}
	if c := alloc.GetCondition(v1alpha1.ConditionRelayEndedForGood); reason == "" && c.Status == "True" {
		// The job still runs, but nothing reaches it: the Provider's
		// controller starts no relay of that channel again (HBEP-6, What
		// ends a relay), so the Instance cannot serve, and the Allocation
		// is released at once, as for any failed Instance (HBEP-7, Release).
		// The condition's message is the relay's own cause, which can carry a path
		// or an ssh error: the status keeps it, and the logged note gives the reason
		// code and a fixed description (HBEP-8, Allocation events, No job ID, path
		// or name in a note).
		return true, p.failNoted(in, alloc, string(v1alpha1.ConditionRelayEndedForGood), fmt.Sprintf("Allocation %s: %s", alloc.Name, c.Message),
			fmt.Sprintf("a relay of Allocation %s ended for good; the Allocation's RelayEndedForGood condition has the cause", alloc.Name))
	}
	if reason != "" {
		msg := fmt.Sprintf("Allocation %s is %s", alloc.Name, obs.Phase)
		note := msg
		if obs.Reason != "" {
			msg += ": " + obs.Reason
			// The Provider's status text can be an error of the profile reader, which
			// names a credentials file's path: only a bare reason code, the scheduler's
			// or the Provider's, is copied into the logged note, and anything longer
			// is left to status.atProvider.reason.
			if code := reasonCodeOf(obs.Reason); code != "" {
				note += ": " + code
			} else {
				note += "; status.atProvider.reason has the reason"
			}
		}
		return true, p.failNoted(in, alloc, reason, msg, note)
	}
	if obs.Phase != v1alpha1.AllocationEnded {
		return false, nil
	}
	if obs.HardEnd != nil && obs.EndTime != nil && !obs.EndTime.Before(obs.HardEnd) {
		// A lease end is not a failure (HBEP-7, Release).
		return true, p.end(in, alloc, v1alpha1.ReasonDrained, fmt.Sprintf("Allocation %s reached its hard end", alloc.Name), true)
	}
	if obs.HardEnd != nil && !p.now.Before(obs.HardEnd.Time) && in.Status.Phase == v1alpha1.InstanceDraining {
		return true, p.end(in, alloc, v1alpha1.ReasonDrained, "the hard end passed while draining", true)
	}
	return true, p.fail(in, alloc, v1alpha1.ReasonAllocationEndedEarly, fmt.Sprintf("Allocation %s ended before its hard end", alloc.Name))
}

// failCheck ends an Instance whose qualification or warm-up failed (typ is the failing condition): the condition
// is written Failed, status False (api/v1alpha1/conditions.go, ReasonFailed), and the Instance ends with
// QualificationFailed. A failed verification writes its own condition where the verdict is recorded (verified).
func (p *pass) failCheck(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, typ, msg string) error {
	return p.failCheckWith(in, alloc, typ, msg, nil)
}

// failCheckWith is failCheck with also: a change to the status made in the write that fails the condition (the
// throughput gate records its verdict through it).
func (p *pass) failCheckWith(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, typ, msg string, also func(*v1alpha1.InstanceStatus)) error {
	now := metav1.NewTime(p.now)
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		cond(&s.Conditions, typ, metav1.ConditionFalse, v1alpha1.ReasonFailed, msg, in.Generation, now)
		if also != nil {
			also(s)
		}
	}); err != nil {
		return err
	}
	// The check's message can carry what the engine answered, or an error of its
	// own: the condition above keeps it, and the logged note says which check
	// failed (HBEP-8, Allocation events, No job ID, path or name in a note).
	return p.failNoted(in, alloc, v1alpha1.ReasonQualificationFailed, msg,
		fmt.Sprintf("the Instance's %s check failed; its %s condition has the detail", typ, typ))
}

// fail ends a failing Instance with a failing event and releases its
// Allocation at once, since nothing on it serves (HBEP-7, Release).
func (p *pass) fail(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg string) error {
	return p.failNoted(in, alloc, reason, msg, msg)
}

// failNoted is fail with a note of its own for the event: msg goes to status (the
// Instance's end message), note to the event, which the durable log keeps. A
// failure whose message copies text from outside the controller (the Provider's
// condition, an agent's check, an engine's error) logs the reason code and a
// fixed description in note, never that text, and keeps the detail in status
// (HBEP-8, Allocation events, No job ID, path or name in a note).
func (p *pass) failNoted(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg, note string) error {
	return p.failEnd(in, alloc, reason, msg, note, false)
}

// failEnd is failNoted's body. rehash says the failure is a failed rehash of the checkpoint, the one VerificationFailed
// keep on failure keeps (keepableReason). On a Provider with keepOnFailure the Allocation may be kept for a retry
// (decideKeep): the mark is written before the end, and the end then releases nothing (HBEP-7, Keep on failure).
func (p *pass) failEnd(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg, note string, rehash bool) error {
	// A failed first start of a proven ID whose mark names another Instance that has not ended waits for that end, so it
	// is judged against a settled mark (proven.go).
	if p.retryWaits(in, reason) {
		return nil
	}
	p.r.Recorder.Event(in, nil, eventFailing, reason, note)
	// A crash-loop hold's record is written before the end, so a crash between the two never loses it (hold.go).
	if err := p.recordHold(in, reason, msg); err != nil {
		return err
	}
	d := p.decideKeep(in, alloc, reason, rehash)
	if d.keep {
		if err := p.markKept(in, alloc, d.mark); err != nil {
			return err
		}
		p.keptEvent(in, alloc, d.mark)
		return p.end(in, alloc, reason, msg, false)
	}
	// Not kept: a mark a cut-short pass wrote for this Instance goes, so it keeps its release requirement.
	if alloc != nil {
		if err := p.dropFromKeptMark(in, alloc); err != nil {
			return err
		}
	}
	if d.cause != "" && alloc != nil {
		// The bound's cause is recorded before the end, so a release cut short keeps it (failureReleaseCause).
		if err := p.writeReleaseCause(alloc, d.cause, in.UID); err != nil {
			return err
		}
		return p.endCaused(in, alloc, reason, msg, d.cause)
	}
	return p.end(in, alloc, reason, msg, true)
}

// end makes the Instance ended with a reason, tells its agent to idle (the
// desired state of an ended Instance), removes its drain finalizer and, when
// release is set and the Allocation exists, releases the Allocation.
func (p *pass) end(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg string, release bool) error {
	cause := ""
	if release {
		cause = endCause(in, reason, msg)
	}
	return p.endReleasing(in, alloc, reason, msg, cause)
}

// endCaused is end with a release whose cause is the given one (a bound of keep on failure), not the failure's.
func (p *pass) endCaused(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg, cause string) error {
	return p.endReleasing(in, alloc, reason, msg, cause)
}

// endReleasing is end, releasing the Allocation with cause when cause is set.
func (p *pass) endReleasing(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, reason, msg, cause string) error {
	// A retry mark naming the Instance is dropped before any end but a failed first start; a failed drop ends nothing
	// (proven.go).
	if err := p.dropUnspentMark(in, reason); err != nil {
		return err
	}
	if err := p.persistReady(in); err != nil {
		return err
	}
	release := cause != ""
	now := metav1.NewTime(p.now)
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		s.Phase, s.EndReason = v1alpha1.InstanceEnded, reason
		if s.EndTime == nil {
			s.EndTime = &now
		}
		if !cleanEnd(reason) {
			cond(&s.Conditions, v1alpha1.ConditionHealthy, metav1.ConditionFalse, reason, msg, in.Generation, now)
		}
	}); err != nil {
		return err
	}
	// An ended Instance has no engine series (not applicable: the collector
	// lists only Instances that have not ended) and no heartbeat to judge.
	p.mem.clear(instanceHeartbeatKey(in))
	// The release, or the idle anchor, is made durable before the finalizer
	// goes: once it goes, the Instance may vanish (a garbage-collected one at
	// once), and with it what says the Allocation must go or since when it is
	// idle (HBEP-7, Release; Retention, the idle anchor).
	if release && alloc != nil {
		if err := p.deleteAllocation(alloc, cause); err != nil {
			return err
		}
	} else if err := p.anchorIfLast(alloc); err != nil {
		return err
	}
	// On a shared Allocation that stays (the gate held the release, a co-tenant living, or none was asked for) the
	// Instance's claim goes from the share record as it ends; a failure that still owes the release keeps its finalizer
	// until the release is made (HBEP-259; neither writes nor keeps anything without a record).
	if err := p.endAlone(in, alloc); err != nil {
		return err
	}
	if p.keepsFinalizer(in, alloc) {
		return nil
	}
	return p.removeDrainFinalizer(in)
}

// releaseRequired reports whether an ended Instance's Allocation must be
// released: the Instance failed, so nothing on its Allocation serves (HBEP-7,
// Release). It is read from the persisted end reason, so a release that failed
// or was interrupted is made on a later pass.
func releaseRequired(in *v1alpha1.Instance) bool {
	// An Instance whose Allocation was kept after its failure carries no release requirement: neither its end, nor its
	// tombstone, nor warm placement treats the Allocation as one to release (HBEP-7, Keep on failure, The mark).
	return ended(in) && in.Status.EndReason != "" && !cleanEnd(in.Status.EndReason) && in.Annotations[v1alpha1.AnnotationKeptAfterFailure] == ""
}

// anchorIfLast writes the Allocation's idle-since anchor when it hosts no live
// Instance and carries none yet: the latest EndTime of its Instances
// (v1alpha1.SetIdleSince).
func (p *pass) anchorIfLast(alloc *v1alpha1.Allocation) error {
	if alloc == nil || !alloc.DeletionTimestamp.IsZero() || len(p.occupants(alloc.Name)) > 0 {
		return nil
	}
	if _, ok, err := v1alpha1.IdleSince(alloc); err == nil && ok {
		return nil
	}
	var latest time.Time
	for _, o := range p.instsOn(alloc.Name) {
		if o.Status.EndTime != nil && o.Status.EndTime.After(latest) {
			latest = o.Status.EndTime.Time
		}
	}
	if latest.IsZero() {
		return nil
	}
	return p.writeIdleSince(alloc, &latest)
}

// tombstone handles an ended Instance: it stays while its Allocation exists, as
// the record of what ran there, and is deleted once the Allocation is gone.
func (p *pass) tombstone(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	owes := alloc != nil && alloc.DeletionTimestamp.IsZero() && p.owesRelease(in, alloc)
	if owes && len(p.occupants(alloc.Name)) == 0 {
		// The same cause as the release that failed or was cut short: the one already written, keep on failure's bound, or
		// the failure's reason. A marked Instance's owed release names it first (markReleasedByFailure).
		if err := p.deleteAllocation(alloc, failureReleaseCause(in, alloc), func() error { return p.markReleasedByFailure(in, alloc) }); err != nil {
			return err
		}
	} else if err := p.anchorIfLast(alloc); err != nil {
		return err
	}
	// An end on a shared Allocation that was cut short before its claim went, or a failure the gate holds now (a
	// co-tenant lives): its claim goes (HBEP-259; endAlone writes nothing without a record, or once the Allocation is
	// released).
	if err := p.endAlone(in, alloc); err != nil {
		return err
	}
	if p.keepsFinalizer(in, alloc) {
		return nil // it owes a release a co-tenant holds back: it stays, with its finalizer, until the release is made
	}
	if err := p.removeDrainFinalizer(in); err != nil {
		return err
	}
	if alloc != nil || !in.DeletionTimestamp.IsZero() {
		return nil
	}
	// A gap's carrier stays until its successor exists (holdsGap).
	if p.holdsGap(in) {
		return nil
	}
	// A failed Instance stays for restart.window after its end: its EndTime
	// dates the class's failure streak (HBEP-7, Restart and provisioning loops).
	if failedEnd(in) && p.md != nil {
		if keep := in.Status.EndTime.Add(p.settingsOf(p.pvOf(in.Labels)).restartWindow); p.now.Before(keep) {
			p.at(keep)
			return nil
		}
	}
	if err := p.r.Client.Delete(p.ctx, in); err != nil && !isNotFound(err) {
		return fmt.Errorf("delete ended Instance %s: %w", in.Name, err)
	}
	// The front never routes to an ended Instance, so its key goes with it.
	if err := os.Remove(agentapi.InstanceKeyPath(p.r.Config.CredentialsDir, string(in.UID))); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove the key of Instance %s: %w", in.Name, err)
	}
	return nil
}

// shutdownInstance applies Release's shutdown case to one Instance: a serving
// Instance drains, any other ends; pending Allocations are cancelled; a
// started Allocation then follows its retention policy (HBEP-7, Release).
func (p *pass) shutdownInstance(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	switch in.Status.Phase {
	case v1alpha1.InstanceReady:
		return p.startDrain(in)
	case v1alpha1.InstanceDraining:
		return p.running(in, alloc)
	}
	release := !jobStarted(alloc)
	return p.end(in, alloc, v1alpha1.ReasonDrained, "the deployment is shutting down", release)
}

// startDrain makes a ready Instance draining (HBEP-7, Handover, Draining).
func (p *pass) startDrain(in *v1alpha1.Instance) error {
	if in.Status.Phase == v1alpha1.InstanceDraining {
		return nil
	}
	// What observing it ready did to the proven IDs, and to the holds of its ID, is made durable before it leaves ready
	// (proven.go; hold.go, liftOnReady).
	if err := p.persistReady(in); err != nil {
		return err
	}
	if in.Status.Phase == v1alpha1.InstanceReady && !p.stale[in.UID] && in.DeletionTimestamp.IsZero() {
		if err := p.liftOnReady(in); err != nil {
			return err
		}
	}
	if _, ok := drainBegan(in); !ok {
		if err := p.setMeta(in, func(n *v1alpha1.Instance) {
			if n.Annotations == nil {
				n.Annotations = map[string]string{}
			}
			n.Annotations[annotationDrainStarted] = p.now.UTC().Format(time.RFC3339)
		}); err != nil {
			return err
		}
	}
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) { s.Phase = v1alpha1.InstanceDraining }); err != nil {
		return err
	}
	p.at(p.now.Add(time.Second))
	return nil
}

// annotationDrainStarted holds when the controller made an Instance draining,
// in RFC 3339 UTC seconds. A draining Instance ends on a report that arrived
// after it, never on one taken before the drain began, when a request the
// front admitted since may still run (HBEP-7, Handover, Draining). It is a
// lifecycle-owned annotation, proposed for api/v1alpha1/constants.go.
const annotationDrainStarted = v1alpha1.Group + "/drain-started"

// drainBegan reads annotationDrainStarted.
func drainBegan(in *v1alpha1.Instance) (time.Time, bool) {
	v, ok := in.Annotations[annotationDrainStarted]
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// pending moves a pending Instance to starting once its Allocation runs and its
// agent has registered; it fails the Instance when no agent registers within
// health.registrationTimeout of the job's start (HBEP-7, The allocation agent).
func (p *pass) pending(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	// Only a confirmed Instance is ever instructed, so only a confirmed one is listed in a desired state (HBEP-259,
	// phase 1, The confirm): resumeConfirm runs before this, and this is its backstop.
	if p.unconfirmed(in, alloc) {
		return nil
	}
	start := alloc.Status.AtProvider.StartTime
	if alloc.Status.AtProvider.Phase != v1alpha1.AllocationRunning || start == nil {
		return nil
	}
	regs := p.r.Backend.registrations(alloc.UID)
	pv := p.pvOf(in.Labels)
	st := p.settingsOf(pv)
	if len(regs) == 0 {
		deadline := start.Add(st.registrationTimeout)
		if guard := p.mem.started.Add(agentGrace); guard.After(deadline) {
			deadline = guard
		}
		if p.now.Before(deadline) {
			p.at(deadline)
			return nil
		}
		msg := fmt.Sprintf("no agent registered within %s of the job's start", st.registrationTimeout)
		if err := p.r.setDialHome(p.ctx, in.Labels[v1alpha1.LabelProvider], true, p.now,
			fmt.Sprintf("Instance %s/%s could not register through its dial-home path: %s", in.Namespace, in.Name, msg), time.Time{}); err != nil {
			return err
		}
		return p.fail(in, alloc, v1alpha1.ReasonRegistrationTimeout, msg)
	}
	reg := regs[len(regs)-1]
	now := metav1.NewTime(p.now)
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		s.Phase = v1alpha1.InstanceStarting
		s.Agent = &v1alpha1.AgentRegistration{AgentInstanceID: reg.agentInstanceID, RestartCount: reg.restartCount, JobID: reg.jobID, RegisteredTime: metav1.NewTime(reg.at.UTC().Truncate(time.Second))}
		s.JobID, s.Node = alloc.Annotations[v1alpha1.AnnotationJobID], reg.node
		s.StartInstructionTime = &now
		for _, c := range []string{v1alpha1.ConditionVerified, v1alpha1.ConditionQualified, v1alpha1.ConditionWarmedUp} {
			// Unknown, Kubernetes' "not yet checked" (api/v1alpha1/conditions.go, ReasonPending). Every reader of these three
			// conditions asks for True (isTrue), so Unknown and False gate the same.
			cond(&s.Conditions, c, metav1.ConditionUnknown, v1alpha1.ReasonPending, "not yet checked", in.Generation, now)
		}
		cond(&s.Conditions, v1alpha1.ConditionAgentUnreachable, metav1.ConditionFalse, v1alpha1.ReasonReporting, "the agent registered", in.Generation, now)
	}); err != nil {
		return err
	}
	p.r.Recorder.Event(in, nil, eventStarted, v1alpha1.ReasonAgentRegistered, fmt.Sprintf("the agent of Allocation %s registered on %s; the Instance starts", alloc.Name, reg.node))
	if err := p.r.setDialHome(p.ctx, in.Labels[v1alpha1.LabelProvider], false, p.now, "an agent registered through the dial-home path", reg.at); err != nil {
		return err
	}
	p.at(p.now.Add(st.startTimeout))
	return nil
}

// settingsOf returns a Provider's settings, or the defaults when the Provider
// is not (or no longer) in view.
func (p *pass) settingsOf(pv *providerView) settings {
	if pv != nil && pv.profile != nil {
		return pv.settings
	}
	s, _ := resolveSettings(v1alpha1.PlatformProfileSpec{})
	return s
}

// agentView is what the controller knows of an Instance's agent in this pass.
type agentView struct {
	report *agentapi.InstanceReport
	// listed is the Allocation's report's list, when its agent runs from a list (HBEP-259, phase 1): every Instance it
	// reports, this one's entry among them; nil in the single form.
	listed []agentapi.InstanceReport
	// reportAt is when the controller received the Report (its clock), and
	// reportTime the Report's own Time (the agent's clock).
	reportAt    time.Time
	reportTime  time.Time
	unreachable bool
	// now and probeInterval are what agentapi.Health.MetricsFresh judges by.
	now           time.Time
	probeInterval time.Duration
}

// metricsFresh reports whether a worker's gauges and counters are fresh enough
// to act on (agentapi.Health.MetricsFresh). While they are not, every one of
// them is unknown and no gauge-based decision is made: no drain end, no
// no-progress, no only-errors.
func (av agentView) metricsFresh(w *agentapi.WorkerReport) bool {
	return av.report != nil && w != nil && w.Health != nil &&
		w.Health.MetricsFresh(av.reportTime, av.reportAt, av.now, av.probeInterval)
}

// metricsReadAt places a worker's last /metrics read on the controller's
// clock: the receipt time less the read's age at the Report, which is taken on
// the agent's clock alone, so no clock skew enters. The caller checks
// metricsFresh first.
func (av agentView) metricsReadAt(w *agentapi.WorkerReport) time.Time {
	age := av.reportTime.Sub(*w.Health.MetricsReadAt)
	if age < 0 {
		age = 0
	}
	return av.reportAt.Add(-age)
}

// running advances an Instance whose agent has registered: starting,
// verifying, ready and draining (HBEP-7, Instance start, Health and restarts,
// Handover).
func (p *pass) running(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	ag := in.Status.Agent
	if ag == nil {
		return p.pending(in, alloc)
	}
	if err := p.finishRestarts(in); err != nil {
		return err
	}
	for _, reg := range p.r.Backend.registrations(alloc.UID) {
		if reg.agentInstanceID != ag.AgentInstanceID && (reg.jobID == ag.JobID || reg.restartCount > ag.RestartCount) {
			// A second execution of the job: nothing from the first is reused
			// (HBEP-7, Test plan; HBEP-3, open question 13).
			return p.fail(in, alloc, v1alpha1.ReasonRequeued,
				fmt.Sprintf("the job registered again as agent %s with restart count %d: a requeue", reg.agentInstanceID, reg.restartCount))
		}
	}
	// On a shareable Allocation, the registration judged against the claims: an Instance whose claim the job can't hold
	// ends ShareDoesNotFit (HBEP-259, phase 1, When the job doesn't fit what was claimed; sharefit.go).
	if done, err := p.endIfShareDoesNotFit(in, alloc); done || err != nil {
		return err
	}
	pv := p.pvOf(in.Labels)
	st := p.settingsOf(pv)
	av, err := p.agent(in, alloc, st)
	if err != nil {
		return err
	}
	p.correlateExits(in, av)
	// Behind a router: the router's healthy count, from a current report (routerhealth.go); and, in the same
	// update, the KV cache size the agent reports (kvcache.go).
	if err := p.writeWorkerCounts(in, av); err != nil {
		return err
	}
	if in.Status.Phase == v1alpha1.InstanceDraining {
		return p.draining(in, alloc, av)
	}
	if ds, ok := p.drainStart(in, pv); ok {
		if !p.now.Before(ds) {
			if in.Status.Phase == v1alpha1.InstanceReady {
				return p.handOver(in, alloc, av)
			}
			return p.end(in, alloc, v1alpha1.ReasonDrained, "its drain start passed before it became ready", false)
		}
		p.at(ds)
	}
	// Behind a router, the router rung runs before the first ready too: HBEP-7 gives the router's exit
	// the router rung in any phase. It keeps the phase, and health.startTimeout still bounds the first
	// ready (the science agent's ruling on #455). In ready, ready() runs it.
	if in.Status.Phase == v1alpha1.InstanceStarting || in.Status.Phase == v1alpha1.InstanceVerifying {
		if acted, err := p.routerRung(in, alloc, av, st); acted || err != nil {
			return err
		}
	}
	switch in.Status.Phase {
	case v1alpha1.InstanceStarting, v1alpha1.InstanceVerifying:
		return p.starting(in, alloc, av, st)
	case v1alpha1.InstanceReady:
		return p.ready(in, alloc, av, st, pv)
	}
	return nil
}

// agent reads the agent's latest report for this Instance and sets
// AgentUnreachable: an agent that has sent no report for health.agentTimeout
// makes its Instance unreachable, and nothing restarts on that basis alone
// (HBEP-7, The allocation agent, Unreachable; HBEP-6).
func (p *pass) agent(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, st settings) (agentView, error) {
	rep, at, from := p.r.Backend.latest(alloc.UID)
	av := agentView{now: p.now, probeInterval: st.probeInterval}
	var startInstr, reportAt time.Time
	if in.Status.StartInstructionTime != nil {
		startInstr = in.Status.StartInstructionTime.Time
	}
	if rep != nil && from == in.Status.Agent.AgentInstanceID {
		reportAt = at
		// Its entry, by UID: the single Instance, or its entry in a list (HBEP-259, phase 1).
		if ir := instanceReportOf(rep, string(in.UID)); ir != nil {
			av.report, av.reportAt, av.reportTime = ir, at, rep.Time
		}
		av.listed = rep.Instances
	}
	last := lastAgentSign(p.mem.started, startInstr, reportAt)
	deadline := agentDeadline(p.mem.started, startInstr, reportAt, st.agentTimeout)
	av.unreachable = !p.now.Before(deadline)
	if !av.unreachable {
		p.at(deadline)
	}
	now := metav1.NewTime(p.now)
	err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		if av.unreachable {
			cond(&s.Conditions, v1alpha1.ConditionAgentUnreachable, metav1.ConditionTrue, v1alpha1.ReasonReportsMissing,
				fmt.Sprintf("no report since %s", last.UTC().Format(time.RFC3339)), in.Generation, now)
		} else {
			cond(&s.Conditions, v1alpha1.ConditionAgentUnreachable, metav1.ConditionFalse, v1alpha1.ReasonReporting, "the agent reports", in.Generation, now)
		}
	})
	if err != nil {
		return av, err
	}
	// The agent's reports are an observer: AgentUnreachable True is its stale
	// heartbeat. failing/HeartbeatMissed follows the condition's write, when
	// it turns True and then at most once an hour while it stays True (HBEP-8,
	// Observers and Repeating conditions; HBEP-7, Events and conditions).
	key := instanceHeartbeatKey(in)
	if !av.unreachable {
		p.mem.clear(key)
	} else if p.mem.repeat(key, p.now) {
		p.r.Recorder.Event(in, nil, eventFailing, reasonHeartbeatMissed,
			fmt.Sprintf("the agent has sent no report since %s, longer than health.agentTimeout (%s); the Instance's engine readings are unknown, and nothing restarts on that alone", last.UTC().Format(time.RFC3339), st.agentTimeout))
	}
	return av, nil
}

// lastAgentSign is the last sign of an Instance's agent the controller counts:
// this process's start, the Instance's start instruction, or the agent's
// latest report to this process, whichever is latest (zero times are none).
func lastAgentSign(started, startInstr, reportAt time.Time) time.Time {
	last := started
	if startInstr.After(last) {
		last = startInstr
	}
	if reportAt.After(last) {
		last = reportAt
	}
	return last
}

// agentDeadline is when an Instance's agent is judged unreachable:
// health.agentTimeout after its last sign (lastAgentSign). After the
// controller's own restart every agent registers again within a long poll and
// a report interval; none is judged unreachable before that, however short
// health.agentTimeout is (HBEP-7, registration is soft state). The pass and
// the metrics collector judge by it alike.
func agentDeadline(started, startInstr, reportAt time.Time, timeout time.Duration) time.Time {
	deadline := lastAgentSign(started, startInstr, reportAt).Add(timeout)
	if grace := started.Add(agentGrace); grace.After(deadline) {
		deadline = grace
	}
	return deadline
}

// drainStart returns the Instance's drain start: its lease end minus its drain
// window (v1alpha1.DrainStart).
func (p *pass) drainStart(in *v1alpha1.Instance, pv *providerView) (time.Time, bool) {
	if in.Status.LeaseEnd == nil || pv == nil || pv.profile == nil {
		return time.Time{}, false
	}
	var routing *v1alpha1.Routing
	if p.md != nil {
		routing = p.md.Spec.Routing
	}
	ds, err := v1alpha1.DrainStart(in.Status.LeaseEnd.Time, pv.profile.Spec, routing)
	if err != nil {
		return time.Time{}, false
	}
	return ds, true
}

// draining ends a draining Instance when its agent reports no running request,
// or at its hard end (HBEP-7, Handover, Draining). A drain at the drain start
// with no replacement ready records the no-overlap mode when it holds
// (markNoOverlap); that record never holds the drain back, and an error in it
// is returned after the drain's own step.
func (p *pass) draining(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, av agentView) error {
	markErr := p.markNoOverlap(in)
	if err := p.drainStep(in, alloc, av); err != nil {
		return errors.Join(markErr, err)
	}
	return markErr
}

func (p *pass) drainStep(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, av agentView) error {
	if in.Status.LeaseEnd != nil {
		if !p.now.Before(in.Status.LeaseEnd.Time) {
			return p.end(in, alloc, drainEndReason(in), "the hard end came", false)
		}
		p.at(in.Status.LeaseEnd.Time)
	}
	// Only metrics read at least a second after the drain began count: an
	// older read predates requests the front admitted until then.
	began, ok := drainBegan(in)
	if !ok {
		began = p.mem.started // an Instance made draining before this record existed
	}
	if !av.unreachable && av.noRequestReadAfter(began.Add(time.Second)) {
		return p.end(in, alloc, drainEndReason(in), "drained: no request runs", false)
	}
	return nil
}

// noRequestReadAfter reports whether the latest report shows no running
// request, from metrics read no earlier than t. A worker that is starting, has
// stopped or has exited holds no request. A running or stopping worker counts
// only with fresh metrics, a known RunningRequests of zero and a read at or
// after t: a nil gauge is unknown, never zero (agentapi.Health).
func (av agentView) noRequestReadAfter(t time.Time) bool {
	if av.report == nil || len(av.report.Workers) == 0 || av.reportAt.Before(t) {
		return false
	}
	for i := range av.report.Workers {
		w := &av.report.Workers[i]
		if w.Phase != agentapi.PartRunning && w.Phase != agentapi.PartStopping {
			continue
		}
		if !av.metricsFresh(w) || w.Health.RunningRequests == nil || *w.Health.RunningRequests != 0 ||
			av.metricsReadAt(w).Before(t) {
			return false
		}
	}
	return true
}

// handOver drains a ready primary at its drain start, whether or not its
// replacement serves: the drain rule (HBEP-7, Handover). A replacement that
// serves takes over; one that does not leaves capacity dropped, with a
// degraded event.
func (p *pass) handOver(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, av agentView) error {
	repl := p.replacementOf(in)
	if repl != nil && repl.Status.Phase == v1alpha1.InstanceReady {
		p.r.Recorder.Event(in, nil, eventReplaced, v1alpha1.EventReasonHandedOver, fmt.Sprintf("drain start reached; Instance %s serves in its place", repl.Name))
	} else {
		p.r.Recorder.Event(p.mdObject(in), in, eventDegraded, v1alpha1.ReasonCapacityDropped, "drain start reached with no replacement ready: capacity drops (HBEP-7, drain rule)")
	}
	if err := p.startDrain(in); err != nil {
		return err
	}
	return p.draining(in, alloc, av)
}

// replacementOf returns the primary's live replacement, if any: the
// representative of its replacement hedge (hedge.go), the most advanced
// member, so a replacement reads as ready when any member is, and as started
// when any member's job has started (HBEP-7, Handover; Hedging (beta), one
// need, one count). replacementMembers returns every member.
func (p *pass) replacementOf(in *v1alpha1.Instance) *v1alpha1.Instance {
	members := p.replacementMembers(in)
	if len(members) == 0 {
		return nil
	}
	return hedgeRepresentative(members, p.allocOf)
}

func isNotFound(err error) bool {
	ok, nerr := errNotFoundIsNil(err)
	return !ok && nerr == nil
}
