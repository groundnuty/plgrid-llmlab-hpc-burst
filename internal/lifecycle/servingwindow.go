package lifecycle

// The one-off serving window (beta; HBEP-7, The one-off serving window; open question 16; #834). A deployment with
// spec.servingWindow serves one Instance for that long from the first time an Instance of it is ready, never a second
// one (no replacement, hedge member, extra or reserved replacement slot), and then ends for good: recordEnd records
// its end in status.ended with reason ServingWindow, at the effective end, at a lease drain that ends it, or when
// instances is set to 0, and no edit reopens it.

import (
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// windowEndingLead is how long before the effective end WindowEnding is raised.
const windowEndingLead = time.Hour

func windowed(md *v1alpha1.ModelDeployment) bool { return md != nil && md.Spec.ServingWindow != nil }

// windowStart is the window's start: status.servingWindow.start once written, else the earliest ready time of any
// Instance of this deployment the pass sees (written at step 10 of this pass). An Instance of an earlier deployment of
// the same name (p.stale) never counts. Of status.servingWindow only start is read: it is written once; end and
// latestEnd are derived each pass for display and are never an input.
func (p *pass) windowStart() (time.Time, bool) {
	if s := p.md.Status.ServingWindow; s != nil && s.Start != nil {
		return s.Start.Time, true
	}
	var first time.Time
	for _, in := range p.insts {
		if p.stale[in.UID] {
			continue
		}
		if t := in.Status.ReadyTime; t != nil && (first.IsZero() || t.Time.Before(first)) {
			first = t.Time
		}
	}
	return first, !first.IsZero()
}

// windowServing is the Instance whose lease bounds the window: the live Instance of this deployment that became ready
// last (a replacement during the window serves the remainder), or nil.
func (p *pass) windowServing() *v1alpha1.Instance {
	var best *v1alpha1.Instance
	for _, in := range p.insts {
		if p.stale[in.UID] || ended(in) || in.Status.ReadyTime == nil {
			continue
		}
		if best == nil || in.Status.ReadyTime.After(best.Status.ReadyTime.Time) {
			best = in
		}
	}
	return best
}

// windowLatestEnd is the latest reachable end: the serving Instance's drain start once its Allocation has started,
// read live, from the Allocation's hard end as the drain rule will read it this pass (copyLeaseEnd copies it into the
// Instance only at step 5), else from the Instance's lease end. With no live serving Instance, or no Provider view,
// there is none: status.servingWindow.latestEnd is never read back, since a hard end can move after it was written.
func (p *pass) windowLatestEnd() (time.Time, bool) {
	in := p.windowServing()
	if in == nil {
		return time.Time{}, false
	}
	var leaseEnd *metav1.Time
	if a := p.allocNamed(in.Spec.AllocationRef.Name); a != nil && a.Status.AtProvider.HardEnd != nil {
		leaseEnd = a.Status.AtProvider.HardEnd
	} else if in.Status.LeaseEnd != nil {
		leaseEnd = in.Status.LeaseEnd
	}
	if leaseEnd == nil {
		return time.Time{}, false
	}
	// With no Provider or profile view the drain window is unknown: the hard end itself is the wall, never later than
	// the job's end, so the window still can't outlast the lease.
	pv := p.pvOf(in.Labels)
	if pv == nil || pv.profile == nil {
		return leaseEnd.Time, true
	}
	ds, err := v1alpha1.DrainStart(leaseEnd.Time, pv.profile.Spec, p.md.Spec.Routing)
	if err != nil {
		return leaseEnd.Time, true
	}
	return ds, true
}

// windowEnd is the effective end: the earliest of start + servingWindow, spec.endTime and the latest reachable end;
// before the start, spec.endTime alone. ok is false when none is known.
func (p *pass) windowEnd() (time.Time, bool) {
	md := p.md
	var end time.Time
	earliest := func(t time.Time) {
		if end.IsZero() || t.Before(end) {
			end = t
		}
	}
	if md.Spec.EndTime != nil {
		earliest(md.Spec.EndTime.Time)
	}
	if start, ok := p.windowStart(); ok {
		if d, err := md.Spec.ServingWindow.AsDuration(); err == nil {
			earliest(start.Add(d))
		}
		if le, ok := p.windowLatestEnd(); ok {
			earliest(le)
		}
	}
	return end, !end.IsZero()
}

// windowEndDue reports whether the window's end has come: instances 0, which ends it for good before the start or
// after it, or the effective end reached.
func (p *pass) windowEndDue() bool {
	if p.md.Spec.Instances == 0 {
		return true
	}
	end, ok := p.windowEnd()
	return ok && !p.now.Before(end)
}

// windowAllowsPrimary reports whether step 7 may create a missing primary of a windowed deployment. Never while an
// Instance of it is live, draining or being deleted included: there is no second Instance at any time. Otherwise always
// before the start (the one primary, and one that fails, within the hold and the pause); during the window only while
// the remainder is at least the start-to-ready time, so the replacement can serve some of it; the end does not move. A
// shorter remainder creates nothing, and the window ends at its effective end (HBEP-7, The one-off serving window,
// During the window).
func (p *pass) windowAllowsPrimary() bool {
	for _, in := range p.insts {
		if !p.stale[in.UID] && !ended(in) {
			return false
		}
	}
	if _, ok := p.windowStart(); !ok {
		return true
	}
	end, ok := p.windowEnd()
	if !ok {
		return true
	}
	return end.Sub(p.now) >= p.windowStartToReady()
}

// windowStartToReady is the start-to-ready time the remainder is held to: the shortest of the classes the
// replacement could be placed in, those whose current ID is resolved and neither blocked nor held (each its last
// measured time, or the default until one is measured). It reads the status's measurements, never a past Instance,
// which a tombstone may have deleted.
func (p *pass) windowStartToReady() time.Duration {
	var best time.Duration
	for c, cid := range p.ids {
		if cid == nil || cid.id == "" || cid.problem != "" || cid.blocked != "" || (cid.held != "" && !cid.retryWait) {
			continue
		}
		if d := startToReady(p.md, c); best == 0 || d < best {
			best = d
		}
	}
	if best == 0 {
		for _, s := range p.md.Status.StartToReady {
			if d, err := s.Duration.AsDuration(); err == nil && (best == 0 || d < best) {
				best = d
			}
		}
	}
	if best == 0 {
		best = defaultStartToReady
	}
	return best
}

// windowStatus fills status.servingWindow at step 10: the start, written once and never rewritten; the effective end;
// the latest reachable end; and the ignored fields. It reports whether the start is written by this pass.
func (p *pass) windowStatus(next *v1alpha1.ModelDeployment) (started bool) {
	md := p.md
	if !windowed(md) {
		next.Status.ServingWindow = nil
		return false
	}
	s := &v1alpha1.ServingWindowStatus{}
	old := md.Status.ServingWindow
	if old != nil {
		s.Start = old.Start
	}
	if md.Status.Ended != nil && old != nil && !p.windowEndedNow {
		// The window ended in an earlier pass: its end and latest end stay as that pass wrote them, whatever a later
		// edit says.
		s.End, s.LatestEnd = old.End, old.LatestEnd
		s.Ignored = ignoredFields(md)
		next.Status.ServingWindow = s
		return false
	}
	if s.Start == nil {
		if t, ok := p.windowStart(); ok {
			st := metav1.NewTime(t)
			s.Start, started = &st, true
		}
	}
	if le, ok := p.windowLatestEnd(); ok {
		t := metav1.NewTime(le)
		s.LatestEnd = &t
	}
	if rec := md.Status.Ended; rec != nil {
		// The pass that ended the window writes the end it ended at: the effective end when it had come, else the
		// record's time (instances set to 0 ends it before its effective end).
		t := rec.Time
		if end, ok := p.windowEnd(); ok && end.Before(rec.Time.Time) {
			t = metav1.NewTime(end)
		}
		s.End = &t
	} else if end, ok := p.windowEnd(); ok {
		t := metav1.NewTime(end)
		s.End = &t
		p.at(end)
		p.at(end.Add(-windowEndingLead))
	}
	s.Ignored = ignoredFields(md)
	next.Status.ServingWindow = s
	return started
}

// ignoredFields lists the fields a windowed deployment ignores whose values would hedge or over-allocate.
func ignoredFields(md *v1alpha1.ModelDeployment) []v1alpha1.IgnoredField {
	var out []v1alpha1.IgnoredField
	if w := md.Spec.HedgeWidthCount(); w > 1 {
		out = append(out, v1alpha1.IgnoredField{Field: "hedgeWidth", Value: w})
	}
	if k := md.Spec.OverAllocationCount(); k > 0 {
		out = append(out, v1alpha1.IgnoredField{Field: "overAllocation", Value: k})
	}
	return out
}

// windowEvents raises WindowStarted once the start is written, and WindowEnding once, an hour before the effective
// end, for a window that has started and not ended.
func (p *pass) windowEvents(started bool) {
	md := p.md
	if !windowed(md) {
		return
	}
	end, ok := p.windowEnd()
	if started {
		what := "no end yet"
		if ok {
			what = "it ends at " + end.UTC().Format(time.RFC3339)
		}
		p.r.Recorder.Event(md, nil, eventReady, v1alpha1.EventReasonWindowStarted,
			fmt.Sprintf("the serving window of %s started at the first ready Instance; %s", string(*md.Spec.ServingWindow), what))
	}
	if !ok || md.Status.Ended != nil || md.Status.ServingWindow == nil || md.Status.ServingWindow.Start == nil {
		return
	}
	if left := end.Sub(p.now); left > 0 && left <= windowEndingLead &&
		p.mem.once("window-ending/"+string(md.UID)+"/"+deploymentspec.FormatRecordedEnd(end)) {
		p.r.Recorder.Event(md, nil, eventEndingSoon, v1alpha1.ReasonWindowEnding,
			fmt.Sprintf("the serving window ends at %s, in %s; nothing is created to carry it on", end.UTC().Format(time.RFC3339), left.Round(time.Minute)))
	}
}
