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
// Instance of the deployment the pass sees (written at step 10 of this pass).
func (p *pass) windowStart() (time.Time, bool) {
	if s := p.md.Status.ServingWindow; s != nil && s.Start != nil {
		return s.Start.Time, true
	}
	var first time.Time
	for _, in := range p.insts {
		if t := in.Status.ReadyTime; t != nil && (first.IsZero() || t.Time.Before(first)) {
			first = t.Time
		}
	}
	return first, !first.IsZero()
}

// windowServing is the Instance whose lease bounds the window: the live Instance with a lease end that became ready
// last (a replacement during the window serves the remainder), or nil.
func (p *pass) windowServing() *v1alpha1.Instance {
	var best *v1alpha1.Instance
	for _, in := range p.insts {
		if ended(in) || in.Status.LeaseEnd == nil || in.Status.ReadyTime == nil {
			continue
		}
		if best == nil || in.Status.ReadyTime.After(best.Status.ReadyTime.Time) {
			best = in
		}
	}
	return best
}

// windowLatestEnd is the latest reachable end: the serving Instance's drain start once its Allocation has started,
// read live when the pass has its Provider's view, else from status.servingWindow.latestEnd.
func (p *pass) windowLatestEnd() (time.Time, bool) {
	if in := p.windowServing(); in != nil {
		if pv := p.pvOf(in.Labels); pv != nil {
			if ds, ok := p.drainStart(in, pv); ok {
				return ds, true
			}
		}
	}
	if s := p.md.Status.ServingWindow; s != nil && s.LatestEnd != nil {
		return s.LatestEnd.Time, true
	}
	return time.Time{}, false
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

// windowAllowsPrimary reports whether step 7 may create a missing primary of a windowed deployment: always before the
// start (the one primary, and one that fails, within the hold and the pause); during the window only while the
// remainder is at least the class's start-to-ready time, so the replacement can serve some of it; the end does not
// move. A shorter remainder creates nothing, and the window ends at its effective end.
func (p *pass) windowAllowsPrimary() bool {
	start, ok := p.windowStart()
	if !ok {
		return true
	}
	end, ok := p.windowEnd()
	if !ok {
		return true
	}
	return end.Sub(p.now) >= startToReady(p.md, p.windowClass()) && !start.After(p.now)
}

// windowClass is the class of the Instance that started the window, for its start-to-ready time; the zero class
// (whose start-to-ready time is the default) when it is gone.
func (p *pass) windowClass() v1alpha1.AcceleratorClass {
	start, ok := p.windowStart()
	if !ok {
		return v1alpha1.AcceleratorClass{}
	}
	for _, in := range p.insts {
		if t := in.Status.ReadyTime; t != nil && t.Time.Equal(start) {
			if c, ok := p.holdClassOf(in); ok {
				return c
			}
		}
	}
	return v1alpha1.AcceleratorClass{}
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
	if old := md.Status.ServingWindow; old != nil {
		s.Start = old.Start
	}
	if s.Start == nil {
		if t, ok := p.windowStart(); ok {
			st := metav1.NewTime(t)
			s.Start, started = &st, true
		}
	}
	if le, ok := p.windowLatestEnd(); ok && p.windowServing() != nil {
		t := metav1.NewTime(le)
		s.LatestEnd = &t
	}
	if end, ok := p.windowEnd(); ok {
		t := metav1.NewTime(end)
		s.End = &t
		p.at(end)
		p.at(end.Add(-windowEndingLead))
	}
	if w := md.Spec.HedgeWidthCount(); w > 1 {
		s.Ignored = append(s.Ignored, v1alpha1.IgnoredField{Field: "hedgeWidth", Value: w})
	}
	if k := md.Spec.OverAllocationCount(); k > 0 {
		s.Ignored = append(s.Ignored, v1alpha1.IgnoredField{Field: "overAllocation", Value: k})
	}
	next.Status.ServingWindow = s
	return started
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
