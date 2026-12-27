package lifecycle

// The recorded end (beta; HBEP-7, The recorded end; #834). The first pass that finds spec.endTime past writes
// status.ended, in a status write of its own, before the pass drains, cancels or releases anything; a write that fails
// acts on nothing, and the next pass reads the deployment again. While it is recorded the deployment stays shut down
// whatever spec.endTime says (deploymentspec.ShutsDown reads it, so hpcburst can-submit agrees), a later end time that
// would have reopened it raises EndTimeIgnored once, and only a named reopen clears it.

import (
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// recordEnd runs first in the pass, before anything acts, and again after the Operations step when an End's spec write
// shut the deployment down. It carries out a pending named reopen, then records the end when spec.endTime has passed
// and none is recorded, then raises EndTimeIgnored for a later end time that the record ignores. A status write that
// fails returns its error, and the pass acts on nothing.
func (p *pass) recordEnd() error {
	md := p.md
	if md == nil || !md.DeletionTimestamp.IsZero() {
		return nil
	}
	if rec := md.Status.Ended; rec != nil && p.reopenNamed(md) {
		if rec.Reason != v1alpha1.EndRecordEndTime {
			// A serving window's end is final (HBEP-7, The one-off serving window): the reopen is refused, once per
			// record in this process.
			if p.mem.once("reopen-refused/" + string(md.UID) + "/" + deploymentspec.FormatRecordedEnd(rec.Time.Time)) {
				p.r.Recorder.Event(md, nil, eventDegraded, v1alpha1.ReasonReopenRefused,
					fmt.Sprintf("the reopen names the end recorded at %s, a serving window's end, which is final: create a new ModelDeployment to serve again",
						deploymentspec.FormatRecordedEnd(rec.Time.Time)))
			}
		} else {
			next := md.DeepCopy()
			cleared := rec.Time
			next.Status.LastReopen = &cleared
			next.Status.Ended = nil
			if err := p.updateMDStatus(next); err != nil {
				return fmt.Errorf("the reopen of the recorded end: %w", err)
			}
			p.r.Recorder.Event(p.md, nil, eventReady, v1alpha1.EventReasonReopened,
				fmt.Sprintf("the end recorded at %s was cleared by the annotation %s; the deployment follows its spec again",
					deploymentspec.FormatRecordedEnd(cleared.Time), v1alpha1.AnnotationReopen))
			md = p.md
		}
	}
	if md.Status.Ended == nil {
		// A windowed deployment's end is always reason ServingWindow, whatever brought it: the window's effective end,
		// a lease drain that ends it, an earlier spec.endTime, or instances set to 0 (HBEP-7, The one-off serving
		// window; The recorded end). It is final.
		reason, due := v1alpha1.EndRecordEndTime, md.Spec.EndTime != nil && !p.now.Before(md.Spec.EndTime.Time)
		if windowed(md) {
			reason, due = v1alpha1.EndRecordServingWindow, p.windowEndDue()
		}
		if !due {
			return nil
		}
		at := p.now
		if last := md.Status.LastReopen; last != nil && !at.After(last.Time) {
			at = last.Time.Add(time.Second) // a new end is always later than the one the last reopen cleared
		}
		next := md.DeepCopy()
		next.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(at.UTC().Truncate(time.Second)), Reason: reason}
		if md.Spec.EndTime != nil && !p.now.Before(md.Spec.EndTime.Time) {
			end := *md.Spec.EndTime
			next.Status.Ended.EndTime = &end
		}
		if err := p.updateMDStatus(next); err != nil {
			return fmt.Errorf("record the deployment's end: %w", err)
		}
		if reason == v1alpha1.EndRecordServingWindow {
			p.windowEndedNow = true
			p.r.Recorder.Event(p.md, nil, eventEnded, v1alpha1.ReasonWindowEnded,
				fmt.Sprintf("the serving window ended at %s and is final: the deployment shuts down, and a new ModelDeployment serves again",
					deploymentspec.FormatRecordedEnd(at)))
		}
		return nil
	}
	p.endTimeIgnored(md)
	return nil
}

// reopenNamed is whether md carries a named reopen of its recorded end that is still to act: the annotation names the
// record's time exactly and is not the end the last reopen cleared. Unlike deploymentspec.ReopenPending, it does not ask
// the record's reason: a window's end is named here so that its reopen can be refused.
func (p *pass) reopenNamed(md *v1alpha1.ModelDeployment) bool {
	rec := md.Status.Ended
	if rec == nil {
		return false
	}
	probe := md.DeepCopy()
	probe.Status.Ended.Reason = v1alpha1.EndRecordEndTime
	return deploymentspec.ReopenPending(probe)
}

// endTimeIgnored raises EndTimeIgnored, once for each distinct spec.endTime in this process, when the record ignores an
// end time that alone would let the deployment serve: unset, or still ahead.
func (p *pass) endTimeIgnored(md *v1alpha1.ModelDeployment) {
	rec := md.Status.Ended
	if md.Spec.EndTime != nil && !md.Spec.EndTime.After(p.now) {
		return // an end time still past ends it anyway: nothing is ignored
	}
	if rec.Reason != v1alpha1.EndRecordEndTime && md.Spec.EndTime == nil {
		return // a window's end ignores an end time only when one is set later: an unset one was never an end time
	}
	value := "none"
	if md.Spec.EndTime != nil {
		value = md.Spec.EndTime.UTC().Format(time.RFC3339)
	}
	if !p.mem.once("end-time-ignored/" + string(md.UID) + "/" + deploymentspec.FormatRecordedEnd(rec.Time.Time) + "/" + value) {
		return
	}
	at := deploymentspec.FormatRecordedEnd(rec.Time.Time)
	how := fmt.Sprintf("to serve again, set the annotation %s=%s", v1alpha1.AnnotationReopen, at)
	if rec.Reason != v1alpha1.EndRecordEndTime {
		how = "a serving window's end is final: create a new ModelDeployment to serve again"
	}
	p.r.Recorder.Event(md, nil, eventDegraded, v1alpha1.ReasonEndTimeIgnored,
		fmt.Sprintf("spec.endTime %s is ignored: the deployment's end was recorded at %s, and it stays shut down; %s", value, at, how))
}

// endTimeOf is the pass's deployment's end time as retention and an Operation's plan read it: the recorded end's time
// while one is recorded, never a later spec.endTime that the record ignores (HBEP-7, Retention; The recorded end); for
// a windowed deployment the window's effective end, computed in this pass, never status.servingWindow.end, which is
// written only at step 10 (HBEP-7, The one-off serving window, At the end); else spec.endTime.
func (p *pass) endTimeOf() *time.Time {
	md := p.md
	if md == nil {
		return nil
	}
	if deploymentspec.Ended(md) {
		t := md.Status.Ended.Time.Time
		return &t
	}
	if windowed(md) {
		if end, ok := p.windowEnd(); ok {
			return &end
		}
		return nil
	}
	if md.Spec.EndTime == nil {
		return nil
	}
	t := md.Spec.EndTime.Time
	return &t
}
