package alpha

// The serving-window row's live steps (servingwindow.go). They observe and judge nothing: the chats' statuses, status.servingWindow, the record, the
// run's objects, the queue, can-submit's reports and the deployment's events go into ServingWindowObs, which VerifyServingWindow judges. Every wait is
// on state; none is a fixed sleep.

import (
	"context"
	"net/http"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
)

func (r *liveRun) ServingWindow(ctx context.Context, p Plan) (ServingWindowObs, error) {
	r.start(p)
	in, err := r.firstReady(p)
	if err != nil {
		return ServingWindowObs{}, err
	}
	o := ServingWindowObs{Deployment: r.observedDeployment()}
	if in.Status.ReadyTime != nil {
		o.ReadyAt = in.Status.ReadyTime.Time
	}
	md, err := r.opDeployment()
	if err != nil {
		r.t.Fatalf("the run's deployment: %v", err)
	}
	o.EndTimeSet = md.Spec.EndTime != nil
	o.AtReady = r.swChat()
	// The window's start, written by the pass that saw the first ready Instance; the late chat is timed from it, on this host's clock, which is the
	// controller's.
	var start time.Time
	r.waitFor(stack.WaitDeadline, "status.servingWindow.start", func() bool {
		s, ok := r.swStatus()
		start = s.Start
		return ok && !start.IsZero()
	})
	at := start.Add(ServingWindowLateChat)
	r.waitFor(time.Until(at)+time.Minute, "the late chat's time in the window", func() bool { return !time.Now().Before(at) })
	// status.servingWindow while the Instance serves (latestEnd is written only while a serving Instance is live): a read that fails is read again,
	// what a read returns is kept as it is.
	r.waitFor(stack.WaitDeadline, "status.servingWindow while the Instance serves", func() bool {
		s, ok := r.swStatus()
		o.Serving = s
		return ok
	})
	o.Late = r.swChat()
	end := o.Serving.End
	if end.IsZero() {
		end = start.Add(p.Row.ServingWindow)
	}
	// On state: the window's end recorded, waited for until its end, two passes past it and the API's deadline.
	r.waitFor(time.Until(end)+ServingWindowEndSlack+stack.WaitDeadline, "the window's end recorded", func() bool {
		md, err := r.opDeployment()
		if err != nil || md.Status.Ended == nil {
			return false
		}
		o.EndedAt, o.EndedReason = md.Status.Ended.Time.Time, md.Status.Ended.Reason
		return true
	})
	seen := time.Now()
	// The record is a status write of its own, before the pass sets its conditions and status.servingWindow: both are read once that pass has
	// written them, or after two passes, whatever they say then. Each read replaces all three values, so they always come from one object: an end
	// read before the ending pass is never paired with that pass's WindowEnded (the Gemini Carbon round's major).
	r.swUntil(ServingWindowEndSlack, func() bool {
		md, err := r.opDeployment()
		if err != nil {
			return false
		}
		o.ProgressingStatus, o.ProgressingReason, o.EndAfter = "", "", time.Time{}
		if c := apimeta.FindStatusCondition(md.Status.Conditions, v1alpha1.ConditionProgressing); c != nil {
			o.ProgressingStatus, o.ProgressingReason = string(c.Status), c.Reason
		}
		if w := md.Status.ServingWindow; w != nil && w.End != nil {
			o.EndAfter = w.End.Time
		}
		return o.ProgressingReason == v1alpha1.ReasonWindowEnded && !o.EndAfter.IsZero()
	})
	// The drain, then the idle limit after which retention releases the emptied Allocation (the row's ReleaseWhenIdle), then the job's end.
	// can-submit then runs once: polling it until SAFE would retry the assertion.
	r.waitState(r.dw+r.tm.IdleLimit+EndMargin, "nothing of the run live after the window's end", r.opRunGone)
	o.JobGone, o.JobGoneAfter = true, time.Since(seen)
	o.AfterEnd = r.canSubmit(ctx)
	o.Reopen = r.swReopen(ctx)
	o.AfterReopen = r.canSubmit(ctx)
	// Every Instance and Allocation of the run, from the watch, which records every version it saw, once it has caught up: one created and gone
	// between two reads still counts.
	if err := r.syncWatch(ctx, stack.KindAllocations|stack.KindInstances, "the run's objects at its end"); err != nil {
		r.t.Fatalf("the watch could not catch up at the run's end: %v", err)
	}
	allocs, insts := r.opSeen()
	o.Allocations, o.Instances = len(allocs), len(insts)
	if o.Tags, err = r.runTags(); err != nil {
		return ServingWindowObs{}, err
	}
	return o, nil
}

// swChat sends one non-stream chat through the front, and records when and its status.
func (r *liveRun) swChat() ChatObs {
	c := ChatObs{Sent: time.Now()}
	rp := r.fc.Send("/v1/chat/completions", stack.ChatBody(r.fc.Model, 1, 0, false, ""), "")
	if rp.Err != nil || rp.Status == 0 {
		r.t.Logf("a chat to the front got no answer: %v", rp.Err)
		return c
	}
	c.Status = rp.Status
	if rp.Status != http.StatusOK {
		r.t.Logf("a chat to the front: status %d: %.300s", rp.Status, rp.Body)
	}
	return c
}

// swStatus is status.servingWindow as the API holds it now, each time zero when it is not written; ok is false when the read failed, which is
// never taken for a status not written.
func (r *liveRun) swStatus() (s WindowStatusObs, ok bool) {
	md, err := r.opDeployment()
	if err != nil {
		r.t.Logf("the run's deployment could not be read for status.servingWindow: %v", err)
		return s, false
	}
	if md.Status.ServingWindow == nil {
		return s, true
	}
	w := md.Status.ServingWindow
	if w.Start != nil {
		s.Start = w.Start.Time
	}
	if w.End != nil {
		s.End = w.End.Time
	}
	if w.LatestEnd != nil {
		s.LatestEnd = w.LatestEnd.Time
	}
	return s, true
}

// swUntil polls cond on state until it holds or d has passed (within the test's own deadline, stack.BoundedDeadline), and says which: unlike
// waitFor, a condition that never holds is the verdict's to judge, not a failed step.
func (r *liveRun) swUntil(d time.Duration, cond func() bool) bool {
	deadline, _ := stack.BoundedDeadline(r.t, d)
	for {
		r.checkGuard()
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// swReopen is step 5: the reopen annotation set to status.ended.time on the ended deployment through the stack's admin kubeconfig (an identity of
// hpcburst identity add may not write it: config/admission/capacity-guard.yaml), then OperatorPasses lifecycle passes after the write, and what
// exists before and after.
func (r *liveRun) swReopen(ctx context.Context) ReopenObs {
	var e ReopenObs
	before, err := r.opDeployment()
	if err != nil || before.Status.Ended == nil {
		r.t.Logf("the ended deployment could not be read before the reopen: %v", err)
		return e
	}
	e.AllocsBefore, e.InstsBefore = r.opSeen()
	e.TagsBefore = queueNames(r.opAllTags())
	e.RefusedBefore = r.deploymentEvents(v1alpha1.ReasonReopenRefused)
	raisedBefore, startBefore, rerr := r.lifecycleRaised(v1alpha1.ReasonReopenRefused)
	value := deploymentspec.FormatRecordedEnd(before.Status.Ended.Time.Time)
	md := before.DeepCopy()
	patch := client.MergeFrom(before.DeepCopy())
	if md.Annotations == nil {
		md.Annotations = map[string]string{}
	}
	md.Annotations[v1alpha1.AnnotationReopen] = value
	cctx, cancel := stack.CallCtx(r.t)
	err = r.c.Patch(cctx, md, patch)
	cancel()
	if err != nil {
		r.t.Logf("the reopen annotation could not be set: %v", err)
		return e
	}
	written := time.Now()
	e.Applied = true
	if got, err := r.opDeployment(); err == nil && got.Status.Ended != nil {
		e.Named = got.Annotations[v1alpha1.AnnotationReopen] == value && value == deploymentspec.FormatRecordedEnd(got.Status.Ended.Time.Time)
	}
	seen := map[time.Time]bool{}
	r.waitFor(OperatorPassesWait, "ten lifecycle passes after the reopen", func() bool {
		if md, err := r.opDeployment(); err == nil && md.Status.LastReconcileTime != nil && passAfterWrite(md.Status.LastReconcileTime.Time, written) {
			seen[md.Status.LastReconcileTime.Time] = true
		}
		return len(seen) >= OperatorPasses
	})
	e.Passes = len(seen)
	for at := range seen {
		if e.FirstPass.IsZero() || at.Before(e.FirstPass) {
			e.FirstPass = at
		}
		if at.After(e.LastPass) {
			e.LastPass = at
		}
	}
	// What was created is read from the watch after it has caught up, with the queue's tags of any state beside it (opEditEndTime's reading).
	if err := r.syncWatch(ctx, stack.KindAllocations|stack.KindInstances, "the run's objects after the reopen"); err != nil {
		r.t.Fatalf("the watch could not catch up after the reopen: %v", err)
	}
	e.AllocsAfter, e.InstsAfter = r.opSeen()
	e.TagsAfter = queueNames(r.opAllTags())
	if after, err := r.opDeployment(); err == nil && after.Status.Ended != nil {
		e.EndedKept = after.Status.Ended.Time.Equal(&before.Status.Ended.Time) && after.Status.Ended.Reason == before.Status.Ended.Reason
		e.LastReopen = after.Status.LastReopen != nil
	}
	e.Refused = r.deploymentEvents(v1alpha1.ReasonReopenRefused)
	raisedAfter, startAfter, aerr := r.lifecycleRaised(v1alpha1.ReasonReopenRefused)
	e.RaisedBefore, e.RaisedAfter = raisedBefore, raisedAfter
	e.RaisedRead = rerr == nil && aerr == nil && startBefore == startAfter
	return e
}
