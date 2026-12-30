package alpha

// The serving-window row (#834; HBEP-7, The one-off serving window; the science agent's ruling of 29 Dec 2026, Q5: a permanent live row). On Sano's
// gpu partition a throwaway stack serves one deployment with spec.servingWindow of ten minutes and no spec.endTime, and the row judges what the
// window does, as the controller and the API show it:
//
//  1. the Instance ready, status.servingWindow.start its ready time, and a chat through the front answered at ready and again eight minutes into the
//     window;
//  2. status.servingWindow.end exactly start + servingWindow and before its latestEnd (the drain start); status.ended recorded with reason
//     ServingWindow no earlier than that end and within two lifecycle passes of it; Progressing False, WindowEnded;
//  3. no second Instance and no second Allocation at any time of the run;
//  4. the run's job then gone, waited for on state, and hpcburst can-submit --state-dir SAFE, exit 0, its report read;
//  5. the reopen annotation set to status.ended.time with the operator's admin kubeconfig: across ten lifecycle passes no Allocation, Instance or
//     job is created, the recorded end stays (its time and reason, and no status.lastReopen), exactly one ReopenRefused is raised, and can-submit
//     stays SAFE.
//
// The verifications that would prove nothing, and are not the row's (each has a dry fault that fails it):
//   - status.ended alone after the window: the record says the deployment is shut down, not that the window ended where it should, nor that nothing it
//     made is left; the row checks the end against start + servingWindow and the record's time against the end, then waits until the job is gone and
//     reads can-submit's report;
//   - the reason ServingWindow alone: every end of a windowed deployment has it, a lease drain's, an earlier spec.endTime's and instances 0's too, so
//     the reason does not show the window ended it; the row checks that the end is start + servingWindow and before latestEnd;
//   - a run with spec.endTime set: an end at or before the drain start stops a replacement and ends the deployment by itself, so a broken window rule
//     would pass; the row creates the deployment with none (endTimeAtCreate), reads that the API held none, and fails when one was set;
//   - a count of Instances or Allocations at the end: one created and gone between two reads would be missed; the row counts every UID the watch saw
//     across the run, with the API's;
//   - hpcburst reopen's refusal alone: the command refuses a window's end on its own side, before any write, so it never reaches the controller; the
//     row writes the annotation directly, as the operator's admin kubeconfig can, and judges the controller;
//   - "nothing created" after a reopen that names no recorded end: such a value does nothing anyway; the row writes the record's own time, reads it
//     back, and wants exactly one ReopenRefused, which only a named reopen raises;
//   - ReopenRefused Event objects alone: a repeat folds into one object's series only minutes later; the row counts raises on the controller's
//     counter, from one process (RaisedOf);
//   - "status.ended present" after the reopen: a cleared window end would be recorded again at the next pass; the row wants the same time and reason,
//     and status.lastReopen unset.

import (
	"fmt"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// SanoServingWindowName is the row's name.
const SanoServingWindowName = "alpha-sano-serving-window"

const (
	// ServingWindowLength is the row's spec.servingWindow: past the API's minimum of one minute (the CRD's CEL rule), with room for the late chat
	// before it ends.
	ServingWindowLength = 10 * time.Minute
	// ServingWindowLateChat is how far into the window the second chat is sent: inside it, near its end.
	ServingWindowLateChat = 8 * time.Minute
	// ServingWindowEndSlack is how long after the window's end its record may come: two lifecycle passes, a pass at least every 30 seconds
	// (internal/lifecycle, maxRequeue), though the pass that writes the end asks for one at it.
	ServingWindowEndSlack = 2 * 30 * time.Second
)

// SanoServingWindowRow is the row: one job of one A100 on Sano's gpu partition, the Nanbeige example at the rows' max-model-len of 32768, warm from the
// Provider's staging, posted to #834, with a servingWindow of ServingWindowLength and no spec.endTime (endTimeAtCreate). The lease is the shortest the
// profile's clock allows (MinLease): the window ends well before its drain start. Its overAllocation is the example's 0, and its one Instance the
// example's instances.
//
// It releases its Allocation when idle after the rows' idle limit (Row.ReleaseWhenIdle, Timing.IdleLimit, 2 minutes): the window's end keeps the
// deployment, so its drained Allocation, and the job, stay until that limit has passed, and can-submit is SAFE only once the job is gone.
func SanoServingWindowRow() Row {
	return Row{Name: SanoServingWindowName, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: MinLease(), Budget: 205 * time.Minute, MostJobs: 1,
		PostsTo: "#834", Deployment: SanoNanbeigeDeployment, ProviderStaging: true, ReleaseWhenIdle: true, ServingWindow: ServingWindowLength}
}

// IsSanoServingWindow says whether a row is the serving-window row.
func IsSanoServingWindow(name string) bool { return name == SanoServingWindowName }

// endTimeAtCreate says whether the row's deployment is created with the end that keeps it to its job count, and that end then moved to its
// Instance's drain start (liveRun.deployment, oneJob). A windowed row's is not: a windowed deployment never has a replacement (internal/lifecycle,
// servesPast and replacements), and an end at or before the drain start would itself stop one, hiding what the row checks.
func endTimeAtCreate(row Row) bool { return row.ServingWindow == 0 }

// ChatObs is one chat sent through the front: when, and its status (0 when no answer came).
type ChatObs struct {
	Sent   time.Time `json:"sent"`
	Status int       `json:"status"`
}

// WindowStatusObs is status.servingWindow as the row read it: each time zero when it was not written.
type WindowStatusObs struct {
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	LatestEnd time.Time `json:"latestEnd"`
}

// ReopenObs is step 5: the reopen annotation on the ended deployment and what stood across the passes after it.
type ReopenObs struct {
	Applied bool `json:"applied"`
	// Named says the annotation, read back, is the recorded end's time exactly (deploymentspec.FormatRecordedEnd of status.ended.time).
	Named bool `json:"named"`
	// Passes counts the distinct status.lastReconcileTime readings of a second after the one the write returned in (passAfterWrite): the annotation
	// does not move metadata.generation, so a pass is told from one before the write by its time alone.
	Passes    int       `json:"passes"`
	FirstPass time.Time `json:"firstPass"`
	LastPass  time.Time `json:"lastPass"`
	// What existed before the write and after the passes: the run's Allocations and Instances by UID, and the run's job tags in the queue.
	AllocsBefore []string `json:"allocsBefore"`
	AllocsAfter  []string `json:"allocsAfter"`
	InstsBefore  []string `json:"instsBefore"`
	InstsAfter   []string `json:"instsAfter"`
	TagsBefore   []string `json:"tagsBefore"`
	TagsAfter    []string `json:"tagsAfter"`
	// EndedKept is status.ended still the window's record (its time and reason) after the passes; LastReopen is status.lastReopen written.
	EndedKept  bool `json:"endedKept"`
	LastReopen bool `json:"lastReopen"`
	// RefusedBefore and Refused are the deployment's ReopenRefused Event objects before the write and after the passes.
	RefusedBefore int `json:"refusedBefore"`
	Refused       int `json:"refused"`
	// RaisedBefore and RaisedAfter are the controller's raised-events counter for ReopenRefused (RaisedOf) before the write and after the passes;
	// RaisedRead says both reads answered from one controller process.
	RaisedBefore float64 `json:"raisedBefore"`
	RaisedAfter  float64 `json:"raisedAfter"`
	RaisedRead   bool    `json:"raisedRead"`
}

// ServingWindowObs is what the row saw.
type ServingWindowObs struct {
	Deployment DeploymentSpec `json:"deployment"`
	Tags       []string       `json:"tags"`
	// EndTimeSet is spec.endTime as the API held it once the Instance was ready.
	EndTimeSet bool      `json:"endTimeSet"`
	ReadyAt    time.Time `json:"readyAt"`
	AtReady    ChatObs   `json:"atReady"`
	Late       ChatObs   `json:"late"`
	// Serving is status.servingWindow read at the late chat, while the Instance served; EndAfter is its end as the pass that ended the window wrote
	// it, read after the record.
	Serving  WindowStatusObs `json:"serving"`
	EndAfter time.Time       `json:"endAfter"`
	// EndedAt and EndedReason are status.ended's, zero when no end was recorded.
	EndedAt     time.Time `json:"endedAt"`
	EndedReason string    `json:"endedReason"`
	// ProgressingStatus and ProgressingReason are the deployment's Progressing condition after the record.
	ProgressingStatus string `json:"progressingStatus"`
	ProgressingReason string `json:"progressingReason"`
	// Instances and Allocations are the distinct UIDs of the run's Instances and Allocations seen across the run, by the API and the watch.
	Instances   int `json:"instances"`
	Allocations int `json:"allocations"`
	// JobGone says the run's job was seen gone after the end, and JobGoneAfter how long after the record was seen.
	JobGone      bool          `json:"jobGone"`
	JobGoneAfter time.Duration `json:"jobGoneAfter"`
	AfterEnd     OpCommand     `json:"afterEnd"`
	Reopen       ReopenObs     `json:"reopen"`
	AfterReopen  OpCommand     `json:"afterReopen"`
}

// VerifyServingWindow judges the row: the deployment, the ledger and the one Allocation as every row's are, and each step.
func VerifyServingWindow(row Row, o ServingWindowObs, jobs []provider.Job) []string {
	var f []string
	f = append(f, deploymentChecks(row, o.Deployment)...)
	lf, _ := ledgerChecks(row, o.Tags, jobs)
	f = append(f, lf...)
	f = append(f, tagCountChecks(row, o.Tags, "the row makes exactly one Allocation")...)
	if o.EndTimeSet {
		f = append(f, "the deployment had a spec.endTime: an end at or before the drain start stops a replacement by itself, so the window alone must end it")
	}
	if o.ReadyAt.IsZero() {
		f = append(f, "the Instance was not seen ready")
	}
	f = append(f, chatChecks("at ready", o.AtReady)...)
	f = append(f, chatChecks(ServingWindowLateChat.String()+" into the window", o.Late)...)
	f = append(f, windowChecks(row, o)...)
	f = append(f, windowEndedChecks(o)...)
	if o.Instances != 1 {
		f = append(f, fmt.Sprintf("%d Instances were seen across the run, want exactly one: a windowed deployment has no second Instance at any time", o.Instances))
	}
	if o.Allocations != 1 {
		f = append(f, fmt.Sprintf("%d Allocations were seen across the run, want exactly one", o.Allocations))
	}
	if !o.JobGone {
		f = append(f, "the run's job was not seen gone after the window's end: a recorded end alone proves nothing")
	}
	f = append(f, canSubmitChecks("after the window's end", o.AfterEnd, 0, "safe")...)
	f = append(f, reopenChecks(o.Reopen)...)
	f = append(f, canSubmitChecks("after the reopen", o.AfterReopen, 0, "safe")...)
	return dedupe(f)
}

// chatChecks judges one chat: answered, with 200.
func chatChecks(when string, c ChatObs) []string {
	switch {
	case c.Sent.IsZero():
		return []string{"the chat " + when + " was not sent"}
	case c.Status != 200:
		return []string{fmt.Sprintf("the chat %s was %s, want 200", when, chatWord(c))}
	}
	return nil
}

// windowChecks judges status.servingWindow: its start the Instance's ready time, its end start + servingWindow, before latestEnd, unmoved by the end,
// and the late chat inside it, at ServingWindowLateChat or later.
func windowChecks(row Row, o ServingWindowObs) []string {
	var f []string
	s := o.Serving
	if s.Start.IsZero() {
		return []string{"status.servingWindow.start was not written while the Instance served"}
	}
	if !s.Start.Equal(o.ReadyAt) {
		f = append(f, fmt.Sprintf("status.servingWindow.start is %s off the Instance's ready time: the window starts at the first ready Instance", s.Start.Sub(o.ReadyAt)))
	}
	if s.End.IsZero() {
		return append(f, "status.servingWindow.end was not written while the Instance served")
	}
	if got := s.End.Sub(s.Start); got != row.ServingWindow {
		f = append(f, fmt.Sprintf("status.servingWindow.end is %s after its start, want the row's servingWindow, %s", got, row.ServingWindow))
	}
	if s.LatestEnd.IsZero() {
		f = append(f, "status.servingWindow.latestEnd was not written while the Instance served")
	} else if !s.End.Before(s.LatestEnd) {
		f = append(f, "the window's end is not before its latestEnd (the drain start): the lease, not the window, would have ended it")
	}
	if o.EndAfter.IsZero() {
		f = append(f, "status.servingWindow.end was not kept after the window's end")
	} else if !o.EndAfter.Equal(s.End) {
		f = append(f, fmt.Sprintf("the end the ending pass wrote is %s off the end written while the Instance served", o.EndAfter.Sub(s.End)))
	}
	if !o.Late.Sent.IsZero() {
		if o.Late.Sent.Before(s.Start.Add(ServingWindowLateChat)) {
			f = append(f, fmt.Sprintf("the late chat was sent before %s into the window", ServingWindowLateChat))
		}
		if !o.Late.Sent.Before(s.End) {
			f = append(f, "the late chat was sent at or after the window's end")
		}
	}
	return f
}

// windowEndedChecks judges the record: reason ServingWindow, its time no earlier than the window's end and within ServingWindowEndSlack of it, and
// Progressing False, WindowEnded.
func windowEndedChecks(o ServingWindowObs) []string {
	if o.EndedAt.IsZero() {
		return []string{"status.ended was not recorded after the window's end"}
	}
	var f []string
	if o.EndedReason != v1alpha1.EndRecordServingWindow {
		f = append(f, fmt.Sprintf("status.ended's reason is %q, want %s", o.EndedReason, v1alpha1.EndRecordServingWindow))
	}
	if end := o.Serving.End; !end.IsZero() {
		switch d := o.EndedAt.Sub(end); {
		case d < 0:
			f = append(f, fmt.Sprintf("the end was recorded %s before the window's end", -d))
		case d > ServingWindowEndSlack:
			f = append(f, fmt.Sprintf("the end was recorded %s after the window's end, more than two lifecycle passes (%s)", d, ServingWindowEndSlack))
		}
	}
	if o.ProgressingStatus != "False" || o.ProgressingReason != v1alpha1.ReasonWindowEnded {
		f = append(f, fmt.Sprintf("Progressing is %q, %q after the end; want False, %s", o.ProgressingStatus, o.ProgressingReason, v1alpha1.ReasonWindowEnded))
	}
	return f
}

// reopenChecks judges step 5.
func reopenChecks(e ReopenObs) []string {
	if !e.Applied {
		return []string{"the reopen annotation was not set on the ended deployment"}
	}
	var f []string
	if !e.Named {
		f = append(f, "the reopen annotation does not name the recorded end (status.ended.time): a value that names no end does nothing anyway")
	}
	if e.Passes < OperatorPasses {
		f = append(f, fmt.Sprintf("%d lifecycle passes were seen after the reopen, want %d", e.Passes, OperatorPasses))
	}
	if added(e.AllocsBefore, e.AllocsAfter) {
		f = append(f, "an Allocation was created after the reopen of the window's end")
	}
	if added(e.InstsBefore, e.InstsAfter) {
		f = append(f, "an Instance was created after the reopen of the window's end")
	}
	if added(e.TagsBefore, e.TagsAfter) {
		f = append(f, "a job of the run was submitted after the reopen of the window's end")
	}
	if !e.EndedKept {
		f = append(f, "status.ended was not kept after the reopen: a window's end is final")
	}
	if e.LastReopen {
		f = append(f, "status.lastReopen was written: the reopen acted on a window's end, which is final")
	}
	switch {
	case !e.RaisedRead:
		f = append(f, "the controller's raised-events counter could not be read before and after the passes, so how many ReopenRefused were raised is unknown")
	case e.RaisedAfter < e.RaisedBefore:
		f = append(f, fmt.Sprintf("the controller's raised-events counter fell from %g to %g between the reads: it was reset, so how many ReopenRefused were raised is unknown", e.RaisedBefore, e.RaisedAfter))
	case e.RaisedAfter-e.RaisedBefore != 1:
		f = append(f, fmt.Sprintf("%g ReopenRefused raised after the reopen (the controller's raised-events counter), want exactly one", e.RaisedAfter-e.RaisedBefore))
	}
	if e.Refused-e.RefusedBefore != 1 {
		f = append(f, fmt.Sprintf("%d ReopenRefused Event object(s) after the reopen, want exactly one", e.Refused-e.RefusedBefore))
	}
	return f
}

// passAfterWrite says whether a status.lastReconcileTime reading is a pass after the write that returned at written: both are read to the second, so
// a pass in the write's own second may have read the deployment before it, and is not counted.
func passAfterWrite(lastReconcile, written time.Time) bool {
	return lastReconcile.Unix() > written.Unix()
}

// servingWindowPost is the row's text to post: durations and counts, and no path, name or job.
func servingWindowPost(row Row, o ServingWindowObs, failures []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s; servingWindow %s\n", verdictLine(row, failures), deploymentLine(o.Deployment), o.Deployment.ServingWindow)
	endTime := "none"
	if o.EndTimeSet {
		endTime = "set"
	}
	fmt.Fprintf(&b, "- spec.endTime: %s; chats through the front: at ready %s, %s into the window %s\n", endTime, chatWord(o.AtReady), ServingWindowLateChat, chatWord(o.Late))
	s := o.Serving
	if !s.Start.IsZero() && !s.End.IsZero() {
		latest := "latestEnd not written"
		if !s.LatestEnd.IsZero() {
			latest = fmt.Sprintf("%s before latestEnd, the drain start", s.LatestEnd.Sub(s.End).Round(time.Second))
		}
		fmt.Fprintf(&b, "- status.servingWindow: end %s after the start; %s\n", s.End.Sub(s.Start), latest)
	} else {
		b.WriteString("- status.servingWindow: start or end not written\n")
	}
	if !o.EndedAt.IsZero() {
		after := "no end to measure from"
		if !s.End.IsZero() {
			after = fmt.Sprintf("%s after the window's end", o.EndedAt.Sub(s.End))
		}
		fmt.Fprintf(&b, "- status.ended: reason %s, recorded %s; Progressing %s, %s\n", o.EndedReason, after, o.ProgressingStatus, o.ProgressingReason)
	} else {
		b.WriteString("- status.ended: not recorded\n")
	}
	gone := "no"
	if o.JobGone {
		gone = fmt.Sprintf("yes, %s after the end was seen recorded", o.JobGoneAfter.Round(time.Second))
	}
	fmt.Fprintf(&b, "- Instances seen across the run: %d; Allocations: %d; the run's job gone: %s; can-submit: %s, exit %d\n", o.Instances, o.Allocations, gone,
		verdictWord(o.AfterEnd), o.AfterEnd.Exit)
	e := o.Reopen
	if e.Applied {
		fmt.Fprintf(&b, "- the reopen annotation naming the recorded end: %s; %d lifecycle passes%s; Allocations, Instances and jobs created: %s; ReopenRefused raised: %g; "+
			"the end kept: %s; status.lastReopen written: %s; can-submit: %s, exit %d\n", yesNo(e.Named), e.Passes, reopenSpacing(e), reopenCreated(e),
			e.RaisedAfter-e.RaisedBefore, yesNo(e.EndedKept), yesNo(e.LastReopen), verdictWord(o.AfterReopen), o.AfterReopen.Exit)
	} else {
		b.WriteString("- the reopen annotation was not set\n")
	}
	return b.String()
}

// chatWord is a chat's outcome in words.
func chatWord(c ChatObs) string {
	switch {
	case c.Sent.IsZero():
		return "not sent"
	case c.Status == 0:
		return "not answered"
	}
	return fmt.Sprintf("answered %d", c.Status)
}

// reopenSpacing is the measured span of the counted passes and their mean spacing, from their own times (passSpacing's words).
func reopenSpacing(e ReopenObs) string {
	return passSpacing(EditObs{Passes: e.Passes, FirstPass: e.FirstPass, LastPass: e.LastPass})
}

// reopenCreated is "none", or what was created after the reopen (createdWords's words).
func reopenCreated(e ReopenObs) string {
	return createdWords(EditObs{AllocsBefore: e.AllocsBefore, AllocsAfter: e.AllocsAfter, InstsBefore: e.InstsBefore, InstsAfter: e.InstsAfter,
		TagsBefore: e.TagsBefore, TagsAfter: e.TagsAfter})
}
