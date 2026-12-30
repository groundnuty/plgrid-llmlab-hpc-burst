package alpha

// The serving-window row's dry stand-in (servingwindow.go): one tagged job on the fake cluster, started and ended, and the observation a healthy run
// makes, which each fault breaks as a wrong run would. Each forbidden verification of the row has a fault that a run judged only that way would pass.
// The stand-in makes no API object, so the CRD's rules (servingWindow at least a minute) are not exercised here: the unit tests hold the row's window
// to them, and the live run's create is what the API checks.

import (
	"context"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// swDryCases are the row's dry cases: the healthy run, and each fault with a substring of the failure it must raise.
var swDryCases = []dryCase{
	{"", ""},
	{"no-window", "the deployment's servingWindow is not the row's"},
	{"end-time-set", "the deployment had a spec.endTime"},
	{"not-ready", "the Instance was not seen ready"},
	{"chat-at-ready-fails", "the chat at ready was answered 503, want 200"},
	{"late-chat-unanswered", "the chat 8m0s into the window was not answered, want 200"},
	{"late-chat-early", "the late chat was sent before 8m0s into the window"},
	{"late-chat-after-end", "the late chat was sent at or after the window's end"},
	{"no-start", "status.servingWindow.start was not written while the Instance served"},
	{"start-not-ready", "status.servingWindow.start is 1m0s off the Instance's ready time"},
	{"end-not-window", "status.servingWindow.end is 9m0s after its start, want the row's servingWindow, 10m0s"},
	{"no-latest-end", "status.servingWindow.latestEnd was not written while the Instance served"},
	{"ended-by-lease", "the window's end is not before its latestEnd (the drain start)"},
	{"end-moved", "the end the ending pass wrote is 1m0s off the end written while the Instance served"},
	{"end-not-kept", "status.servingWindow.end was not kept after the window's end"},
	{"not-ended", "status.ended was not recorded after the window's end"},
	{"ended-reason-endtime", `status.ended's reason is "EndTime", want ServingWindow`},
	{"ended-early", "the end was recorded 1s before the window's end"},
	{"ended-late", "the end was recorded 1m1s after the window's end, more than two lifecycle passes (1m0s)"},
	{"progressing-ended", `Progressing is "False", "Ended" after the end; want False, WindowEnded`},
	{"second-instance", "2 Instances were seen across the run, want exactly one"},
	{"second-allocation", "2 Allocations were seen across the run, want exactly one"},
	{"job-lingers", "the run's job was not seen gone after the window's end"},
	{"kubeconfig", "after the window's end, can-submit ran without --state-dir or with --kubeconfig"},
	{"after-unsafe", "after the window's end, can-submit gave UNSAFE, exit 1; want SAFE, exit 0"},
	{"after-unmatched", "after the window's end, can-submit left 1 tag-shaped job(s) unmatched"},
	{"reopen-not-applied", "the reopen annotation was not set on the ended deployment"},
	{"reopen-unnamed", "the reopen annotation does not name the recorded end"},
	{"few-passes", "9 lifecycle passes were seen after the reopen, want 10"},
	{"allocation-after-reopen", "an Allocation was created after the reopen of the window's end"},
	{"instance-after-reopen", "an Instance was created after the reopen of the window's end"},
	{"job-after-reopen", "a job of the run was submitted after the reopen of the window's end"},
	{"end-dropped", "status.ended was not kept after the reopen"},
	{"reopened", "status.lastReopen was written: the reopen acted on a window's end"},
	{"refused-none", "0 ReopenRefused raised after the reopen (the controller's raised-events counter), want exactly one"},
	{"refused-twice", "2 ReopenRefused raised after the reopen"},
	{"refused-no-object", "0 ReopenRefused Event object(s) after the reopen, want exactly one"},
	{"raised-unread", "the controller's raised-events counter could not be read before and after the passes"},
	{"raised-fell", "the controller's raised-events counter fell from 1 to 0 between the reads"},
	{"unsafe-after-reopen", "after the reopen, can-submit gave UNSAFE, exit 1; want SAFE, exit 0"},
	{"untagged", "a job tag was not written down before its submission"},
}

func init() {
	var names []string
	for _, c := range swDryCases {
		if c.fault != "" {
			names = append(names, c.fault)
		}
	}
	dryFaults["servingwindow"] = append(names, "pend-past-bound")
	dryCases[SanoServingWindowName] = swDryCases
}

// ServingWindow is the stand-in: the run's one job submitted with its tag, started, ended after the window, and a healthy run's observation.
func (d *drySteps) ServingWindow(_ context.Context, p Plan) (ServingWindowObs, error) {
	if d.fault("pend-past-bound") {
		return ServingWindowObs{}, d.pendPastBound(p)
	}
	tag := d.tag(p, "swin")
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	d.running(id)
	d.tick(8 * time.Minute) // a warm start
	ready := d.now().Truncate(time.Second)
	end := ready.Add(p.Row.ServingWindow)
	stateDir := []string{"can-submit", "--state-dir", "/dry/state", "--json"}
	o := ServingWindowObs{Deployment: d.deployment(), ReadyAt: ready,
		AtReady:  ChatObs{Sent: ready.Add(2 * time.Second), Status: 200},
		Late:     ChatObs{Sent: ready.Add(ServingWindowLateChat + time.Second), Status: 200},
		Serving:  WindowStatusObs{Start: ready, End: end, LatestEnd: ready.Add(p.Row.Lease - 15*time.Minute)},
		EndAfter: end, EndedAt: end.Add(time.Second), EndedReason: v1alpha1.EndRecordServingWindow,
		ProgressingStatus: "False", ProgressingReason: v1alpha1.ReasonWindowEnded,
		Instances: 1, Allocations: 1, JobGone: true, JobGoneAfter: 3 * time.Minute,
		AfterEnd: OpCommand{Args: stateDir, Ran: true, Verdict: "safe"},
		Reopen: ReopenObs{Applied: true, Named: true, Passes: 10, FirstPass: end.Add(4 * time.Minute), LastPass: end.Add(4*time.Minute + 270*time.Second),
			AllocsBefore: []string{"uid-a"}, AllocsAfter: []string{"uid-a"}, InstsBefore: []string{"uid-i"}, InstsAfter: []string{"uid-i"},
			TagsBefore: []string{tag}, TagsAfter: []string{tag}, EndedKept: true, Refused: 1, RaisedBefore: 0, RaisedAfter: 1, RaisedRead: true},
		AfterReopen: OpCommand{Args: stateDir, Ran: true, Verdict: "safe"},
	}
	switch {
	case d.fault("no-window"):
		o.Deployment.ServingWindow = 0
	case d.fault("end-time-set"):
		o.EndTimeSet = true
	case d.fault("not-ready"):
		o.ReadyAt = time.Time{}
	case d.fault("chat-at-ready-fails"):
		o.AtReady.Status = 503
	case d.fault("late-chat-unanswered"):
		o.Late.Status = 0
	case d.fault("late-chat-early"):
		o.Late.Sent = ready.Add(ServingWindowLateChat - time.Second)
	case d.fault("late-chat-after-end"):
		o.Late.Sent = end
	case d.fault("no-start"):
		o.Serving = WindowStatusObs{}
	case d.fault("start-not-ready"):
		o.Serving.Start = ready.Add(time.Minute) // a start that is not the first ready time, the end still start + window
		o.Serving.End, o.EndAfter, o.EndedAt = end.Add(time.Minute), end.Add(time.Minute), end.Add(time.Minute+time.Second)
		o.Late.Sent = o.Late.Sent.Add(time.Minute)
	case d.fault("end-not-window"):
		o.Serving.End, o.EndAfter, o.EndedAt = end.Add(-time.Minute), end.Add(-time.Minute), end.Add(-time.Minute+time.Second)
		o.Late.Sent = ready.Add(ServingWindowLateChat)
	case d.fault("no-latest-end"):
		o.Serving.LatestEnd = time.Time{}
	case d.fault("ended-by-lease"):
		o.Serving.LatestEnd = end // the lease's drain start, not the window, is the end
	case d.fault("end-moved"):
		o.EndAfter = end.Add(time.Minute)
	case d.fault("end-not-kept"):
		o.EndAfter = time.Time{}
	case d.fault("not-ended"):
		o.EndedAt, o.EndedReason = time.Time{}, ""
	case d.fault("ended-reason-endtime"):
		o.EndedReason = v1alpha1.EndRecordEndTime
	case d.fault("ended-early"):
		o.EndedAt = end.Add(-time.Second)
	case d.fault("ended-late"):
		o.EndedAt = end.Add(ServingWindowEndSlack + time.Second)
	case d.fault("progressing-ended"):
		o.ProgressingReason = v1alpha1.ReasonEnded
	case d.fault("second-instance"):
		o.Instances = 2
	case d.fault("second-allocation"):
		o.Allocations = 2
	case d.fault("job-lingers"):
		o.JobGone = false
	case d.fault("kubeconfig"):
		o.AfterEnd.Args = []string{"can-submit", "--kubeconfig", "/dry/state/kubeconfig", "--json"}
	case d.fault("after-unsafe"):
		o.AfterEnd.Exit, o.AfterEnd.Verdict = 1, "unsafe"
	case d.fault("after-unmatched"):
		o.AfterEnd.Unmatched = []string{"hb-alpha-dry-zz9zz-0123456789ab"}
	case d.fault("reopen-not-applied"):
		o.Reopen = ReopenObs{}
	case d.fault("reopen-unnamed"):
		o.Reopen.Named, o.Reopen.Refused, o.Reopen.RaisedAfter = false, 0, 0 // a value that names no end: nothing raised, nothing created
	case d.fault("few-passes"):
		o.Reopen.Passes = 9
	case d.fault("allocation-after-reopen"):
		o.Reopen.AllocsAfter = append(o.Reopen.AllocsAfter, "uid-b")
	case d.fault("instance-after-reopen"):
		o.Reopen.InstsAfter = append(o.Reopen.InstsAfter, "uid-j")
	case d.fault("job-after-reopen"):
		o.Reopen.TagsAfter = append(o.Reopen.TagsAfter, "hb-alpha-dry-yy8yy-0123456789ab")
	case d.fault("end-dropped"):
		o.Reopen.EndedKept = false
	case d.fault("reopened"):
		o.Reopen.LastReopen = true
	case d.fault("refused-none"):
		o.Reopen.Refused, o.Reopen.RaisedAfter = 0, 0
	case d.fault("refused-twice"):
		o.Reopen.RaisedAfter = 2 // the second raise folded into the one Event object, which still shows one
	case d.fault("refused-no-object"):
		o.Reopen.Refused = 0
	case d.fault("raised-unread"):
		o.Reopen.RaisedRead = false
	case d.fault("raised-fell"):
		o.Reopen.RaisedBefore, o.Reopen.RaisedAfter = 1, 0
	case d.fault("unsafe-after-reopen"):
		o.AfterReopen.Exit, o.AfterReopen.Verdict = 1, "unsafe"
	}
	d.tick(p.Row.ServingWindow + 5*time.Minute) // the window, its end, and the job's release
	d.end(n, id)
	o.Tags = append([]string(nil), d.tags...)
	return o, nil
}
