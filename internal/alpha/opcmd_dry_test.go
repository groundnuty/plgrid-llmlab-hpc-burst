package alpha

// The operator-commands row's dry stand-in (opcmd.go): one tagged job on the fake cluster, started and ended, and the observation a healthy run
// makes, which each fault breaks as a wrong run would. Each forbidden verification of the row has a fault that a run judged only that way would pass.

import (
	"context"
	"time"
)

// opDryCases are the row's dry cases: the healthy run, with another stack's job on the login and without one, and each fault with a substring of the
// failure it must raise.
var opDryCases = []dryCase{
	{"", ""},
	{"no-foreign", ""},     // no other stack's job at the time: SAFE still holds, and the text says the shared-login path was not exercised
	{"marker-foreign", ""}, // another stack's job identified by its stack marker, so listed with no provider prefix: it shares no prefix with the run's Provider
	{"check-fails", "hpcburst check gave FAIL, exit 1; want PASS, exit 0"},
	{"check-not-run", "hpcburst check did not run"},
	{"serving-safe", "while serving, can-submit gave SAFE, exit 0; want UNSAFE, exit 1"},
	{"unsafe-exit-only", "while serving, can-submit's reasons do not name the run's own job"},
	{"kubeconfig", "can-submit ran without --state-dir or with --kubeconfig"},
	{"end-fails", "hpcburst end --now exited 1, want 0"},
	{"not-ended", "status.ended was not recorded after hpcburst end --now"},
	{"job-lingers", "the run's job was not seen gone after the end"},
	{"after-unknown", "after the end, can-submit gave UNKNOWN, exit 3; want SAFE, exit 0"},
	{"after-unmatched", "after the end, can-submit left 1 tag-shaped job(s) unmatched"},
	{"foreign-missing", "is missing from can-submit's foreign list"},
	{"foreign-unseen", "neither read of the queue saw"},
	{"foreign-own", "can-submit listed the run's own job as another stack's"},
	{"shared-prefix", "shares a prefix with another stack's"},
	{"edit-not-applied", "the later endTime was not applied to the ended deployment"},
	{"few-passes", "9 lifecycle passes were seen after the endTime edit, want 10"},
	{"allocation-after-edit", "an Allocation was created after the endTime edit"},
	{"instance-after-edit", "an Instance was created after the endTime edit"},
	{"job-after-edit", "a job of the run was submitted after the endTime edit"},
	{"end-dropped", "status.ended was not kept after the endTime edit"},
	{"ignored-none", "0 EndTimeIgnored raised after the endTime edit (the controller's raised-events counter), want exactly one"},
	{"ignored-raised-twice", "2 EndTimeIgnored raised after the endTime edit"},
	{"ignored-no-object", "0 EndTimeIgnored Event object(s) after the endTime edit, want exactly one"},
	{"raised-unread", "the controller's raised-events counter could not be read"},
	{"controller-restarted", "the controller's raised-events counter could not be read"},
	{"raised-fell", "the controller's raised-events counter fell from 1 to 0 between the reads"},
	{"queue-unread", "the queue could not be read around the after-end can-submit"},
	{"unsafe-after-edit", "after the endTime edit, can-submit gave UNSAFE, exit 1; want SAFE, exit 0"},
	{"untagged", "a job tag was not written down before its submission"},
}

func init() {
	var names []string
	for _, c := range opDryCases {
		if c.fault != "" {
			names = append(names, c.fault)
		}
	}
	dryFaults["operatorcommands"] = append(names, "pend-past-bound")
	dryCases[SanoOperatorCommandsName] = opDryCases
}

// OperatorCommands is the stand-in: the run's one job submitted with its tag, started, ended by the end, and a healthy run's observation.
func (d *drySteps) OperatorCommands(_ context.Context, p Plan) (OperatorObs, error) {
	if d.fault("pend-past-bound") {
		return OperatorObs{}, d.pendPastBound(p)
	}
	tag := d.tag(p, "opcmd")
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	d.running(id)
	d.tick(8 * time.Minute) // a warm start
	ready := d.now()
	stateDir := []string{"can-submit", "--state-dir", "/dry/state", "--json"}
	other := ForeignJob{Name: "hb-sano-a100-ab12c-0123456789ab", ProviderPrefix: "sano-a100"}
	o := OperatorObs{Deployment: d.deployment(), Provider: "alpha-dry", ReadyAt: ready,
		Check:   OpCommand{Args: operatorCheckArgs("alpha-dry", "/dry/state/kubeconfig", "http://127.0.0.1:28633", "/dry/key", nil), Ran: true, Verdict: "pass"},
		Serving: OpCommand{Args: stateDir, Ran: true, Exit: 1, Verdict: "unsafe", Reasons: []string{"job 1 " + tag + " of Allocation dry/alpha-dry-ab12c is live"}},
		End:     OpCommand{Args: []string{"end", "alpha-dry", "--now", "--kubeconfig", "/dry/state/kubeconfig"}, Ran: true},
		EndedAt: ready.Add(10 * time.Minute), JobGone: true, JobGoneAfter: 2 * time.Minute,
		QueueBefore: []QueueJob{{Name: other.Name, State: "RUNNING"}},
		QueueAfter:  []QueueJob{{Name: other.Name, State: "RUNNING"}}, QueueRead: true,
		AfterEnd: OpCommand{Args: stateDir, Ran: true, Verdict: "safe", Foreign: []ForeignJob{other}},
		Edit: EditObs{Applied: true, To: ready.Add(4 * time.Hour), Generation: 3, Passes: 10, FirstPass: ready.Add(11 * time.Minute),
			LastPass: ready.Add(11*time.Minute + 270*time.Second), AllocsBefore: []string{"uid-a"}, AllocsAfter: []string{"uid-a"},
			InstsBefore: []string{"uid-i"}, InstsAfter: []string{"uid-i"}, TagsBefore: []string{tag}, TagsAfter: []string{tag}, EndedKept: true,
			Ignored: 1, RaisedBefore: 0, RaisedAfter: 1, RaisedRead: true},
		AfterEdit: OpCommand{Args: stateDir, Ran: true, Verdict: "safe", Foreign: []ForeignJob{other}},
	}
	switch {
	case d.fault("no-foreign"):
		o.QueueBefore, o.QueueAfter, o.AfterEnd.Foreign, o.AfterEdit.Foreign = nil, nil, nil, nil
	case d.fault("check-fails"):
		o.Check.Exit, o.Check.Verdict = 1, "fail"
	case d.fault("check-not-run"):
		o.Check = OpCommand{Args: o.Check.Args, Err: "it did not run to an exit"}
	case d.fault("serving-safe"):
		o.Serving.Exit, o.Serving.Verdict, o.Serving.Reasons = 0, "safe", nil
	case d.fault("unsafe-exit-only"):
		o.Serving.Reasons = []string{"deployment dry/other is able to submit: no endTime"}
	case d.fault("kubeconfig"):
		o.AfterEnd.Args = []string{"can-submit", "--kubeconfig", "/dry/state/kubeconfig", "--json"}
	case d.fault("end-fails"):
		o.End.Exit = 1
	case d.fault("not-ended"):
		o.EndedAt = time.Time{}
	case d.fault("job-lingers"):
		o.JobGone = false
	case d.fault("after-unknown"):
		o.AfterEnd.Exit, o.AfterEnd.Verdict = 3, "unknown"
	case d.fault("after-unmatched"):
		o.AfterEnd.Unmatched = []string{"hb-alpha-dry-zz9zz-0123456789ab"}
	case d.fault("foreign-missing"):
		o.AfterEnd.Foreign = nil
	case d.fault("foreign-unseen"):
		o.QueueBefore, o.QueueAfter = nil, nil
	case d.fault("foreign-own"):
		o.AfterEnd.Foreign = append(o.AfterEnd.Foreign, ForeignJob{Name: tag, ProviderPrefix: "alpha-dry"})
		o.QueueAfter = append(o.QueueAfter, QueueJob{Name: tag, State: "COMPLETED"})
	case d.fault("marker-foreign"):
		o.AfterEnd.Foreign[0].ProviderPrefix, o.AfterEdit.Foreign[0].ProviderPrefix = "", ""
	case d.fault("shared-prefix"):
		o.Provider = "sano"
		o.AfterEnd.Foreign[0].ProviderPrefix = "sano-a100"
	case d.fault("edit-not-applied"):
		o.Edit = EditObs{}
	case d.fault("few-passes"):
		o.Edit.Passes = 9
	case d.fault("allocation-after-edit"):
		o.Edit.AllocsAfter = append(o.Edit.AllocsAfter, "uid-b")
	case d.fault("instance-after-edit"):
		o.Edit.InstsAfter = append(o.Edit.InstsAfter, "uid-j")
	case d.fault("job-after-edit"):
		o.Edit.TagsAfter = append(o.Edit.TagsAfter, "hb-alpha-dry-yy8yy-0123456789ab")
	case d.fault("end-dropped"):
		o.Edit.EndedKept = false
	case d.fault("ignored-none"):
		o.Edit.Ignored, o.Edit.RaisedAfter = 0, 0
	case d.fault("ignored-raised-twice"):
		o.Edit.RaisedAfter = 2 // the second raise folded into the one Event object, which still shows one
	case d.fault("ignored-no-object"):
		o.Edit.Ignored = 0
	case d.fault("raised-unread"):
		o.Edit.RaisedRead = false
	case d.fault("controller-restarted"):
		o.Edit.RaisedRead = false // the two reads came from two processes: the counter started again
	case d.fault("raised-fell"):
		o.Edit.RaisedBefore, o.Edit.RaisedAfter = 1, 0
	case d.fault("queue-unread"):
		o.QueueRead, o.QueueBefore, o.QueueAfter = false, nil, nil
		o.AfterEnd.Foreign = nil
	case d.fault("unsafe-after-edit"):
		o.AfterEdit.Exit, o.AfterEdit.Verdict = 1, "unsafe"
	}
	d.tick(10 * time.Minute) // check and can-submit, then the end
	d.end(n, id)
	o.Tags = append([]string(nil), d.tags...)
	return o, nil
}
