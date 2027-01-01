package alpha

// The operator-commands row (v0.1.0-alpha.5's gate; #834's operator commands; the science agent's rulings on #145, 28 Dec 2026). On Sano's
// shared batch login, where another framework stack's jobs run beside this one's, a throwaway stack serves one deployment and the row runs the
// commands an operator's scripts call, as an operator would, and judges each by its exit code AND its own report:
//
//  1. hpcburst check: PASS, exit 0;
//  2. hpcburst can-submit --state-dir, while it serves: UNSAFE, exit 1, its reasons naming the run's own job;
//  3. hpcburst end <md> --now: the end recorded (status.ended), and the run's job then seen gone, waited for on state;
//  4. can-submit again: SAFE, exit 0, every other stack's live job listed under foreign (none present is said, and SAFE still holds);
//  5. spec.endTime edited later on the ended deployment: across ten lifecycle passes no Allocation, Instance or job is created, exactly one
//     EndTimeIgnored is raised, the recorded end stays, and can-submit stays SAFE.
//
// The verifications that would prove nothing, and are not the row's (each has a dry fault that fails it):
//   - status.ended alone after the end: the record says the deployment is shut down, not that nothing it made is left; the row also waits until the
//     job is gone, and after the edit compares what exists, not a count;
//   - a run against an empty login taken as proof of the shared-login path: with no other stack's job, foreign cannot be exercised, so the text says
//     so in so many words, and the row's PASS is then no evidence for that path;
//   - SAFE through --kubeconfig: with no state directory can-submit calls no job another stack's (#856), so a SAFE through it never read foreign; every
//     can-submit of the row runs with --state-dir, and one without it fails the row;
//   - can-submit's exit code alone: an exit of 1 for another reason, or of 0 with an unmatched job hidden, would pass; the row reads its report, the
//     verdict, the reasons naming the run's job, the unmatched and the foreign lists.

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventcount"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// SanoOperatorCommandsName is the row's name.
const SanoOperatorCommandsName = "alpha-sano-operator-commands"

const (
	// OperatorCommandTimeout bounds one hpcburst command of the row. check sends its few requests to the serving Instance, each cut at the plan's
	// maxRequestDuration (5 minutes), and its 26 Dec hand run took under two minutes; can-submit and end read the API and the queue.
	OperatorCommandTimeout = 10 * time.Minute
	// OperatorCheckTimeout is the --timeout the row gives hpcburst check (its run's deadline; HBEP-10, Operator checks, a rider of 29 Dec 2026), under
	// OperatorCommandTimeout: a check that runs long ends with its own UNKNOWN (exit 3) naming the deadline, rather than killed at the row's bound with no verdict.
	OperatorCheckTimeout = 9 * time.Minute
	// OperatorPasses is how many lifecycle passes the edited end time must stand for, creating nothing.
	OperatorPasses = 10
	// OperatorPassesWait bounds the wait for them: the lifecycle controller passes a deployment at least every 30 seconds (its maxRequeue), so ten
	// passes take five minutes at most; the wait is twice that.
	OperatorPassesWait = 10 * time.Minute
	// OperatorEditAhead is how far past the cluster's clock the edited end time is set: past every wait of the rest of the run, so it stays ahead,
	// an end time that alone would let the deployment serve, which is what EndTimeIgnored is raised for.
	OperatorEditAhead = 3 * time.Hour
)

// SanoOperatorCommandsRow is the row: one job of one A100 on Sano's gpu partition, the Nanbeige example (on which check passed in #834's hand run of 26
// Dec) at the rows' max-model-len of 32768 (it is no model row, so it does not keep the example's own: Row.KeepMaxModelLen), warm from the Provider's
// staging, posted to #834. The lease is the shortest the profile's clock allows (MinLease): the run ends the deployment itself, well before it.
//
// It releases its Allocation when idle after the rows' idle limit (Row.ReleaseWhenIdle, Timing.IdleLimit, 2 minutes), not the example's 30 minutes:
// end --now keeps the deployment, unlike the rows that end by deleting it, so its drained Allocation, and the job, stay until that limit has passed
// (retention's ReleaseWhenIdle, which the end time does not shorten), and can-submit is SAFE only once the job is gone.
func SanoOperatorCommandsRow() Row {
	return Row{Name: SanoOperatorCommandsName, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: MinLease(), Budget: 202 * time.Minute, MostJobs: 1,
		PostsTo: "#834", Deployment: SanoNanbeigeDeployment, ProviderStaging: true, ReleaseWhenIdle: true}
}

// IsSanoOperatorCommands says whether a row is the operator-commands row.
func IsSanoOperatorCommands(name string) bool { return name == SanoOperatorCommandsName }

// OpCommand is one hpcburst command the row ran: its arguments, its exit code, and what its --json report said. Args name paths and the
// deployment, never a key: the client key is passed as a file. Reasons and the job names stay in the record, which is not posted.
type OpCommand struct {
	Args []string `json:"args"`
	// Ran is false when the command could not be started or its report not read; Err says why.
	Ran     bool     `json:"ran"`
	Exit    int      `json:"exit"`
	Verdict string   `json:"verdict,omitempty"`
	Reasons []string `json:"reasons,omitempty"`
	// Unmatched and Foreign are can-submit's: the tag-shaped live jobs it could not call another stack's, and those it did.
	Unmatched []string     `json:"unmatched,omitempty"`
	Foreign   []ForeignJob `json:"foreign,omitempty"`
	Err       string       `json:"err,omitempty"`
}

// ForeignJob is one job can-submit listed as another stack's: its name and the start of its Provider's name.
type ForeignJob struct {
	Name           string `json:"name"`
	ProviderPrefix string `json:"providerPrefix"`
}

// QueueJob is one tag-shaped job of the login's queue that is not the run's own, as the row's batch client read it: its name and the scheduler's state.
type QueueJob struct {
	Name  string `json:"name"`
	State string `json:"state"`
}

// EditObs is step 5: the later end time on the ended deployment and what stood across the passes after it.
type EditObs struct {
	Applied bool      `json:"applied"`
	To      time.Time `json:"to"`
	// Generation is the deployment's metadata.generation after the edit; Passes counts the distinct status.lastReconcileTime readings at it (each
	// lifecycle pass writes one, a second apart at least), so a pass is never counted twice and never one of before the edit.
	Generation int64 `json:"generation"`
	Passes     int   `json:"passes"`
	// FirstPass and LastPass are the first and the last of the counted passes' times, for the measured spacing the text posts.
	FirstPass time.Time `json:"firstPass"`
	LastPass  time.Time `json:"lastPass"`
	// What existed before the edit and after the passes: the run's Allocations and Instances by UID, and the run's job tags in the queue.
	AllocsBefore []string `json:"allocsBefore"`
	AllocsAfter  []string `json:"allocsAfter"`
	InstsBefore  []string `json:"instsBefore"`
	InstsAfter   []string `json:"instsAfter"`
	TagsBefore   []string `json:"tagsBefore"`
	TagsAfter    []string `json:"tagsAfter"`
	// EndedKept is status.ended still the record of step 3 after the passes.
	EndedKept bool `json:"endedKept"`
	// IgnoredBefore and Ignored are the deployment's EndTimeIgnored Event objects before the edit and after the passes: the first raise is written at
	// once, so the edit's raise shows as one more object.
	IgnoredBefore int `json:"ignoredBefore"`
	Ignored       int `json:"ignored"`
	// RaisedBefore and RaisedAfter are the controller's raised-events counter for EndTimeIgnored (hpcburst_events_raised_total, the lifecycle
	// controller's series of the reason, summed) before the edit and after the passes. It rises in the call that raises the event, before the
	// recorder's queue, which folds a repeat into an Event's series only minutes later, so the counter, not the Events, shows a second raise.
	// RaisedRead says both reads answered from one controller process (the same process_start_time_seconds).
	RaisedBefore float64 `json:"raisedBefore"`
	RaisedAfter  float64 `json:"raisedAfter"`
	RaisedRead   bool    `json:"raisedRead"`
}

// OperatorObs is what the row saw.
type OperatorObs struct {
	Deployment DeploymentSpec `json:"deployment"`
	Tags       []string       `json:"tags"`
	// Provider is the run's Provider's name, which the other stack's job names must not fit.
	Provider string    `json:"provider"`
	ReadyAt  time.Time `json:"readyAt"`
	Check    OpCommand `json:"check"`
	Serving  OpCommand `json:"serving"`
	End      OpCommand `json:"end"`
	// EndedAt is status.ended's time, zero when no end was recorded; JobGoneAfter is how long after the end command the run's job was seen gone,
	// and JobGone whether it was.
	EndedAt      time.Time     `json:"endedAt"`
	JobGone      bool          `json:"jobGone"`
	JobGoneAfter time.Duration `json:"jobGoneAfter"`
	// QueueBefore and QueueAfter are the login's tag-shaped jobs that are not the run's, read just before and just after AfterEnd; QueueRead says
	// both reads answered (a read that failed is never taken for an empty queue).
	QueueBefore []QueueJob `json:"queueBefore"`
	QueueAfter  []QueueJob `json:"queueAfter"`
	QueueRead   bool       `json:"queueRead"`
	AfterEnd    OpCommand  `json:"afterEnd"`
	Edit        EditObs    `json:"edit"`
	AfterEdit   OpCommand  `json:"afterEdit"`
}

// VerifyOperatorCommands judges the row: the deployment, the ledger and the one Allocation as every row's are, and each step.
func VerifyOperatorCommands(row Row, o OperatorObs, jobs []provider.Job) []string {
	var f []string
	f = append(f, deploymentChecks(row, o.Deployment)...)
	lf, _ := ledgerChecks(row, o.Tags, jobs)
	f = append(f, lf...)
	f = append(f, tagCountChecks(row, o.Tags, "the row makes exactly one Allocation")...)
	if o.ReadyAt.IsZero() {
		f = append(f, "the Instance was not seen ready")
	}
	if !o.Check.Ran {
		f = append(f, "hpcburst check did not run: "+o.Check.Err)
	} else if o.Check.Exit != 0 || o.Check.Verdict != "pass" {
		f = append(f, fmt.Sprintf("hpcburst check gave %s, exit %d; want PASS, exit 0", verdictWord(o.Check), o.Check.Exit))
	}
	if !checkTimeoutUnder(o.Check.Args, OperatorCommandTimeout) {
		f = append(f, fmt.Sprintf("hpcburst check was given no --timeout under the row's bound of %s, so a long check would be killed with no verdict", OperatorCommandTimeout))
	}
	f = append(f, canSubmitChecks("while serving", o.Serving, 1, "unsafe")...)
	if o.Serving.Ran && o.Serving.Verdict == "unsafe" && !namesOneOf(o.Serving.Reasons, o.Tags) {
		f = append(f, "while serving, can-submit's reasons do not name the run's own job: an UNSAFE for another reason proves nothing")
	}
	if !o.End.Ran {
		f = append(f, "hpcburst end --now did not run: "+o.End.Err)
	} else if o.End.Exit != 0 {
		f = append(f, fmt.Sprintf("hpcburst end --now exited %d, want 0", o.End.Exit))
	}
	if o.EndedAt.IsZero() {
		f = append(f, "status.ended was not recorded after hpcburst end --now")
	}
	if !o.JobGone {
		f = append(f, "the run's job was not seen gone after the end: a recorded end alone proves nothing")
	}
	f = append(f, canSubmitChecks("after the end", o.AfterEnd, 0, "safe")...)
	f = append(f, foreignChecks(o)...)
	f = append(f, editChecks(o.Edit)...)
	f = append(f, canSubmitChecks("after the endTime edit", o.AfterEdit, 0, "safe")...)
	return dedupe(f)
}

// operatorCheckArgs are the arguments the row runs hpcburst check with: the deployment, the stack's kubeconfig, the front's client address, the key's file, its
// deadline (OperatorCheckTimeout) and --json, and the namespace's flags.
func operatorCheckArgs(md, kubeconfig, front, keyFile string, ns []string) []string {
	return append([]string{"check", md, "--kubeconfig", kubeconfig, "--front", front, "--key-file", keyFile, "--timeout", OperatorCheckTimeout.String(), "--json"}, ns...)
}

// checkTimeoutUnder says the check's arguments give it a --timeout under bound: so the command ends with its own verdict before the row's bound kills it.
func checkTimeoutUnder(args []string, bound time.Duration) bool {
	for i, a := range args {
		if a == "--timeout" && i+1 < len(args) {
			d, err := time.ParseDuration(args[i+1])
			return err == nil && d > 0 && d < bound
		}
	}
	return false
}

// canSubmitChecks judges one can-submit: run with --state-dir and not --kubeconfig (#856: through --kubeconfig it calls no job another stack's), the
// exit code and the verdict both as wanted, and, when SAFE is wanted, no tag-shaped job left unmatched.
func canSubmitChecks(when string, c OpCommand, exit int, verdict string) []string {
	var f []string
	if !hasArg(c.Args, "--state-dir") || hasArg(c.Args, "--kubeconfig") {
		f = append(f, when+", can-submit ran without --state-dir or with --kubeconfig: through --kubeconfig it calls no job another stack's (#856), so its SAFE proves nothing")
	}
	if !c.Ran {
		return append(f, when+", can-submit did not run: "+c.Err)
	}
	if c.Exit != exit || c.Verdict != verdict {
		f = append(f, fmt.Sprintf("%s, can-submit gave %s, exit %d; want %s, exit %d", when, verdictWord(c), c.Exit, strings.ToUpper(verdict), exit))
	}
	if verdict == "safe" && len(c.Unmatched) > 0 {
		f = append(f, fmt.Sprintf("%s, can-submit left %d tag-shaped job(s) unmatched", when, len(c.Unmatched)))
	}
	return f
}

// foreignChecks judges step 4's foreign list against the two reads of the queue around it: every job it lists was seen by one read or the other (a job
// may start or end between them), every job running in both reads is listed, none is the run's own, and the run's Provider shares no prefix with any
// other stack's (the row's premise: their names cannot fit it).
func foreignChecks(o OperatorObs) []string {
	if !o.QueueRead {
		return []string{"the queue could not be read around the after-end can-submit, so its foreign list cannot be judged"}
	}
	var f []string
	seen, both := map[string]bool{}, map[string]bool{}
	running := map[string]bool{}
	for _, j := range o.QueueBefore {
		seen[j.Name] = true
		if j.State == "RUNNING" {
			running[j.Name] = true
		}
	}
	for _, j := range o.QueueAfter {
		seen[j.Name] = true
		if j.State == "RUNNING" && running[j.Name] {
			both[j.Name] = true
		}
	}
	listed := map[string]bool{}
	for _, j := range o.AfterEnd.Foreign {
		listed[j.Name] = true
		switch {
		case ownJob(j.Name, o.Tags):
			f = append(f, "can-submit listed the run's own job as another stack's")
		case !seen[j.Name]:
			f = append(f, "can-submit listed a job as another stack's that neither read of the queue saw")
		}
		// A job the stack marker names as another stack's has no provider prefix (can-submit lists it by the marker, whatever its name), and the
		// marker alone rules it out as the run's own: only a job identified by its name can share a prefix with the run's Provider.
		if o.Provider != "" && j.ProviderPrefix != "" && (strings.HasPrefix(j.ProviderPrefix, o.Provider) || strings.HasPrefix(o.Provider, j.ProviderPrefix)) {
			f = append(f, fmt.Sprintf("the run's Provider %s shares a prefix with another stack's (%s…): the row needs a name the other stack's jobs cannot fit", o.Provider, j.ProviderPrefix))
		}
	}
	for name := range both {
		if !listed[name] {
			f = append(f, "a job of another stack, running in both reads of the queue, is missing from can-submit's foreign list")
			break
		}
	}
	return f
}

// editChecks judges step 5.
func editChecks(e EditObs) []string {
	if !e.Applied {
		return []string{"the later endTime was not applied to the ended deployment"}
	}
	var f []string
	if e.Passes < OperatorPasses {
		f = append(f, fmt.Sprintf("%d lifecycle passes were seen after the endTime edit, want %d", e.Passes, OperatorPasses))
	}
	if added(e.AllocsBefore, e.AllocsAfter) {
		f = append(f, "an Allocation was created after the endTime edit on the ended deployment")
	}
	if added(e.InstsBefore, e.InstsAfter) {
		f = append(f, "an Instance was created after the endTime edit on the ended deployment")
	}
	if added(e.TagsBefore, e.TagsAfter) {
		f = append(f, "a job of the run was submitted after the endTime edit on the ended deployment")
	}
	if !e.EndedKept {
		f = append(f, "status.ended was not kept after the endTime edit")
	}
	switch {
	case !e.RaisedRead:
		f = append(f, "the controller's raised-events counter could not be read before and after the passes, so how many EndTimeIgnored were raised is unknown")
	case e.RaisedAfter < e.RaisedBefore:
		f = append(f, fmt.Sprintf("the controller's raised-events counter fell from %g to %g between the reads: it was reset, so how many EndTimeIgnored were raised is unknown", e.RaisedBefore, e.RaisedAfter))
	case e.RaisedAfter-e.RaisedBefore != 1:
		f = append(f, fmt.Sprintf("%g EndTimeIgnored raised after the endTime edit (the controller's raised-events counter), want exactly one", e.RaisedAfter-e.RaisedBefore))
	}
	if e.Ignored-e.IgnoredBefore != 1 {
		f = append(f, fmt.Sprintf("%d EndTimeIgnored Event object(s) after the endTime edit, want exactly one", e.Ignored-e.IgnoredBefore))
	}
	return f
}

// operatorCommandsPost is the row's text to post. Other stacks' jobs are not named, counted or given a Provider prefix (foreignWords): the private
// record keeps those.
func operatorCommandsPost(row Row, o OperatorObs, failures []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s\n", verdictLine(row, failures), deploymentLine(o.Deployment))
	fmt.Fprintf(&b, "- hpcburst check: %s, exit %d\n", verdictWord(o.Check), o.Check.Exit)
	fmt.Fprintf(&b, "- can-submit while serving: %s, exit %d; its reasons name the run's own job: %s\n", verdictWord(o.Serving), o.Serving.Exit,
		yesNo(o.Serving.Ran && namesOneOf(o.Serving.Reasons, o.Tags)))
	gone := "no"
	if o.JobGone {
		gone = fmt.Sprintf("yes, %s after the end command", o.JobGoneAfter.Round(time.Second))
	}
	fmt.Fprintf(&b, "- hpcburst end --now: exit %d; the end recorded: %s; the run's job gone: %s\n", o.End.Exit, yesNo(!o.EndedAt.IsZero()), gone)
	fmt.Fprintf(&b, "- can-submit after the end: %s, exit %d; %s\n", verdictWord(o.AfterEnd), o.AfterEnd.Exit, foreignWords(o))
	e := o.Edit
	if e.Applied {
		fmt.Fprintf(&b, "- spec.endTime moved to %s past the cluster's clock, a time ahead, which alone would let the deployment serve: %d lifecycle passes%s; "+
			"Allocations, Instances and jobs created: %s; EndTimeIgnored raised: %g; the end kept: %s; can-submit: %s, exit %d\n", OperatorEditAhead, e.Passes,
			passSpacing(e), createdWords(e), e.RaisedAfter-e.RaisedBefore, yesNo(e.EndedKept), verdictWord(o.AfterEdit), o.AfterEdit.Exit)
	} else {
		b.WriteString("- spec.endTime was not moved: the edit was not applied\n")
	}
	return b.String()
}

// foreignWords says whether another stack's jobs were there and listed, in the science agent's words (28 Dec 2026, on #878): no count and no Provider
// prefix, which the private record keeps. With none listed it says none were present, or, when a read of the queue saw another stack's job that
// can-submit did not list (a failure of its own, foreignChecks), that they were present and not listed: never "none" when the queue showed one.
func foreignWords(o OperatorObs) string {
	if len(o.AfterEnd.Foreign) > 0 {
		return "another stack's job(s) were present and listed under foreign: yes"
	}
	if len(o.QueueBefore) > 0 || len(o.QueueAfter) > 0 {
		return "another stack's job(s) were present and listed under foreign: no"
	}
	return "none were present at run time"
}

// passSpacing is the measured span of the counted passes and their mean spacing, from their own times.
func passSpacing(e EditObs) string {
	if e.Passes < 2 || e.FirstPass.IsZero() || !e.LastPass.After(e.FirstPass) {
		return ""
	}
	span := e.LastPass.Sub(e.FirstPass)
	return fmt.Sprintf(" over %s, %s apart on average", span.Round(time.Second), (span / time.Duration(e.Passes-1)).Round(time.Second))
}

// createdWords is "none", or what was created after the edit.
func createdWords(e EditObs) string {
	var parts []string
	if added(e.AllocsBefore, e.AllocsAfter) {
		parts = append(parts, "an Allocation")
	}
	if added(e.InstsBefore, e.InstsAfter) {
		parts = append(parts, "an Instance")
	}
	if added(e.TagsBefore, e.TagsAfter) {
		parts = append(parts, "a job")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ", ")
}

// verdictWord is a command's verdict as its text output writes it, or why there is none.
func verdictWord(c OpCommand) string {
	switch {
	case !c.Ran:
		return "not run"
	case c.Verdict == "":
		return "no verdict"
	}
	return strings.ToUpper(c.Verdict)
}

func hasArg(args []string, flag string) bool {
	for _, a := range args {
		if a == flag || strings.HasPrefix(a, flag+"=") {
			return true
		}
	}
	return false
}

// namesOneOf says whether a reason names one of the run's job tags.
func namesOneOf(reasons, tags []string) bool {
	for _, r := range reasons {
		for _, t := range tags {
			if t != "" && strings.Contains(r, t) {
				return true
			}
		}
	}
	return false
}

func ownJob(name string, tags []string) bool {
	for _, t := range tags {
		if name == t {
			return true
		}
	}
	return false
}

// added says whether after holds an element before does not.
func added(before, after []string) bool {
	had := map[string]bool{}
	for _, s := range before {
		had[s] = true
	}
	for _, s := range after {
		if !had[s] {
			return true
		}
	}
	return false
}

// RaisedOf reads a controller's /metrics body for the raised-events counter (eventcount.Name): the sum of its series of one controller and one
// reason, whatever their action and type, and the process's start time (eventcount.ProcessStartName), which tells two reads of one process from a
// restart's. It holds a read to eventcount's own conditions (absence.go): the controller serves, with every collector-success gauge of serving
// present (a copy that does not lead, or lags its Lease, answers 200 with the same start time and no hpcburst_* series at all), and the reason's
// series is there (a serving controller makes each of its reasons' series at 0, so a missing one is no 0). Otherwise it is an error, never a count.
func RaisedOf(body []byte, controller, reason string, serving []string) (count, start float64, err error) {
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		return 0, 0, fmt.Errorf("parse the /metrics body: %w", err)
	}
	f := fams[eventcount.ProcessStartName]
	if f == nil || len(f.GetMetric()) != 1 || f.GetMetric()[0].GetGauge() == nil {
		return 0, 0, errors.New("the /metrics body has no process start time")
	}
	start = f.GetMetric()[0].GetGauge().GetValue()
	have := map[string]bool{}
	if f := fams[eventcount.CollectorSuccessName]; f != nil {
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "collector" {
					have[l.GetValue()] = true
				}
			}
		}
	}
	for _, c := range serving {
		if !have[c] {
			return 0, 0, fmt.Errorf("the controller does not serve: no %s for the collector %q", eventcount.CollectorSuccessName, c)
		}
	}
	found := false
	if f := fams[eventcount.Name]; f != nil {
		for _, m := range f.GetMetric() {
			var c, r string
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case eventcount.LabelController:
					c = l.GetValue()
				case eventcount.LabelReason:
					r = l.GetValue()
				}
			}
			if c == controller && r == reason && m.GetCounter() != nil {
				count += m.GetCounter().GetValue()
				found = true
			}
		}
	}
	if !found {
		return 0, 0, fmt.Errorf("the series of %s for the controller %q is missing: a serving controller makes it at 0", reason, controller)
	}
	return count, start, nil
}
