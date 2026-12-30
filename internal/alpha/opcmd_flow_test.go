package alpha

// The operator-commands row's live steps (opcmd.go). They observe and judge nothing: each command's arguments, exit code and --json report, the run's
// objects, the queue and the deployment's events go into OperatorObs, which VerifyOperatorCommands judges. Every wait is on state; none is a fixed sleep.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventcount"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// opTagShaped is the shape of a job tag, as hpcburst can-submit reads it: hb-, 1 to 40 characters of an Allocation name, '-', 12 hex digits.
var opTagShaped = regexp.MustCompile(`^hb-[a-z0-9.-]{1,40}-[0-9a-f]{12}$`)

// opFinal are the base states of a job that has ended, as can-submit reads them: such a job is not live unless it is still completing.
var opFinal = map[string]bool{"COMPLETED": true, "CANCELLED": true, "FAILED": true, "TIMEOUT": true, "NODE_FAIL": true, "PREEMPTED": true,
	"OUT_OF_MEMORY": true, "BOOT_FAIL": true, "DEADLINE": true}

func (r *liveRun) OperatorCommands(ctx context.Context, p Plan) (OperatorObs, error) {
	r.start(p)
	in, err := r.firstReady(p)
	if err != nil {
		return OperatorObs{}, err
	}
	o := OperatorObs{Provider: r.w.provider, Deployment: r.observedDeployment()}
	if in.Status.ReadyTime != nil {
		o.ReadyAt = in.Status.ReadyTime.Time
	}
	ns := r.opNamespace()
	kube := filepath.Join(r.h.State, "kubeconfig")
	o.Check = r.opRun(ctx, operatorCheckArgs(r.w.md.Name, kube, "http://"+r.h.Ports.ClientAddr, r.opKeyFile(), ns))
	o.Serving = r.canSubmit(ctx)
	endCmd := time.Now()
	o.End = r.opRun(ctx, append([]string{"end", r.w.md.Name, "--now", "--kubeconfig", kube}, ns...))
	// On state: the end recorded, then nothing of the run that can-submit reads as live (no live Instance or Allocation, and the job gone from the
	// queue or ended). can-submit then runs once: polling it until SAFE would retry the assertion.
	r.waitFor(stack.WaitDeadline, "the deployment's end recorded", func() bool {
		at, ok := r.opEnded()
		o.EndedAt = at
		return ok
	})
	// The drain, then the idle limit after which retention releases the emptied Allocation (the row's ReleaseWhenIdle), then the job's end.
	r.waitState(r.dw+r.tm.IdleLimit+EndMargin, "nothing of the run live after the end", r.opRunGone)
	o.JobGone, o.JobGoneAfter = true, time.Since(endCmd)
	before, berr := r.opQueue(false)
	o.AfterEnd = r.canSubmit(ctx)
	after, aerr := r.opQueue(false)
	o.QueueBefore, o.QueueAfter, o.QueueRead = before, after, berr == nil && aerr == nil
	o.Edit = r.opEditEndTime(ctx)
	o.AfterEdit = r.canSubmit(ctx)
	if o.Tags, err = r.runTags(); err != nil {
		return OperatorObs{}, err
	}
	return o, nil
}

// opNamespace is the -n flag for the run's deployment's namespace, none when it is the default.
func (r *liveRun) opNamespace() []string {
	if ns := r.w.md.Namespace; ns != "" {
		return []string{"-n", ns}
	}
	return nil
}

// opKeyFile writes the front's client key to a file of mode 600 in the test's own directory, for check's --key-file: a key is never an argument.
func (r *liveRun) opKeyFile() string {
	path := filepath.Join(r.t.TempDir(), "client.key")
	if err := os.WriteFile(path, []byte(r.h.ClientKey+"\n"), 0o600); err != nil {
		r.t.Fatalf("the client key's file for check: %v", err)
	}
	return path
}

// canSubmit runs hpcburst can-submit as the row must: against the state directory, so that it reads the stack's restore record and can call a job
// another stack's (#856), and with its report.
func (r *liveRun) canSubmit(ctx context.Context) OpCommand {
	return r.opRun(ctx, []string{"can-submit", "--state-dir", r.h.State, "--json"})
}

// opRun runs one hpcburst command with the stack's environment and returns its arguments, its exit code, and what its --json report said. A command
// that did not run to an exit, or whose report does not parse, says so in Err in fixed words, which reach the text to post; the error itself, which
// can name a path, and the command's stderr go to the private log. Its bound is OperatorCommandTimeout within the run's context and the test's own
// deadline (stack.BoundedDeadline), so a command that hangs cannot outlive the run's Close.
func (r *liveRun) opRun(ctx context.Context, args []string) OpCommand {
	c := OpCommand{Args: args}
	deadline, _ := stack.BoundedDeadline(r.t, OperatorCommandTimeout)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.h.B.HPCBurst, args...)
	cmd.Env = r.h.Env
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee) && ee.ExitCode() >= 0:
		c.Exit = ee.ExitCode()
	default:
		r.t.Logf("hpcburst %s did not run to an exit: %v", args[0], err)
		c.Err = "it did not run to an exit"
		return c
	}
	c.Ran = true
	if s := strings.TrimSpace(errb.String()); s != "" {
		r.t.Logf("hpcburst %s: stderr: %.2000s", args[0], s)
	}
	if !hasArg(args, "--json") {
		return c
	}
	var doc struct {
		Check *struct {
			Verdict string   `json:"verdict"`
			Reasons []string `json:"reasons"`
		} `json:"check"`
		CanSubmit *struct {
			Verdict string `json:"verdict"`
			Reasons []struct {
				Text string `json:"text"`
			} `json:"reasons"`
			Providers []struct {
				Unmatched []struct {
					Name string `json:"name"`
				} `json:"unmatched"`
				Foreign []ForeignJob `json:"foreign"`
			} `json:"providers"`
		} `json:"canSubmit"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		r.t.Logf("hpcburst %s: its report did not parse: %v", args[0], err)
		c.Err = "its report did not parse"
		return c
	}
	switch {
	case doc.Check != nil:
		c.Verdict, c.Reasons = doc.Check.Verdict, doc.Check.Reasons
	case doc.CanSubmit != nil:
		c.Verdict = doc.CanSubmit.Verdict
		for _, rs := range doc.CanSubmit.Reasons {
			c.Reasons = append(c.Reasons, rs.Text)
		}
		for _, p := range doc.CanSubmit.Providers {
			for _, u := range p.Unmatched {
				c.Unmatched = append(c.Unmatched, u.Name)
			}
			c.Foreign = append(c.Foreign, p.Foreign...)
		}
	default:
		c.Err = "its report holds neither check nor canSubmit"
	}
	return c
}

// opDeployment reads the run's deployment.
func (r *liveRun) opDeployment() (v1alpha1.ModelDeployment, error) {
	var md v1alpha1.ModelDeployment
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	err := r.c.Get(ctx, client.ObjectKey{Name: r.w.md.Name, Namespace: r.w.md.Namespace}, &md)
	return md, err
}

// opEnded is status.ended's time, and whether one is recorded.
func (r *liveRun) opEnded() (time.Time, bool) {
	md, err := r.opDeployment()
	if err != nil || md.Status.Ended == nil {
		return time.Time{}, false
	}
	return md.Status.Ended.Time.Time, true
}

// opRunGone is the wait's condition: no live Instance or Allocation of the run, and none of the run's jobs live in the queue, as can-submit reads them.
func (r *liveRun) opRunGone() (bool, string) {
	allocs, insts, err := r.runObjects()
	if err != nil {
		return false, "the run's objects could not be read"
	}
	for _, a := range allocs {
		switch a.Status.AtProvider.Phase {
		case v1alpha1.AllocationEnded, v1alpha1.AllocationFailed, v1alpha1.AllocationLost, v1alpha1.AllocationRefused:
		default:
			return false, "Allocation " + a.Name + " is " + string(a.Status.AtProvider.Phase)
		}
	}
	for _, in := range insts {
		if in.Status.Phase != v1alpha1.InstanceEnded {
			return false, "Instance " + in.Name + " is " + string(in.Status.Phase)
		}
	}
	own, err := r.opQueue(true)
	switch {
	case err != nil:
		return false, "the queue could not be read"
	case len(own) > 0:
		return false, "a job of the run is live in the queue (" + own[0].State + ")"
	}
	return true, "nothing of the run is live"
}

// opQueue reads the login's queue through the run's batch client: its own live jobs (own), or the tag-shaped jobs that are not the run's, of any
// state. A read that fails returns its error, logged, and is never taken for an empty queue.
func (r *liveRun) opQueue(own bool) ([]QueueJob, error) {
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	states, err := r.batch.QueueStates(ctx)
	if err != nil {
		r.t.Logf("the queue could not be read: %v", err)
		return nil, err
	}
	var out []QueueJob
	for _, s := range states {
		if !opTagShaped.MatchString(s.Name) || strings.HasPrefix(s.Name, r.prefix) != own {
			continue
		}
		state := ""
		if len(s.State) > 0 {
			state = s.State[0]
		}
		if own {
			completing := false
			for _, f := range s.State[min(1, len(s.State)):] {
				completing = completing || f == "COMPLETING"
			}
			if opFinal[state] && !completing {
				continue
			}
		}
		out = append(out, QueueJob{Name: s.Name, State: state})
	}
	return out, nil
}

// opEditEndTime is step 5: spec.endTime set OperatorEditAhead past the cluster's clock on the ended deployment, then OperatorPasses lifecycle passes
// at the edited generation, counted by their distinct status.lastReconcileTime, and what exists before and after.
func (r *liveRun) opEditEndTime(ctx context.Context) EditObs {
	var e EditObs
	before, err := r.opDeployment()
	if err != nil || before.Status.Ended == nil {
		r.t.Logf("the ended deployment could not be read before the edit: %v", err)
		return e
	}
	e.AllocsBefore, e.InstsBefore = r.opSeen()
	e.TagsBefore = queueNames(r.opAllTags())
	e.IgnoredBefore = r.opIgnored()
	raisedBefore, startBefore, rerr := r.opRaised()
	cctx, cancel := stack.CallCtx(r.t)
	now, err := r.clusterNow(cctx)
	cancel()
	if err != nil {
		r.t.Logf("the cluster's clock before the edit: %v", err)
		return e
	}
	to, err := r.endAt(now.Add(OperatorEditAhead))
	if err != nil {
		r.t.Logf("the later endTime: %v", err)
		return e
	}
	e.Applied, e.To = true, to
	md, err := r.opDeployment()
	if err != nil {
		r.t.Fatalf("the deployment after the edit: %v", err)
	}
	e.Generation = md.Generation
	seen := map[time.Time]bool{}
	r.waitFor(OperatorPassesWait, "ten lifecycle passes after the endTime edit", func() bool {
		if md, err := r.opDeployment(); err == nil && md.Status.ObservedGeneration == e.Generation && md.Status.LastReconcileTime != nil {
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
	// What was created is read from the watch, which records every version it saw, after it has caught up: an Allocation or Instance created and
	// gone between two reads still shows; a point-in-time list would miss it. The queue's tags (any state) are read beside it.
	if err := r.syncWatch(ctx, stack.KindAllocations|stack.KindInstances, "the run's objects after the endTime edit"); err != nil {
		r.t.Fatalf("the watch could not catch up after the endTime edit: %v", err)
	}
	e.AllocsAfter, e.InstsAfter = r.opSeen()
	e.TagsAfter = queueNames(r.opAllTags())
	if after, err := r.opDeployment(); err == nil && after.Status.Ended != nil {
		e.EndedKept = after.Status.Ended.Time.Equal(&before.Status.Ended.Time) && after.Status.Ended.Reason == before.Status.Ended.Reason
	}
	e.Ignored = r.opIgnored()
	raisedAfter, startAfter, aerr := r.opRaised()
	e.RaisedBefore, e.RaisedAfter = raisedBefore, raisedAfter
	e.RaisedRead = rerr == nil && aerr == nil && startBefore == startAfter
	return e
}

// opRaised reads the controller's /metrics for the lifecycle controller's EndTimeIgnored raises and its process's start time (lifecycleRaised).
func (r *liveRun) opRaised() (count, start float64, err error) {
	return r.lifecycleRaised(v1alpha1.ReasonEndTimeIgnored)
}

// lifecycleRaised reads the controller's /metrics (127.0.0.1, its block's metrics port) for the lifecycle controller's raises of one reason and
// its process's start time (RaisedOf).
func (r *liveRun) lifecycleRaised(reason string) (count, start float64, err error) {
	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", r.h.Ports.Base+agentapi.ControllerMetricsPortOffset)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(url)
	if err != nil {
		r.t.Logf("the controller's metrics could not be read: %v", err)
		return 0, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("status %d", resp.StatusCode)
	}
	if err != nil {
		r.t.Logf("the controller's metrics could not be read: %v", err)
		return 0, 0, err
	}
	return RaisedOf(body, eventcount.ControllerLifecycle, reason, eventcount.LifecycleCollectors)
}

// opSeen are the UIDs of the run's Allocations and Instances, sorted: what the API lists now and everything the watch has seen of them.
func (r *liveRun) opSeen() (allocs, insts []string) {
	al, il, err := r.runObjects()
	if err != nil {
		r.t.Fatalf("the run's objects: %v", err)
	}
	a, in := map[string]bool{}, map[string]bool{}
	for _, x := range al {
		a[string(x.UID)] = true
	}
	for _, x := range r.watch.Allocations() {
		a[string(x.UID)] = true
	}
	for _, x := range il {
		in[string(x.UID)] = true
	}
	for _, u := range r.watch.UIDs() {
		in[string(u)] = true
	}
	for u := range a {
		allocs = append(allocs, u)
	}
	for u := range in {
		insts = append(insts, u)
	}
	sort.Strings(allocs)
	sort.Strings(insts)
	return allocs, insts
}

// opAllTags are the run's job tags in the queue, of any state: a job the run submitted after the edit shows here even if it has already ended.
func (r *liveRun) opAllTags() []QueueJob {
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	states, err := r.batch.QueueStates(ctx)
	if err != nil {
		r.t.Fatalf("the queue: %v", err)
	}
	var out []QueueJob
	for _, s := range states {
		if strings.HasPrefix(s.Name, r.prefix) {
			out = append(out, QueueJob{Name: s.Name})
		}
	}
	return out
}

// queueNames are the names of the jobs of both lists, sorted, each once.
func queueNames(lists ...[]QueueJob) []string {
	seen := map[string]bool{}
	var out []string
	for _, l := range lists {
		for _, j := range l {
			if !seen[j.Name] {
				seen[j.Name] = true
				out = append(out, j.Name)
			}
		}
	}
	sort.Strings(out)
	return out
}

// opIgnored counts the deployment's EndTimeIgnored Event objects (deploymentEvents).
func (r *liveRun) opIgnored() (objects int) { return r.deploymentEvents(v1alpha1.ReasonEndTimeIgnored) }

// deploymentEvents counts the run's deployment's Event objects of one reason (events.k8s.io, as the lifecycle's recorder writes them, read as the
// other rows read their events: stack.Events). A repeat is folded into one object's series only minutes later, so the count of raises is the
// counter's (lifecycleRaised).
func (r *liveRun) deploymentEvents(reason string) (objects int) {
	for _, ev := range stack.Events(r.t, r.c) {
		if ev.Reason == reason && ev.Regarding.Kind == "ModelDeployment" && ev.Regarding.Name == r.w.md.Name &&
			ev.Regarding.Namespace == r.w.md.Namespace {
			objects++
		}
	}
	return objects
}
