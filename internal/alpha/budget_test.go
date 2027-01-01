package alpha

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
)

// Each stack row's worst case, added up by hand from the review of PR 284 (B5), not by the code it checks: a no-overlap
// row at a wait of 2 h is 120 for the predecessor to start, 106 for its lease, 120 for the successor to start (346, the
// figure in the review), 60 and 5 for it to become ready, 1 for the guard's last looks and 12 to close (7 for the run's Allocations,
// deleted after the verdict, to go before the stack stops, Helios's and Athena's AllocationsGoneWait, then 5 for its stop and the cancel; Sano's
// rows close in 6 + 5), and before all of it
// 11 for the stack to start: 5 for hpcburst up, then 3 each for the controller and the Provider to be ready, and a minute for each of the
// watch's catch-ups on its path: 2 on the handover and on no-overlap, 1 on a tunnel row (stack.CatchUpWorstCase). The tunnel rows'
// first wait stops a minute before the first end, the lease less the 15-minute drain window.
func TestEachStackRowsWorstCaseIsItsWaitsAddedUp(t *testing.T) {
	long, err := WithTunnelLease(rowOf("tunnel-hour-athena"), 240*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		row  Row
		// pending and want are in minutes, and wantRest the waits past its bounds, which count 1.25 times (MinTimeout).
		pending, want, wantDeadline, wantRest int
	}{
		{"handover, 30", rowOf("alpha-athena-handover"), 30, 11 + 30 + 91 + 5 + 15 + 5 + 1 + 2 + 7 + 5, 2*30 + 152, 11 + 5 + 5 + 1 + 2 + 7 + 5},
		{"handover, 2 h", rowOf("alpha-athena-handover"), 120, 11 + 120 + 91 + 5 + 15 + 5 + 1 + 2 + 7 + 5, 2*120 + 152, 11 + 5 + 5 + 1 + 2 + 7 + 5},
		{"no-overlap, 30", rowOf("alpha-helios-nooverlap"), 30, 11 + 30 + 106 + 30 + 60 + 5 + 1 + 2 + 7 + 5, 2*30 + 222, 11 + 60 + 5 + 1 + 2 + 7 + 5},
		{"no-overlap, 2 h", rowOf("alpha-helios-nooverlap"), 120, 11 + 120 + 106 + 120 + 60 + 5 + 1 + 2 + 7 + 5, 2*120 + 222, 11 + 60 + 5 + 1 + 2 + 7 + 5},
		{"the hour on Helios, 30", rowOf("tunnel-hour-helios"), 30, 11 + 30 + 122 + 15 + 5 + 1 + 7 + 5, 30 + 175, 11 + 5 + 1 + 7 + 5},
		{"the hour on Athena, 2 h", rowOf("tunnel-hour-athena"), 120, 11 + 120 + 122 + 15 + 5 + 1 + 7 + 5, 120 + 175, 11 + 5 + 1 + 7 + 5},
		{"the hour on Athena, its wait capped a minute before the first end", rowOf("tunnel-hour-athena"), 180, 11 + 121 + 122 + 15 + 5 + 1 + 7 + 5, 180 + 175, 11 + 5 + 1 + 7 + 5},
		{"the hour at the longest lease", long, 120, 11 + 120 + 225 + 15 + 5 + 1 + 7 + 5, 120 + 278, 11 + 5 + 1 + 7 + 5},
		// Row A on plgrid-now (issue #376): its start wait of 10 is its first clock whatever wait is asked, then its 48-minute
		// lease less the 7-minute drain window, 3 for the events read last, the drain window and 5 for the job to end once the
		// deployment goes, two catch-ups (the worker restart's and the deployment's end's) and 7 + 5 to close. There is no requeue
		// window (#503). Its run's deadline is its budget, 115, which holds the start wait.
		{"row A on plgrid-now, 30", rowOf("alpha-athena-now-serve"), 30, 11 + 10 + 41 + 3 + 7 + 5 + 2 + 7 + 5, 115, 11 + 3 + 5 + 2 + 7 + 5},
		{"row A on plgrid-now, 2 h asked", rowOf("alpha-athena-now-serve"), 120, 11 + 10 + 41 + 3 + 7 + 5 + 2 + 7 + 5, 115, 11 + 3 + 5 + 2 + 7 + 5},
		// The router row on plgrid-now (issue #521) is row A's without the events read last: the start wait of 10, the 48-minute lease less
		// the 7-minute drain window, the drain window and 5 for the job to end once the deployment goes, two catch-ups and 7 + 5 to close. Its
		// run's deadline is its budget, 115.
		{"the router row on plgrid-now, 30", rowOf("beta-athena-now-router"), 30, 11 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 2 + 7 + 5},
		{"the router row on plgrid-now, 2 h asked", rowOf("beta-athena-now-router"), 120, 11 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 2 + 7 + 5},
		// The keeper row on plgrid-now (issue #521) adds up as the router row does: its stream and the controller's restart are before the drain start.
		{"the keeper row on plgrid-now, 30", rowOf("beta-athena-now-keeper"), 30, 11 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 2 + 7 + 5},
		// The bulk row on plgrid-now (issue #521) adds up as the router row does: both phases are before the drain start.
		// The bulk row adds 5 for the staging of the shipped agent its test shim execs, before the deployment (StageAgentWait; issue #521, option (A)).
		{"the bulk row on plgrid-now, 30", rowOf("beta-athena-now-bulk"), 30, 11 + 5 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 5 + 2 + 7 + 5},
		{"the bulk row on plgrid-now, 2 h asked", rowOf("beta-athena-now-bulk"), 120, 11 + 5 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 5 + 2 + 7 + 5},
		{"the keeper row on plgrid-now, 2 h asked", rowOf("beta-athena-now-keeper"), 120, 11 + 10 + 41 + 7 + 5 + 2 + 7 + 5, 115, 11 + 5 + 2 + 7 + 5},
		// The router row on Helios (issue #566) is the router row's on the Helios clock: its wait in the queue, the 106-minute lease less
		// the 15-minute drain window, the drain window and 5 for the job to end once the deployment goes, two catch-ups and 7 + 5 to close. Its
		// run's deadline is its wait and its budget, 213.
		{"the router row on Helios, 30", rowOf("beta-helios-now-router"), 30, 11 + 30 + 91 + 15 + 5 + 2 + 7 + 5, 30 + 213, 11 + 5 + 2 + 7 + 5},
		// Asked to wait 2 h, its wait is capped a minute before the deployment's first end: 106 - 15 - 1 = 90.
		{"the router row on Helios, its wait capped a minute before the first end", rowOf("beta-helios-now-router"), 120, 11 + 90 + 91 + 15 + 5 + 2 + 7 + 5, 120 + 213, 11 + 5 + 2 + 7 + 5},
		// A model row on Sano (issue #735; sanomodel.go): the wait in the queue, the 106-minute lease (every request, the KV reads and the stream are before
		// the drain start, which it covers), the drain window and 5 for the job to end once the deployment goes, one catch-up and 6 + 5 to close. Its wait is
		// capped a minute before the deployment's first end, 106 - 15 - 1 = 90, when 2 h is asked. Its run's deadline is its wait and its budget, 150.
		{"a model row on Sano, 30", rowOf(SanoModelNanbeigeName), 30, 11 + 30 + 106 + 5 + 1 + 6 + 5, 30 + 150, 11 + 5 + 1 + 6 + 5},
		{"a model row on Sano, its wait capped a minute before the first end", rowOf(SanoModelInklingName), 120, 11 + 90 + 106 + 5 + 1 + 6 + 5, 120 + 150, 11 + 5 + 1 + 6 + 5},
		// The serving-window row on Sano (#834; servingwindow.go): the wait in the queue, the 106-minute lease (the chats and the window's end, recorded, are
		// before the drain start), then the 15-minute drain window, the 2-minute idle limit and 5 for the job to end, a can-submit of up to 10, the reopen's
		// ten passes in up to 10 and a can-submit of up to 10, two catch-ups and 6 + 5 to close. Its run's deadline is its wait and its budget, 205.
		{"the serving-window row on Sano, 30", rowOf(SanoServingWindowName), 30, 11 + 30 + 106 + 15 + 2 + 5 + 10 + 10 + 10 + 2 + 6 + 5, 30 + 205, 11 + 15 + 2 + 5 + 10 + 10 + 10 + 2 + 6 + 5},
		// The shared-GPU row on Sano (HBEP-259, phase 1; sharedgpu.go): the wait in the queue, the 106-minute lease (both members' flows, the kill and the
		// victim's return are before the drain start), then 5 for the job to end, three catch-ups and 6 + 5 to close. Its run's deadline is its wait and
		// its budget, 150.
		{"the shared-GPU row on Sano, 30", rowOf(SanoSharedGPUName), 30, 11 + 30 + 106 + 5 + 3 + 6 + 5, 30 + 150, 11 + 5 + 3 + 6 + 5},
		// Row B on plgrid-now (issue #376): its start wait of 10, the predecessor's 21-minute lease and 5 for its job to be seen
		// gone from the slot, 3 for the successor's Allocation and the successor's own start wait of 10, then 12 and 5 for it to
		// be ready, 1 for the guard's last looks, the 7-minute drain window and 5 for the jobs to end once the deployment goes,
		// two catch-ups and 7 + 5 to close. Its bounds are its two start waits and the lease, 41; its run's deadline is its
		// budget, 122.
		{"row B on plgrid-now, 30", rowOf("alpha-athena-now-nooverlap"), 30, 11 + 10 + 21 + 5 + 3 + 10 + 12 + 5 + 1 + 7 + 5 + 2 + 7 + 5, 122, 11 + 5 + 3 + 12 + 5 + 1 + 7 + 5 + 2 + 7 + 5},
		{"row B on plgrid-now, 2 h asked", rowOf("alpha-athena-now-nooverlap"), 120, 11 + 10 + 21 + 5 + 3 + 10 + 12 + 5 + 1 + 7 + 5 + 2 + 7 + 5, 122, 11 + 5 + 3 + 12 + 5 + 1 + 7 + 5 + 2 + 7 + 5},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := time.Duration(c.pending) * time.Minute
			if got, want := c.row.WorstCase(p), time.Duration(c.want)*time.Minute; got != want {
				t.Errorf("WorstCase = %s, want %s", got, want)
			}
			if got, want := c.row.RunDeadline(p), time.Duration(c.wantDeadline)*time.Minute; got != want {
				t.Errorf("RunDeadline = %s, want %s", got, want)
			}
			// The bounds count once, and the rest a quarter more.
			if got, want := c.row.MinTimeout(p), time.Duration(c.want)*time.Minute+time.Duration(c.wantRest)*15*time.Second; got != want {
				t.Errorf("MinTimeout = %s, want %s", got, want)
			}
			// The run's context ends the ledger's read after the scenario, so it must outlast every wait but Close's, which
			// takes a time of its own: otherwise a run in time fails on its last read.
			if got, min := c.row.RunDeadline(p), c.row.WorstCase(p)-c.row.CloseTimeout(); got < min {
				t.Errorf("the run's deadline %s is below its waits, %s", got, min)
			}
		})
	}
}

// The stack's start is named from the stack (budget.go), and this says the figures above still hold when a change there flows through.
func TestTheStartupInTheWorstCaseIsTheStacksOwn(t *testing.T) {
	if StartupWait != 11*time.Minute {
		t.Errorf("StartupWait = %s; the figures in this file were worked out with 5 for hpcburst up and 3 each for the two waits, 11 minutes", StartupWait)
	}
}

// Each row's Close holds its wait for the run's Allocations to go (its AllocationsGoneWait) and, after it, what Close had before that wait was
// added: 5 minutes for hpcburst down (stack.DownTimeout) and the cancel of the run's jobs (EndJobs, a look every 5 s).
func TestCloseTimeoutHoldsTheAllocationsWaitAndTheStop(t *testing.T) {
	for _, r := range Rows() {
		if got := r.CloseTimeout() - r.AllocationsGoneWait(); got < 5*time.Minute {
			t.Errorf("%s: Close's %s leaves %s after the Allocations' wait of %s, under the 5 minutes of the stop and the cancel", r.Name, r.CloseTimeout(), got, r.AllocationsGoneWait())
		}
	}
	if stack.DownTimeout+time.Minute > StopAndCancel {
		t.Errorf("hpcburst down's bound %s and a minute for the cancel are over the %s Close keeps for them", stack.DownTimeout, StopAndCancel)
	}
}

// The bound's arithmetic, by hand: the longer of a running job's delete path (its KillWait, EpilogMargin's minute and its lostGrace) and an
// unresolved submission's (its inflightWindow), and PassesMargin's minute. The cases are the shipped profiles' (Athena's and Helios's KillWait
// of 180 s, Sano's of 30 s, lostGrace 2 min, inflightWindow 5 min), and a submission whose window outlasts a running job's path.
func TestTheBoundHoldsARunningJobAndAnUnresolvedSubmission(t *testing.T) {
	for _, c := range []struct {
		name string
		t    Teardown
		want time.Duration
	}{
		{"Athena and Helios: the running job's 3 + 1 + 2 over the window's 5, then 1", Teardown{180 * time.Second, 2 * time.Minute, 5 * time.Minute}, 7 * time.Minute},
		{"Sano: the unresolved submission's window of 5 over the running job's 0.5 + 1 + 2, then 1", Teardown{30 * time.Second, 2 * time.Minute, 5 * time.Minute}, 6 * time.Minute},
		{"a long window: 10, then 1", Teardown{180 * time.Second, 2 * time.Minute, 10 * time.Minute}, 11 * time.Minute},
		{"a long lostGrace: 3 + 1 + 6 over the window's 5, then 1", Teardown{180 * time.Second, 6 * time.Minute, 5 * time.Minute}, 11 * time.Minute},
	} {
		if got := c.t.Bound(); got != c.want {
			t.Errorf("%s: Bound = %s, want %s", c.name, got, c.want)
		}
	}
}

// Every stack row's profile has its Teardown (teardowns), and each is the profile's own as shipped: its KillWait from its facts (scontrol show
// config), however the profile records it ("180 sec", or kill_wait_s: 180 in a fact's value or in its limits' value), its lostGrace and its
// inflightWindow (the framework's defaults, 2 and 5 minutes, when it sets none). MaxAllocationsGoneWait is the longest bound, the one the
// script's release waits for.
func TestEachProfilesTeardownIsItsOwn(t *testing.T) {
	var longest time.Duration
	for _, r := range Rows() {
		name := r.ProfileName()
		want, ok := teardowns[name]
		if !ok {
			t.Errorf("%s: its profile %s has no Teardown: its Close would wait the longest bound, not its own", r.Name, name)
			continue
		}
		pp := shippedProfile(t, name)
		got := Teardown{LostGrace: slurm.DefaultLostGrace, InflightWindow: 5 * time.Minute}
		for _, f := range []struct {
			d   *v1alpha1.Duration
			dst *time.Duration
		}{{pp.LostGrace, &got.LostGrace}, {pp.InflightWindow, &got.InflightWindow}} {
			if f.d != nil {
				d, err := f.d.AsDuration()
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				*f.dst = d
			}
		}
		kw, err := profileKillWait(pp)
		if err != nil {
			t.Errorf("%s: the profile %s's KillWait: %v", r.Name, name, err)
		}
		got.KillWait = kw
		if got != want {
			t.Errorf("%s: the profile %s says %+v, its Teardown is %+v", r.Name, name, got, want)
		}
		longest = max(longest, r.AllocationsGoneWait())
	}
	if longest != MaxAllocationsGoneWait {
		t.Errorf("the longest of the rows' bounds is %s, MaxAllocationsGoneWait %s", longest, MaxAllocationsGoneWait)
	}
}

// profileKillWait is the KillWait a profile's facts record, found under the name kill_wait (a value like "180 sec") or kill_wait_s (a
// number of seconds), wherever in its untyped block; an error unless exactly one is there.
func profileKillWait(pp v1alpha1.PlatformProfileSpec) (time.Duration, error) {
	if pp.Profile == nil {
		return 0, errors.New("the profile has no facts")
	}
	var doc any
	if err := json.Unmarshal(pp.Profile.Raw, &doc); err != nil {
		return 0, err
	}
	var found []time.Duration
	var walk func(any) error
	walk = func(o any) error {
		switch v := o.(type) {
		case map[string]any:
			for k, x := range v {
				if k == "kill_wait" || k == "kill_wait_s" {
					if m, ok := x.(map[string]any); ok {
						x = m["value"]
					}
					var secs float64
					switch y := x.(type) {
					case float64:
						secs = y
					case string:
						if _, err := fmt.Sscanf(y, "%g sec", &secs); err != nil {
							return fmt.Errorf("%s %q is not seconds", k, y)
						}
					default:
						return fmt.Errorf("%s is %v, not seconds", k, x)
					}
					found = append(found, time.Duration(secs*float64(time.Second)))
					continue
				}
				if err := walk(x); err != nil {
					return err
				}
			}
		case []any:
			for _, x := range v {
				if err := walk(x); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(doc); err != nil {
		return 0, err
	}
	if len(found) != 1 {
		return 0, fmt.Errorf("the facts record KillWait %d times, want once", len(found))
	}
	return found[0], nil
}

// liveWaits are every bounded wait in the live steps, which no dry run reaches, in full, each with what covers it in Row.WorstCase: the
// delta review of PR 284, T1. A wait added, or one whose length changes, fails here even with all the others in place, so that it
// is added to the sum or said to be covered. Covered by, in turn: "startup"; a "term" of the sum by name; "the lease" (a step before the
// drain start, which ends the run in failure when it has passed, or ends with the job's hard end); "pacing" (a loop's own
// sleep, under a deadline listed here); "a call" (one read's own bound, inside the wait that makes it); "a goroutine" (the guard's, the
// sampler's and the prober's own, which no step waits on past what is listed).
var liveWaits = map[string]string{
	"Close: context.WithTimeout(r.cfg.Row.CloseTimeout())": "term: the row's CloseTimeout",
	// Close's release of the run, after its verdict and before hpcburst down: the deployments and the Allocations deleted directly, and the
	// wait for the Allocations to be gone (releaseRun, allocationsGone). The row's CloseTimeout holds it.
	"allocationsGone: stack.BoundedDeadline(r.goneBound())":                                       "term: the row's CloseTimeout, which holds its AllocationsGoneWait",
	"allocationsGone: time.After(every)":                                                          "pacing",
	"deleteAllocations: context.WithTimeout(stack.APICallTimeout)":                                "a call",
	"releaseRun: context.WithTimeout(stack.APICallTimeout)":                                       "a call",
	"OperatorCommands: r.waitFor(stack.WaitDeadline)":                                             "the lease (the end recorded by the pass after end --now, while the job drains within it)",
	"OperatorCommands: r.waitState(r.dw + r.tm.IdleLimit + EndMargin)":                            "term: the drain window, the idle limit and EndMargin",
	"opRun: stack.BoundedDeadline(OperatorCommandTimeout)":                                        "the lease (check, the first can-submit and end --now come before the drain start), and term: 2*OperatorCommandTimeout (the two can-submits past the job)",
	"opEditEndTime: r.syncWatch(stack.KindAllocations | stack.KindInstances)":                     "term: stack.CatchUpWorstCase",
	"opEditEndTime: r.waitFor(OperatorPassesWait)":                                                "term: OperatorPassesWait",
	"startStack: r.waitFor(stack.WaitDeadline)":                                                   "startup",
	"endAtOf: context.WithTimeout(stack.APICallTimeout)":                                          "a call",
	"firstJobStarted: time.Sleep(time.Second)":                                                    "pacing",
	"firstReady: r.waitFor(stack.WaitDeadline)":                                                   "the lease",
	"firstReady: r.waitFor(r.readyWait())":                                                        "the lease",
	"successorOf: time.Sleep(time.Second)":                                                        "pacing",
	"replacementLate: context.WithTimeout(stack.APICallTimeout)":                                  "a call",
	"guardResult: context.WithTimeout(stack.APICallTimeout)":                                      "a call",
	"guardResult: time.Sleep(time.Second)":                                                        "pacing",
	"lookNow: context.WithTimeout(time.Minute)":                                                   "a call",
	"startGuard: time.After(r.every())":                                                           "a goroutine",
	"startGuard: context.WithTimeout(time.Minute)":                                                "a goroutine",
	"waitFor: stack.WaitFor(d)":                                                                   "the waits that call it, listed here",
	"waitState: stack.WaitState(d)":                                                               "the waits that call it, listed here",
	"workerRestart: r.waitFor(r.tm.StartTimeout + 5*time.Minute)":                                 "the lease",
	"untilBefore: r.waitFor(time.Until(at) + time.Minute)":                                        "the lease",
	"Handover: r.successorOf(time.Until(ds) + LeadTimesFor(lead).SuccessorWaitEnds)":              "the lease",
	"Handover: r.untilBefore(lead)":                                                               "the lease",
	"Handover: r.successorOf(time.Until(ds))":                                                     "the lease",
	"Handover: r.waitFor(r.dw + EndMargin)":                                                       "term: the drain window and EndMargin",
	"NoOverlap: r.untilBefore(lead)":                                                              "the lease",
	"NoOverlap: r.successorOf(time.Until(leaseEnd) + SuccessorWait(r.tm, p.PendingMax))":          "term: SuccessorWait",
	"whyGone: r.syncWatch(stack.KindInstances | stack.KindDeployments)":                           "a path that fails the run: nothing follows it",
	"workerRestart: r.syncWatch(stack.KindInstances)":                                             "term: stack.CatchUpWorstCase",
	"Handover: r.syncWatch(stack.KindInstances | stack.KindAllocations)":                          "term: stack.CatchUpWorstCase",
	"NoOverlap: r.syncWatch(stack.KindInstances | stack.KindAllocations | stack.KindDeployments)": "term: stack.CatchUpWorstCase",
	"endDeployments: r.syncWatch(stack.KindAllocations)":                                          "term: stack.CatchUpWorstCase",
	"endDeployments: r.waitState(r.dw + EndMargin)":                                               "term: the drain window and EndMargin",
	"wait: time.After(r.fc.RequestTimeout() + time.Minute)":                                       "term: the streams' MaxRequestDuration; a stream past it fails the run",
	"startSampler: time.After(every)":                                                             "a goroutine",
	"startSampler: context.WithTimeout(10 * time.Second)":                                         "a call",
	"startProber: time.After(time.Until(from))":                                                   "a goroutine",
	"startProber: time.After(time.Second)":                                                        "a goroutine",
	"largeRequests: time.Sleep(tm.UploadPause)":                                                   "pacing",
	"TunnelHour: time.After(rateAsked + r.fc.RequestTimeout() + 2*time.Minute)":                   "the lease",
	"TunnelHour: r.waitFor(tm.MinIdleGap + time.Minute)":                                          "the lease",
	"successorOf: stack.BoundedDeadline(d)":                                                       "the waits that call it, listed here",
	"nowGauges: r.waitFor(stack.WaitDeadline)":                                                    "the lease",
	"nowEvents: stack.BoundedDeadline(stack.WaitDeadline)":                                        "term: stack.WaitDeadline, the events read last",
	"nowEvents: time.Sleep(d)":                                                                    "pacing, the second pollNowEvents sleeps between reads",
	// The router row (betarouter_flow_test.go): every step before the drain start is covered by the lease, as row A's are.
	"routerFirstReady: r.waitFor(stack.WaitDeadline)":  "the lease",
	"routerFirstReady: r.waitFor(routerJobWait)":       "the lease",
	"routerFirstReady: r.waitFor(r.readyWait())":       "the lease",
	"healthyWithin: time.Sleep(2 * time.Second)":       "pacing",
	"probeGlibc: time.Sleep(pause)":                    "pacing, between the glibc step's tries, before the Instance is ready: the lease",
	"bytesReading: context.WithTimeout(BytesBound)":    "the lease",
	"directControl: context.WithTimeout(ControlBound)": "the lease: the direct-to-engine control runs inside the job, before the worker kill",
	"directControl: time.Sleep(controlPause)":          "pacing, between the control step's tries, inside the job: the lease",
	// The keeper row (betakeeper_flow_test.go): the stream's first token, the kill's offset, the one catch-up and the new controller's report, all before the drain start.
	"BetaKeeper: time.After(r.fc.RequestTimeout())":            "the lease",
	"BetaKeeper: time.Sleep(KeeperKillAfter)":                  "the lease",
	"BetaKeeper: r.syncWatch(stack.KindInstances)":             "term: stack.CatchUpWorstCase",
	"keeperAgentReported: stack.WaitState(stack.WaitDeadline)": "the lease",
	// The bulk row (betabulk_flow_test.go): two phases, each the streams' first tokens, a second of steady pace, the transfer and the streams' ends, all before
	// the drain start, so the lease bounds them (a phase is at most 3 minutes for the first tokens, 3 for the transfer and the streams' request
	// timeout and a minute for their ends, about 12 minutes, twice).
	"bulkPhase: time.After(stack.WaitDeadline)": "the lease",
	"bulkPhase: time.Sleep(time.Second)":        "pacing",
	// The bulk row's staging of the shipped agent its test shim execs (bulkshim_live_test.go, called from start), before the deployment.
	"start: context.WithTimeout(StageAgentWait)":             "term: StageAgentWait (the bulk row's)",
	"drainTransfer: context.WithTimeout(stack.WaitDeadline)": "the lease",
	// The model rows (sanomodel_flow_test.go): the requests are bounded by the client's request timeout, and the KV read waits a minute at most for the
	// Instance's status, all before the drain start, which the lease covers.
	"kvCacheTokensOf: stack.BoundedDeadline(modelKVWait)": "the lease",
	"kvCacheTokensOf: time.Sleep(time.Second)":            "pacing",
	// The shared-GPU row (sharedgpu_flow_test.go): the members' readiness, their flows, the kill and the victim's return, and the read of its record
	// for that restart are steps before the drain start, which the lease covers; its two catch-ups and the group's end (endDeployments) are terms.
	"groupReady: r.waitFor(stack.WaitDeadline)":                           "the lease",
	"groupReady: r.waitFor(r.readyWait())":                                "the lease",
	"sharedKill: r.waitFor(r.tm.StartTimeout + 5*time.Minute)":            "the lease",
	"sharedKill: stack.BoundedDeadline(stack.WaitDeadline)":               "the lease",
	"sharedKill: time.Sleep(time.Second)":                                 "pacing",
	"sharedKill: r.syncWatch(stack.KindInstances)":                        "term: stack.CatchUpWorstCase",
	"SharedGPU: r.syncWatch(stack.KindAllocations | stack.KindInstances)": "term: stack.CatchUpWorstCase",
	// Row B (now_nooverlap_flows_test.go).
	"NowNoOverlap: r.syncWatch(stack.KindInstances | stack.KindAllocations | stack.KindDeployments)": "term: stack.CatchUpWorstCase",
	"nowNoOverlapSteps: r.untilBefore(lead)":                                                         "the lease",
	"nowNoOverlapSteps: r.successorOf(r.readyWait())":                                                "term: health.startTimeout and ReadyMargin",
	"nowPredecessorLeft: r.waitFor(time.Until(leaseEnd) + EndMargin)":                                "term: the predecessor's lease and EndMargin",
	"nowSuccessorStart: stack.BoundedDeadline(SuccessorAllocationWait + p.Row.StartWait)":            "term: SuccessorAllocationWait and the successor's start wait",
	"nowSuccessorStart: context.WithTimeout(time.Minute)":                                            "a call",
	"nowSuccessorStart: time.Sleep(r.every())":                                                       "pacing",
}

// waitOf is how a call reads in liveWaits, or "" when it is not a wait.
func waitOf(fset *token.FileSet, fn string, call *ast.CallExpr) string {
	text := func(e ast.Expr) string {
		var b strings.Builder
		if err := printer.Fprint(&b, fset, e); err != nil {
			return "?"
		}
		return b.String()
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	recv := text(sel.X)
	arg := -1
	switch recv + "." + sel.Sel.Name {
	case "r.waitFor", "r.waitState", "time.After", "time.Sleep":
		arg = 0
	case "r.successorOf", "r.untilBefore", "context.WithTimeout", "stack.WaitFor", "stack.WaitState", "r.syncWatch", "stack.BoundedDeadline":
		arg = 1
	}
	if arg < 0 || arg >= len(call.Args) {
		return ""
	}
	return fmt.Sprintf("%s: %s.%s(%s)", fn, recv, sel.Sel.Name, text(call.Args[arg]))
}

// The live steps' whole list of waits against liveWaits, and the few calls that make up a term of the sum. It reads every function of
// the four files that hold them. What it cannot see: a wait inside a function of another package, past the ones the stack's start
// allows, and a wait written some other way than the calls waitOf knows.
func TestTheLiveStepsWaitOnWhatTheSumsCount(t *testing.T) {
	fset := token.NewFileSet()
	found := map[string]int{}
	for _, file := range []string{"steps_live_test.go", "live_flows_test.go", "guard_live_test.go", "now_flows_test.go", "now_nooverlap_flows_test.go", "betarouter_flow_test.go", "betakeeper_flow_test.go", "betabulk_flow_test.go", "bulkshim_live_test.go", "sanomodel_flow_test.go", "opcmd_flow_test.go", "sharedgpu_flow_test.go"} {
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if w := waitOf(fset, fn.Name.Name, call); w != "" {
						found[w]++
					}
				}
				return true
			})
		}
	}
	for w, n := range found {
		if _, ok := liveWaits[w]; !ok {
			t.Errorf("a wait in the live steps that the worst case does not cover (%d times): %q. Add it to Row.WorstCase (budget.go) and to liveWaits, or say in liveWaits what covers it", n, w)
		} else if n != 1 {
			t.Errorf("%q is made %d times, and the worst case counts it once", w, n)
		}
	}
	for w := range liveWaits {
		if found[w] == 0 {
			t.Errorf("liveWaits lists %q, which the live steps no longer make", w)
		}
	}
	for file, calls := range map[string][]string{
		"alpha_live_test.go": {"context.WithTimeout(context.Background(), cfg.Row.RunDeadline(cfg.PendingMax))"},
		"steps_live_test.go": {"return r.tm.StartTimeout + ReadyMargin", "r.watch.ResetsDecideNothing()", "return r.cfg.Row.AllocationsGoneWait()"},
		"guard_live_test.go": {"wait = GuardResultLooks * r.every()", "return GuardEvery"},
		// A catch-up that cannot tell ends a run that judges what it read, whichever job started.
		"live_flows_test.go": {
			"r.syncWatch(ctx, stack.KindInstances|stack.KindAllocations, \"the handover's result\"); err != nil {\n\t\treturn HandoverObs{}, notKnownBeside(err, second)",
			"r.syncWatch(ctx, stack.KindInstances|stack.KindAllocations|stack.KindDeployments, \"the no-overlap row's result\"); err != nil {\n\t\treturn NoOverlapObs{}, notKnownBeside(err, second)",
		},
		"now_nooverlap_flows_test.go": {
			"r.syncWatch(ctx, stack.KindInstances|stack.KindAllocations|stack.KindDeployments, \"row B's result\"); err != nil {\n\t\treturn NowNoOverlapObs{}, notKnownBeside(err, end)",
		},
	} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, call := range calls {
			if strings.Count(string(src), call) != 1 {
				t.Errorf("%s no longer has, once, %q: the worst case (budget.go) adds up what it waits for", file, call)
			}
		}
	}
}

// stack.Recorder.ResetsDecideNothing changes #292's rule for one claim: the coarse rule stands, except where a run judged nothing from the watch
// (the delta review of PR 284). So it has one caller, firstJobStarted. A second, on a run that judges what it read, would turn a reset into a
// NOT RUN or a pass that hides what may be a failure. This reads every Go file of the repository but the forks and the stack's own tests.
func TestOnlyAFirstJobThatNeverStartedSaysResetsDecideNothing(t *testing.T) {
	root := filepath.Join("..", "..")
	var calls []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == ".git" || n == "third_party" || n == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if !strings.HasSuffix(rel, ".go") || (strings.HasPrefix(rel, filepath.Join("internal", "rehearsal", "stack")) && strings.HasSuffix(rel, "_test.go")) {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range f.Decls {
			where := "a declaration outside a function"
			if fn, ok := decl.(*ast.FuncDecl); ok {
				where = fn.Name.Name
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "ResetsDecideNothing" {
					calls = append(calls, filepath.ToSlash(rel)+": "+where)
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"internal/alpha/steps_live_test.go: firstJobStarted"}; !slices.Equal(calls, want) {
		t.Errorf("ResetsDecideNothing is said at %q, want only %q: a run that judges anything it read from the watch must not say it", calls, want)
	}
}
