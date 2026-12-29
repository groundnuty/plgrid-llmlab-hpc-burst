package alpha

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventcount"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
)

// What the operator-commands row applies (the 26 Dec hand runs' traps, the science agent's rulings on #145): the Nanbeige example with the row's
// plan, so routing.maxRequestDuration 5m beside the lease of MinLease (a lease that short without it is PartitionTooShort, and no job), the example's
// overAllocation 0, the run's own Provider alone, whose name shares no prefix with the other stack's sano-a100, and an end at create, in the future,
// that keeps the row to its one job (a fresh Provider plans a successor at the job's start whatever the lease without it).
func TestTheOperatorCommandsRowAppliesTheRuledDeployment(t *testing.T) {
	row := SanoOperatorCommandsRow()
	if row.Deployment != SanoNanbeigeDeployment || row.MostJobs != 1 || row.Cluster != "sano" || row.Partition != "gpu" || row.KeepMaxModelLen {
		t.Fatalf("the row is %+v", row)
	}
	var base v1alpha1.ModelDeployment
	readYAML(t, filepath.Join("..", "..", "examples", row.Deployment), &base)
	const provider = "alpha-0123456789"
	md := applyPlan(&base, row, provider)
	if md.Spec.Routing == nil || md.Spec.Routing.MaxRequestDuration == nil || *md.Spec.Routing.MaxRequestDuration != "5m0s" {
		t.Errorf("routing %+v, want maxRequestDuration 5m", md.Spec.Routing)
	}
	// end --now keeps the deployment, so its emptied Allocation is released by retention's idle limit, not by the end: the rows' 2 minutes, never the
	// example's 30, which would keep the job past the row's wait for it.
	if rp := md.Spec.RetentionPolicy; rp == nil || rp.Mode != v1alpha1.RetentionReleaseWhenIdle || rp.IdleLimit == nil || *rp.IdleLimit != *dur(row.Clock().IdleLimit) {
		t.Errorf("retentionPolicy %+v, want ReleaseWhenIdle after the rows' idle limit %s", md.Spec.RetentionPolicy, row.Clock().IdleLimit)
	}
	if row.Clock().IdleLimit > 5*time.Minute {
		t.Errorf("the idle limit %s is longer than the row's wait for its job to go allows for", row.Clock().IdleLimit)
	}
	if md.Spec.OverAllocation == nil || *md.Spec.OverAllocation != 0 {
		t.Errorf("overAllocation %v, want 0", md.Spec.OverAllocation)
	}
	if md.Spec.LeaseLimit == nil || *md.Spec.LeaseLimit != *minutes(MinLease()) {
		t.Errorf("leaseLimit %v, want %s", md.Spec.LeaseLimit, *minutes(MinLease()))
	}
	if got := md.Spec.Providers.Names; len(got) != 1 || got[0] != provider {
		t.Errorf("providers %v, want the run's own Provider alone", got)
	}
	for _, other := range []string{"sano-a100", "sano"} {
		if strings.HasPrefix(provider, other) || strings.HasPrefix(other, provider) {
			t.Errorf("the run's Provider %s shares a prefix with %s", provider, other)
		}
	}
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	tm := row.Clock()
	if end := FirstEndOfOne(now, row.Lease, DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0)); !end.After(now) {
		t.Errorf("the end at create %s is not after the cluster's clock %s", end, now)
	}
}

// The row runs in its own port block, 28620-28639 (IMPL-COMMON), and keeps the dial-home listener the settings name.
func TestTheOperatorCommandsRowRunsInItsOwnPortBlock(t *testing.T) {
	p := portsFor(SanoOperatorCommandsName, livePorts("192.0.2.10:29999"))
	if p.Base != 28620 || p.ClientAddr != "127.0.0.1:28633" || p.DialHomeListen != "192.0.2.10:29999" {
		t.Errorf("ports %+v, want base 28620, the client at 127.0.0.1:28633 and the settings' listener", p)
	}
	if q := portsFor(SanoServeName, livePorts("x")); q.Base != 29700 {
		t.Errorf("the serve row's base is %d: the block is the operator-commands row's alone", q.Base)
	}
}

// The text to post says whether another stack's jobs were there and listed, in the ruled words (the science agent, 28 Dec 2026, on #878), and names
// none of them: no job's name, which carries its tag, no Provider prefix, no count, and nothing of the commands' arguments, which hold paths.
func TestTheOperatorCommandsPostNamesNoOtherStacksJob(t *testing.T) {
	foreign := []ForeignJob{{Name: "hb-sano-a100-ab12c-0123456789ab", ProviderPrefix: "sano-a100"}, {Name: "hb-sano-a100-cd34e-abcdef012345", ProviderPrefix: "sano-a100"}}
	queue := []QueueJob{{Name: foreign[0].Name, State: "RUNNING"}, {Name: foreign[1].Name, State: "RUNNING"}}
	o := OperatorObs{Provider: "alpha-0123456789", Tags: []string{"hb-alpha-0123456789-zz9zz-0123456789ab"},
		Check:       OpCommand{Args: []string{"check", "--key-file", "/private/key"}, Ran: true, Verdict: "pass"},
		Serving:     OpCommand{Args: []string{"can-submit", "--state-dir", "/private/state"}, Ran: true, Exit: 1, Verdict: "unsafe"},
		QueueBefore: queue, QueueAfter: queue, QueueRead: true,
		AfterEnd: OpCommand{Args: []string{"can-submit", "--state-dir", "/private/state"}, Ran: true, Verdict: "safe", Foreign: foreign}}
	post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil)
	for _, bad := range []string{foreign[0].Name, foreign[1].Name, "/private", "sano-a100", "2 other", "2 of", "2 job"} { // the row's own platform, "sano", is named by the deployment line
		if strings.Contains(post, bad) {
			t.Errorf("the text to post holds %q:\n%s", bad, post)
		}
	}
	if !strings.Contains(post, "another stack's job(s) were present and listed under foreign: yes") {
		t.Errorf("the text to post lacks the ruled words for listed jobs:\n%s", post)
	}
	o.Edit = EditObs{Applied: true, Passes: 10, FirstPass: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC), LastPass: time.Date(2026, 12, 28, 10, 4, 30, 0, time.UTC), Ignored: 1, RaisedAfter: 1, RaisedRead: true}
	if post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil); !strings.Contains(post, "10 lifecycle passes over 4m30s, 30s apart on average") {
		t.Errorf("the text does not post the passes' measured spacing:\n%s", post)
	}
	o.AfterEnd.Foreign = nil
	if post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil); !strings.Contains(post, "another stack's job(s) were present and listed under foreign: no") {
		t.Errorf("with jobs in the queue that can-submit did not list, the text does not say they were present and not listed:\n%s", post)
	}
	o.QueueBefore, o.QueueAfter = nil, nil
	if post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil); !strings.Contains(post, "none were present at run time") {
		t.Errorf("with no other stack's job, the text does not say none were present:\n%s", post)
	}
}

// RaisedOf sums the raised-events counter's series of one controller and one reason, whatever their action and type, and reads the process's start;
// it refuses a read of a controller that does not serve (no collector-success gauges: a copy that does not lead answers 200 with none of its
// series), and a read without the reason's series (a serving controller makes it at 0): either is unknown, never 0.
func TestRaisedOfSumsTheControllersSeriesOfTheReason(t *testing.T) {
	const serving = `# TYPE hpcburst_collector_success gauge
hpcburst_collector_success{collector="accounting"} 1
hpcburst_collector_success{collector="instances"} 1
# TYPE process_start_time_seconds gauge
process_start_time_seconds 1.7e+09
`
	body := []byte(`# TYPE hpcburst_events_raised_total counter
hpcburst_events_raised_total{action="degraded",controller="lifecycle",reason="EndTimeIgnored",type="Warning"} 1
hpcburst_events_raised_total{action="other",controller="lifecycle",reason="EndTimeIgnored",type="Normal"} 2
hpcburst_events_raised_total{action="degraded",controller="front",reason="EndTimeIgnored",type="Warning"} 5
hpcburst_events_raised_total{action="degraded",controller="lifecycle",reason="ReopenRefused",type="Warning"} 7
` + serving)
	n, start, err := RaisedOf(body, "lifecycle", "EndTimeIgnored", eventcount.LifecycleCollectors)
	if err != nil || n != 3 || start != 1.7e9 {
		t.Errorf("RaisedOf = %g, %g, %v; want 3, 1.7e9, nil", n, start, err)
	}
	zero := []byte(`# TYPE hpcburst_events_raised_total counter
hpcburst_events_raised_total{action="degraded",controller="lifecycle",reason="EndTimeIgnored",type="Warning"} 0
` + serving)
	if n, _, err := RaisedOf(zero, "lifecycle", "EndTimeIgnored", eventcount.LifecycleCollectors); err != nil || n != 0 {
		t.Errorf("a series made at 0: %g, %v; want 0, nil", n, err)
	}
	if _, _, err := RaisedOf([]byte(serving), "lifecycle", "EndTimeIgnored", eventcount.LifecycleCollectors); err == nil {
		t.Error("a serving read without the reason's series was read as a count")
	}
	notServing := []byte("# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds 1.7e+09\n")
	if _, _, err := RaisedOf(notServing, "lifecycle", "EndTimeIgnored", eventcount.LifecycleCollectors); err == nil {
		t.Error("a read of a controller that does not serve, with no series at all, was read as 0")
	}
	if _, _, err := RaisedOf([]byte("hpcburst_events_raised_total 1\n"), "lifecycle", "EndTimeIgnored", nil); err == nil {
		t.Error("a body with no process start time was read: two reads could not be told from a restart's")
	}
}

// A command that does not run to an exit says so in fixed words: the error, which names the binary's path, stays in the private log.
func TestAnOperatorCommandThatDoesNotRunPostsNoPath(t *testing.T) {
	r := &liveRun{t: t, h: &stack.Host{B: stack.Binaries{HPCBurst: "/nonexistent/private/hpcburst"}}}
	c := r.opRun(context.Background(), []string{"can-submit", "--state-dir", "/x", "--json"})
	if c.Ran || c.Err != "it did not run to an exit" {
		t.Errorf("opRun = %+v; want not run, in fixed words", c)
	}
	if strings.Contains(strings.Join(canSubmitChecks("after the end", c, 0, "safe"), " "), "/nonexistent") {
		t.Error("the failure names the binary's path")
	}
}

// The row gives hpcburst check a --timeout under its own bound for the command (OperatorCommandTimeout), so a long check ends with its own UNKNOWN, exit 3, naming the
// deadline, rather than being killed with no verdict; and the row's verdict refuses a check run without one.
func TestTheOperatorCommandsRowGivesCheckADeadlineUnderItsBound(t *testing.T) {
	args := operatorCheckArgs("md", "/k", "http://127.0.0.1:28633", "/key", []string{"-n", "ns"})
	if !checkTimeoutUnder(args, OperatorCommandTimeout) || OperatorCheckTimeout != 9*time.Minute || OperatorCommandTimeout != 10*time.Minute {
		t.Errorf("the row runs check with %q: want --timeout 9m0s, under the row's 10m0s", args)
	}
	for _, a := range []string{"--json", "--key-file", "--kubeconfig", "-n"} {
		if !hasArg(args, a) {
			t.Errorf("the row's check arguments %q lack %s", args, a)
		}
	}
	for _, c := range []struct {
		args []string
		ok   bool
	}{
		{[]string{"check", "--timeout", "9m0s"}, true},
		{[]string{"check", "--timeout", "10m0s"}, false},
		{[]string{"check", "--timeout", "soon"}, false},
		{[]string{"check", "--timeout"}, false},
		{[]string{"check"}, false},
	} {
		if got := checkTimeoutUnder(c.args, OperatorCommandTimeout); got != c.ok {
			t.Errorf("%q: under the bound %t, want %t", c.args, got, c.ok)
		}
	}
	o := OperatorObs{Check: OpCommand{Args: []string{"check", "md", "--json"}, Ran: true, Verdict: "pass"}}
	want := "hpcburst check was given no --timeout under the row's bound of 10m0s, so a long check would be killed with no verdict"
	if f := VerifyOperatorCommands(SanoOperatorCommandsRow(), o, nil); !strings.Contains(strings.Join(f, "\n"), want) {
		t.Errorf("a check run with no --timeout is not refused: %q", f)
	}
	o.Check.Args = args
	if f := VerifyOperatorCommands(SanoOperatorCommandsRow(), o, nil); strings.Contains(strings.Join(f, "\n"), "--timeout") {
		t.Errorf("the row's own check arguments are refused: %q", f)
	}
}
