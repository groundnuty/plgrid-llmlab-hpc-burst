package alpha

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// What the serving-window row applies (the science agent's ruling of 29 Dec 2026, Q5): the Nanbeige example with the row's plan, so
// routing.maxRequestDuration 5m beside the lease of MinLease, the example's one Instance and overAllocation 0, the run's own Provider alone, retention's
// ReleaseWhenIdle after the rows' idle limit, and spec.servingWindow of ten minutes; and no end time at create, which every other row has.
func TestTheServingWindowRowAppliesTheRuledDeployment(t *testing.T) {
	row := SanoServingWindowRow()
	if row.Deployment != SanoNanbeigeDeployment || row.MostJobs != 1 || row.Cluster != "sano" || row.Partition != "gpu" || row.GPUs != 1 || row.KeepMaxModelLen ||
		!row.ProviderStaging || row.PostsTo != "#834" || row.ServingWindow != 10*time.Minute {
		t.Fatalf("the row is %+v", row)
	}
	var base v1alpha1.ModelDeployment
	readYAML(t, filepath.Join("..", "..", "examples", row.Deployment), &base)
	const provider = "alpha-0123456789"
	md := applyPlan(&base, row, provider)
	if md.Spec.ServingWindow == nil || *md.Spec.ServingWindow != "10m0s" {
		t.Errorf("servingWindow %v, want 10m0s", md.Spec.ServingWindow)
	}
	if md.Spec.Instances != 1 {
		t.Errorf("instances %d, want 1: a windowed deployment takes 0 or 1", md.Spec.Instances)
	}
	if md.Spec.OverAllocation == nil || *md.Spec.OverAllocation != 0 {
		t.Errorf("overAllocation %v, want 0", md.Spec.OverAllocation)
	}
	if md.Spec.Routing == nil || md.Spec.Routing.MaxRequestDuration == nil || *md.Spec.Routing.MaxRequestDuration != "5m0s" {
		t.Errorf("routing %+v, want maxRequestDuration 5m", md.Spec.Routing)
	}
	if rp := md.Spec.RetentionPolicy; rp == nil || rp.Mode != v1alpha1.RetentionReleaseWhenIdle || rp.IdleLimit == nil || *rp.IdleLimit != *dur(row.Clock().IdleLimit) {
		t.Errorf("retentionPolicy %+v, want ReleaseWhenIdle after the rows' idle limit %s", md.Spec.RetentionPolicy, row.Clock().IdleLimit)
	}
	if md.Spec.LeaseLimit == nil || *md.Spec.LeaseLimit != *minutes(MinLease()) {
		t.Errorf("leaseLimit %v, want %s", md.Spec.LeaseLimit, *minutes(MinLease()))
	}
	if got := md.Spec.Providers.Names; len(got) != 1 || got[0] != provider {
		t.Errorf("providers %v, want the run's own Provider alone", got)
	}
	if md.Spec.EndTime != nil || endTimeAtCreate(row) {
		t.Errorf("the row's deployment has an end time at create (%v, endTimeAtCreate %t): the window alone must end it", md.Spec.EndTime, endTimeAtCreate(row))
	}
	// Every other row keeps the end that holds it to its job count, and sets no window.
	for _, r := range Rows() {
		if r.Name != SanoServingWindowName && (!endTimeAtCreate(r) || r.ServingWindow != 0 || r.Plan().ServingWindow != 0) {
			t.Errorf("%s: endTimeAtCreate %t, servingWindow %s: only the serving-window row has a window and no end time", r.Name, endTimeAtCreate(r), r.ServingWindow)
		}
	}
	if p := row.Plan(); p.ServingWindow != row.ServingWindow || !p.ReleaseWhenIdle {
		t.Errorf("the plan %+v lacks the row's window or its ReleaseWhenIdle", p)
	}
}

// The row's window fits what it must: the API's own rule for spec.servingWindow, read from the shipped CRD (the dry stand-in makes no object, so no
// CEL rule runs there), and the run's times, the late chat inside the window and the window's end well before the lease's drain start.
func TestTheServingWindowRowsWindowFitsTheAPIAndTheLease(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "hpcburst.groundnuty.github.io_modeldeployments.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	rule := regexp.MustCompile(`(?m)message: servingWindow must be a duration of at least one minute\n\s+rule: duration\(self\) >= duration\('([0-9a-z]+)'\)`).FindSubmatch(b)
	if rule == nil {
		t.Fatal("the CRD has no servingWindow minimum rule of the shape the row is held to")
	}
	least, err := time.ParseDuration(string(rule[1]))
	if err != nil {
		t.Fatal(err)
	}
	row := SanoServingWindowRow()
	if row.ServingWindow < least {
		t.Errorf("the row's servingWindow %s is below the API's minimum %s", row.ServingWindow, least)
	}
	if !regexp.MustCompile(`^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$`).MatchString(string(*dur(row.ServingWindow))) {
		t.Errorf("the row's servingWindow %q does not fit the CRD's pattern", *dur(row.ServingWindow))
	}
	if ServingWindowLateChat <= 0 || row.ServingWindow-ServingWindowLateChat < time.Minute {
		t.Errorf("the late chat at %s is not inside the window of %s with a minute to spare for its answer", ServingWindowLateChat, row.ServingWindow)
	}
	tm := row.Clock()
	if dw := DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0); row.ServingWindow+ServingWindowEndSlack >= row.Lease-dw-tm.StartTimeout {
		t.Errorf("a window of %s, recorded within %s, may reach the drain start of a job whose Instance was ready at the end of its start timeout (%s of a %s lease)",
			row.ServingWindow, ServingWindowEndSlack, row.Lease-dw-tm.StartTimeout, row.Lease)
	}
}

// The record's time is judged against the window's end: at it, and up to two lifecycle passes after it, it holds; a second before it, or a second
// past two passes, it fails.
func TestTheWindowsEndIsRecordedWithinTwoPasses(t *testing.T) {
	end := time.Date(2026, 12, 29, 12, 10, 0, 0, time.UTC)
	o := ServingWindowObs{Serving: WindowStatusObs{Start: end.Add(-10 * time.Minute), End: end}, EndedReason: v1alpha1.EndRecordServingWindow,
		ProgressingStatus: "False", ProgressingReason: v1alpha1.ReasonWindowEnded}
	for _, c := range []struct {
		at   time.Time
		want string
	}{
		{end, ""},
		{end.Add(ServingWindowEndSlack), ""},
		{end.Add(-time.Second), "recorded 1s before the window's end"},
		{end.Add(ServingWindowEndSlack + time.Second), "more than two lifecycle passes"},
	} {
		o.EndedAt = c.at
		got := strings.Join(windowEndedChecks(o), "\n")
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("recorded at end%+s: %q, want %q", c.at.Sub(end), got, c.want)
		}
	}
	if ServingWindowEndSlack != time.Minute {
		t.Errorf("the slack is %s: two passes of the lifecycle controller's 30 s are a minute", ServingWindowEndSlack)
	}
}

// A pass is counted after the reopen's write only from the next second on: status.lastReconcileTime is to the second, so a pass in the write's own
// second may have read the deployment before the write.
func TestAReopenPassCountsOnlyFromTheSecondAfterTheWrite(t *testing.T) {
	written := time.Date(2026, 12, 29, 12, 0, 5, 700_000_000, time.UTC)
	for _, c := range []struct {
		pass time.Time
		want bool
	}{
		{written.Truncate(time.Second), false},
		{written.Add(-2 * time.Second).Truncate(time.Second), false},
		{written.Truncate(time.Second).Add(time.Second), true},
		{written.Add(time.Minute).Truncate(time.Second), true},
	} {
		if got := passAfterWrite(c.pass, written); got != c.want {
			t.Errorf("a pass at %s, the write at %s: counted %t, want %t", c.pass.Format(time.RFC3339Nano), written.Format(time.RFC3339Nano), got, c.want)
		}
	}
}

// The text to post holds durations, counts and verdicts, and nothing of the commands' arguments, which hold paths.
func TestTheServingWindowPostNamesNoPath(t *testing.T) {
	ready := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	end := ready.Add(ServingWindowLength)
	args := []string{"can-submit", "--state-dir", "/private/state", "--json"}
	o := ServingWindowObs{Deployment: SanoServingWindowRow().Plan(), ReadyAt: ready, AtReady: ChatObs{Sent: ready, Status: 200}, Late: ChatObs{Sent: ready.Add(ServingWindowLateChat), Status: 200},
		Serving: WindowStatusObs{Start: ready, End: end, LatestEnd: ready.Add(91 * time.Minute)}, EndAfter: end, EndedAt: end.Add(time.Second),
		EndedReason: v1alpha1.EndRecordServingWindow, ProgressingStatus: "False", ProgressingReason: v1alpha1.ReasonWindowEnded, Instances: 1, Allocations: 1,
		JobGone: true, JobGoneAfter: 150 * time.Second, AfterEnd: OpCommand{Args: args, Ran: true, Verdict: "safe"},
		Reopen: ReopenObs{Applied: true, Named: true, Passes: 10, FirstPass: end.Add(5 * time.Minute), LastPass: end.Add(5*time.Minute + 270*time.Second),
			EndedKept: true, Refused: 1, RaisedAfter: 1, RaisedRead: true},
		AfterReopen: OpCommand{Args: args, Ran: true, Verdict: "safe"}}
	post := servingWindowPost(SanoServingWindowRow(), o, nil)
	if strings.Contains(post, "/private") {
		t.Errorf("the text to post holds a path:\n%s", post)
	}
	for _, want := range []string{SanoServingWindowName + ": PASS", "servingWindow 10m0s", "spec.endTime: none", "at ready answered 200", "8m0s into the window answered 200",
		"end 10m0s after the start; 1h21m0s before latestEnd", "reason ServingWindow, recorded 1s after the window's end; Progressing False, WindowEnded",
		"Instances seen across the run: 1; Allocations: 1", "gone: yes, 2m30s after", "can-submit: SAFE, exit 0", "10 lifecycle passes over 4m30s, 30s apart on average",
		"created: none", "ReopenRefused raised: 1", "the end kept: yes", "status.lastReopen written: no"} {
		if !strings.Contains(post, want) {
			t.Errorf("the text to post lacks %q:\n%s", want, post)
		}
	}
}

// The row runs in its own port block, 28640-28659 (IMPL-COMMON), and keeps the dial-home listener the settings name.
func TestTheServingWindowRowRunsInItsOwnPortBlock(t *testing.T) {
	p := portsFor(SanoServingWindowName, livePorts("192.0.2.10:29999"))
	if p.Base != 28640 || p.ClientAddr != "127.0.0.1:28653" || p.DialHomeListen != "192.0.2.10:29999" {
		t.Errorf("ports %+v, want base 28640, the client at 127.0.0.1:28653 and the settings' listener", p)
	}
	if q := portsFor(SanoOperatorCommandsName, livePorts("x")); q.Base != 28620 {
		t.Errorf("the operator-commands row's base is %d: each row keeps its own block", q.Base)
	}
}
