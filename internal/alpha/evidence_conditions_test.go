package alpha

// When a live row fails, its test log shows each Instance the run's watch saw, as last seen: its phase, its end reason
// and each condition that was not True, with its reason and message (#834: alpha.5's gate lost a failed first start's
// reason when the Instance and its job's log went). The test log only: a post is public, and an engine message can
// echo model output.

import (
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// conditionMessageMax bounds each condition message the report prints, as the crash-loop hold's record bounds its own.
const conditionMessageMax = 4 << 10

// instanceConditionsReport is the report: one block per Instance, in the order given (the watch's, the order it first
// saw each), or a line saying the watch saw none.
func instanceConditionsReport(ins []v1alpha1.Instance) string {
	if len(ins) == 0 {
		return "the watch saw no Instance\n"
	}
	var b strings.Builder
	for _, in := range ins {
		fmt.Fprintf(&b, "Instance %s: phase %s", in.Name, in.Status.Phase)
		if in.Status.EndReason != "" {
			fmt.Fprintf(&b, ", end reason %s", in.Status.EndReason)
		}
		b.WriteString("\n")
		for _, c := range in.Status.Conditions {
			if c.Status == metav1.ConditionTrue {
				continue
			}
			msg := c.Message
			if len(msg) > conditionMessageMax {
				msg = agentapi.TruncateUTF8(msg, conditionMessageMax-len("…")) + "…"
			}
			fmt.Fprintf(&b, "  %s=%s %s: %s\n", c.Type, c.Status, c.Reason, msg)
		}
	}
	return b.String()
}

// logInstanceConditions writes the report of the watch's last Instance versions to the test log. A run that failed
// before its watch started has no watch, and Last reads it as having seen no Instance.
func (r *liveRun) logInstanceConditions() {
	r.t.Logf("the Instances as the watch last saw them (each condition not True):\n%s", instanceConditionsReport(r.watch.Last()))
}

// The report: each Instance's phase and end reason, its conditions that are not True with their reason and message, a
// long message cut to 4 KiB, no True condition; and a line when the watch saw none.
//
//livecheck:none a unit test of the failure report's text; it runs no row
func TestInstanceConditionsReport(t *testing.T) {
	if got := instanceConditionsReport(nil); got != "the watch saw no Instance\n" {
		t.Errorf("no Instance: %q", got)
	}
	var none *stack.Recorder // a run that failed before its watch started
	if got := instanceConditionsReport(none.Last()); got != "the watch saw no Instance\n" {
		t.Errorf("no watch: %q", got)
	}
	long := strings.Repeat("e", conditionMessageMax+100)
	ins := []v1alpha1.Instance{
		{ObjectMeta: metav1.ObjectMeta{Name: "md-a"}, Status: v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceEnded, EndReason: v1alpha1.ReasonQualificationFailed,
			Conditions: []metav1.Condition{
				{Type: v1alpha1.ConditionVerified, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonPassed, Message: "verified fine"},
				{Type: v1alpha1.ConditionQualified, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonFailed, Message: "the health check answered 503"},
				{Type: v1alpha1.ConditionHealthy, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonQualificationFailed, Message: long},
			}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "md-b"}, Status: v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceReady}},
	}
	got := instanceConditionsReport(ins)
	for _, want := range []string{
		"Instance md-a: phase ended, end reason QualificationFailed\n",
		"  Qualified=False Failed: the health check answered 503\n",
		"Instance md-b: phase ready\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "verified fine") {
		t.Errorf("the report prints a True condition:\n%s", got)
	}
	if strings.Contains(got, long) || !strings.Contains(got, strings.Repeat("e", 100)+"…") {
		t.Errorf("a long message is not cut with an ellipsis")
	}
	for _, line := range strings.Split(got, "\n") {
		if len(line) > conditionMessageMax+200 {
			t.Errorf("a line of %d bytes: a message was not cut to %d", len(line), conditionMessageMax)
		}
	}
}
