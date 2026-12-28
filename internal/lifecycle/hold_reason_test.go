package lifecycle

// The crash-loop hold's record keeps why the Instance failed (HBEP-7, The crash-loop hold, Kept and lifted, as amended
// by #881): its end message and each of its conditions that is not True when it ends, each message cut to 4 KiB.

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// endedConditions is the ended Instance's conditions that are not True, as the record keeps them.
func endedConditions(in *v1alpha1.Instance) []holdCondition {
	var out []holdCondition
	for _, c := range in.Status.Conditions {
		if c.Status != metav1.ConditionTrue {
			out = append(out, holdCondition{Type: c.Type, Status: c.Status, Reason: c.Reason, Message: cutHoldMessage(c.Message)})
		}
	}
	return out
}

// holdDataOf decodes each of md's hold records.
func holdDataOf(t *testing.T, rg *rig) []holdData {
	t.Helper()
	var out []holdData
	for _, rec := range holdRecords(rg) {
		var d holdData
		if err := json.Unmarshal(rec.Data.Raw, &d); err != nil {
			t.Fatalf("record %s's data: %v", rec.Name, err)
		}
		out = append(out, d)
	}
	return out
}

// A failed first qualification: the record keeps the end message and the failed Qualified condition, its reason Failed
// and its message the check's, which the Instance itself carried; no condition that was True is kept. It is read after
// the Instance is deleted, as an operator would.
func TestHoldTheRecordKeepsAFailedQualificationsReason(t *testing.T) {
	rg, failed, _ := holdAfterFailedQualification(t)
	in := rg.instance(failed)
	var qualified *metav1.Condition
	for i := range in.Status.Conditions {
		if in.Status.Conditions[i].Type == v1alpha1.ConditionQualified {
			qualified = &in.Status.Conditions[i]
		}
	}
	if qualified == nil || qualified.Status != metav1.ConditionFalse || qualified.Message == "" {
		t.Fatalf("the failed Instance's Qualified condition is %+v; the row needs a failed one with a message", qualified)
	}
	want := endedConditions(in)
	if err := rg.c.Delete(rg.ctx, in); err != nil {
		t.Fatal(err)
	}
	recs := holdDataOf(t, rg)
	if len(recs) != 1 {
		t.Fatalf("%d hold records, want 1", len(recs))
	}
	d := recs[0]
	if d.EndMessage != qualified.Message {
		t.Errorf("the record's end message %q, want the failed check's %q", d.EndMessage, qualified.Message)
	}
	var kept *holdCondition
	for i := range d.Conditions {
		if d.Conditions[i].Status == metav1.ConditionTrue {
			t.Errorf("the record keeps a True condition: %+v", d.Conditions[i])
		}
		if d.Conditions[i].Type == v1alpha1.ConditionQualified {
			kept = &d.Conditions[i]
		}
	}
	if kept == nil || kept.Status != metav1.ConditionFalse || kept.Reason != v1alpha1.ReasonFailed || kept.Message != qualified.Message {
		t.Errorf("the record's Qualified condition is %+v, want False/%s with the check's message %q", kept, v1alpha1.ReasonFailed, qualified.Message)
	}
	if !reflect.DeepEqual(d.Conditions, want) {
		t.Errorf("the record's conditions\n%+v\nwant the ended Instance's that are not True\n%+v", d.Conditions, want)
	}
}

// A RestartLoop: the record keeps the end message, the ladder's, and the Instance's conditions that are not True.
func TestHoldTheRecordKeepsARestartLoopsReason(t *testing.T) {
	rg, in, alloc := healthRig(t, func() afake.Engine { return afake.Engine{} })
	ag := rg.agentOf(alloc).agent
	for k := 0; k < 5; k++ {
		starts := len(ag.Starts())
		ag.CrashWorker(healthWorker, 1)
		healthUntilEvent(rg, in.Name, k, 3*time.Minute, startTick)
		if k < 4 {
			for len(ag.Starts()) == starts {
				startStep(rg, "md", startTick)
			}
		}
	}
	startUntil(rg, "md", 3*time.Minute, "the Instance ended", func() bool { return ended(rg.instance(in.Name)) })
	if r := rg.instance(in.Name).Status.EndReason; r != v1alpha1.ReasonRestartLoop {
		t.Fatalf("the Instance ended %q, want RestartLoop", r)
	}
	var healthy *metav1.Condition
	for _, c := range rg.instance(in.Name).Status.Conditions {
		if c.Type == v1alpha1.ConditionHealthy {
			c := c
			healthy = &c
		}
	}
	recs := holdDataOf(t, rg)
	if len(recs) != 1 {
		t.Fatalf("%d hold records, want 1", len(recs))
	}
	d := recs[0]
	if d.EndMessage == "" || healthy == nil || d.EndMessage != healthy.Message {
		t.Errorf("the record's end message %q, want the end's, which its Healthy condition carries (%+v)", d.EndMessage, healthy)
	}
	// The ladder's restarts each set Healthy False with their own signal; the record keeps the end's, the one the
	// ended Instance shows, and exactly its other conditions that are not True.
	if want := endedConditions(rg.instance(in.Name)); !reflect.DeepEqual(d.Conditions, want) {
		t.Errorf("the record's conditions\n%+v\nwant the ended Instance's that are not True\n%+v", d.Conditions, want)
	}
	var kept *holdCondition
	for i := range d.Conditions {
		if d.Conditions[i].Type == v1alpha1.ConditionHealthy {
			kept = &d.Conditions[i]
		}
	}
	if kept == nil || kept.Reason != v1alpha1.ReasonRestartLoop || kept.Message != d.EndMessage {
		t.Errorf("the record's Healthy condition is %+v, want the end's: RestartLoop with the end message", kept)
	}
}

// Each message is cut to 4 KiB on a character boundary, ending "…"; a short one is kept whole; True conditions are left
// out, and the rest keep their stored order.
func TestHoldMessagesAreCutAt4KiB(t *testing.T) {
	if got := cutHoldMessage("short"); got != "short" {
		t.Errorf("a short message: %q", got)
	}
	exact := strings.Repeat("a", holdMessageMax)
	if got := cutHoldMessage(exact); got != exact {
		t.Errorf("a message of exactly %d bytes was cut", holdMessageMax)
	}
	long := strings.Repeat("ą", holdMessageMax) // two bytes each, so the cut can fall inside one
	got := cutHoldMessage(long)
	if len(got) > holdMessageMax || !utf8.ValidString(got) || !strings.HasSuffix(got, "…") || !strings.HasPrefix(long, strings.TrimSuffix(got, "…")) {
		t.Errorf("a long message cut to %d bytes, valid %v, ends with … %v: want at most %d, valid, a prefix ending with …", len(got), utf8.ValidString(got), strings.HasSuffix(got, "…"), holdMessageMax)
	}
	in := &v1alpha1.Instance{Status: v1alpha1.InstanceStatus{Conditions: []metav1.Condition{
		{Type: v1alpha1.ConditionVerified, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonPassed, Message: "ok"},
		{Type: v1alpha1.ConditionQualified, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonFailed, Message: long},
		{Type: v1alpha1.ConditionTunnelConnected, Status: metav1.ConditionUnknown, Reason: "ProxyListUnreadable", Message: "unknown"},
	}}}
	cs := holdConditionsOf(in, v1alpha1.ReasonDrained, "")
	if len(cs) != 2 || cs[0].Type != v1alpha1.ConditionQualified || cs[1].Type != v1alpha1.ConditionTunnelConnected || len(cs[0].Message) > holdMessageMax {
		t.Errorf("conditions kept on a clean end: %+v; want Qualified (cut) then TunnelConnected, no Verified, no Healthy added", cs)
	}
	// A failed end applies its own Healthy, replacing an earlier restart's.
	in.Status.Conditions = append(in.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionHealthy, Status: metav1.ConditionFalse, Reason: "PartExited", Message: "an earlier restart"})
	cs = holdConditionsOf(in, v1alpha1.ReasonRestartLoop, "the ladder is spent")
	var healthy *holdCondition
	for i := range cs {
		if cs[i].Type == v1alpha1.ConditionHealthy {
			healthy = &cs[i]
		}
	}
	if healthy == nil || healthy.Reason != v1alpha1.ReasonRestartLoop || healthy.Message != "the ladder is spent" {
		t.Errorf("Healthy kept on a failed end: %+v; want the end's, not the earlier restart's", healthy)
	}
	if in.Status.Conditions[len(in.Status.Conditions)-1].Reason != "PartExited" {
		t.Error("holdConditionsOf changed the Instance's own conditions")
	}
}
