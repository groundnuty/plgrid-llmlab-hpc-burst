package lifecycle

// A worker's read error leaves no stale Verified (#834: the science agent's ruling of 28 Dec 2026, a bug fix). On an
// Instance of two workers, a worker's failed verdict sets the Instance's Verified False (workerVerifiedResult), and a
// read error is retried by restarting that worker alone (failedVerification, causeError). When the worker verifies
// again and the Instance serves, its conditions must reflect that: Verified True, not the read error's False.

import (
	"sync/atomic"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// Two workers verify and the Instance is ready (verifications 1 and 2). worker-1 then crashes; its next verification
// (3) is a read error, so worker-1 restarts again, verifies (4) and warms up, and the Instance serves on both. Its
// Verified must then be True.
func TestAWorkersReadErrorLeavesNoStaleVerified(t *testing.T) {
	var calls atomic.Int32
	e := afake.Engine{Verify: func(i agentapi.DesiredInstance, r agentapi.VerifyRequest) agentapi.VerifyResult {
		if calls.Add(1) == 3 {
			return agentapi.VerifyResult{Error: "reading the engine's settings timed out"}
		}
		return afake.DefaultVerify(i, r)
	}}
	rg, ag := twoWorkersRigWith(t, e, nil)
	startUntil(rg, "md", 10*time.Minute, "the Instance ready on both workers", func() bool {
		ins := rg.instances("md")
		return len(ins) == 1 && ins[0].Status.Phase == v1alpha1.InstanceReady && isTrue(ins[0].Status.Conditions, v1alpha1.ConditionVerified)
	})
	name := rg.instances("md")[0].Name
	if n := calls.Load(); n != 2 {
		t.Fatalf("%d verifications before the crash, want the two workers' 2", n)
	}
	ag.CrashWorker("worker-1", 1)
	// Stepped by hand, so that every moment is looked at and none stops the row: the first moment a ready Instance shows
	// a Verified that is not True, and its Verified once worker-1 has verified again and the Instance serves on both.
	var firstAt time.Time
	var first metav1.Condition
	end := rg.clock.Now().Add(10 * time.Minute)
	for {
		rg.clock.Advance(startTick)
		rg.Step()
		in := rg.instance(name)
		if ended(in) {
			t.Fatalf("the Instance ended %q: the row needs it serving", in.Status.EndReason)
		}
		c := apimeta.FindStatusCondition(in.Status.Conditions, v1alpha1.ConditionVerified)
		if in.Status.Phase == v1alpha1.InstanceReady && (c == nil || c.Status != metav1.ConditionTrue) && firstAt.IsZero() {
			firstAt = rg.clock.Now()
			if c != nil {
				first = *c
			}
		}
		if calls.Load() >= 4 && in.Status.Phase == v1alpha1.InstanceReady && isTrue(in.Status.Conditions, v1alpha1.ConditionHealthy) {
			break
		}
		if !rg.clock.Now().Before(end) {
			t.Fatalf("worker-1 not back by %s (%d verifications)", rg.clock.Now().Format(time.TimeOnly), calls.Load())
		}
	}
	if !firstAt.IsZero() {
		t.Errorf("at %s the ready Instance showed Verified %s/%s %q: a worker's retried read error is not a verdict on the Instance, whose own conditions stay True (HBEP-7, Several workers)",
			firstAt.Format(time.TimeOnly), first.Status, first.Reason, first.Message)
	}
	got := rg.instance(name)
	if c := apimeta.FindStatusCondition(got.Status.Conditions, v1alpha1.ConditionVerified); c == nil || c.Status != metav1.ConditionTrue {
		var status, reason, msg string
		if c != nil {
			status, reason, msg = string(c.Status), c.Reason, c.Message
		}
		t.Errorf("at %s worker-1 has verified again (verification 4) and the Instance serves on both workers, but its Verified is still %s/%s %q: a stale failure",
			rg.clock.Now().Format(time.TimeOnly), status, reason, msg)
	}
}
