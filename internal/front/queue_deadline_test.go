package front

import (
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// TestQueueWaitCutByTheFrontDeadline (PR #95 review: Astra B10): with
// maxRequestDuration (5 s) below queueTimeout (60 s), a request waiting for
// a full Instance meets the front's own deadline. It gets an attributed 504
// request_timeout with detail deadline and cutBy front_deadline, not the
// empty 200 of a client that went away.
func TestQueueWaitCutByTheFrontDeadline(t *testing.T) {
	one := int32(1)
	f := newScFix(t, scOpts{
		cfg: func(c *Config) { c.MaxRequestDuration = Duration(5 * time.Second) },
		md:  func(md *v1alpha1.ModelDeployment) { md.Spec.Routing = &v1alpha1.Routing{InstanceCap: &one} },
	})
	holdTheOneSlot(t, f.harness)
	second := scGo(f.harness, errChatBody(scModel, false, "second"))
	errWaitFor(t, "the second request to wait at the front", func() bool { return f.router.Status().Waiting == 1 })
	f.clk.Advance(5 * time.Second)
	resp, body := second.wait(t)
	if resp.StatusCode != 504 {
		t.Fatalf("status %d body %q, want 504 request_timeout", resp.StatusCode, body)
	}
	checkErrorBody(t, body, codeRequestTimeout, "deadline")
	if resp.Header.Get("hpcburst-request-id") == "" || scEmitterOf(resp) != emitterFront {
		t.Errorf("the 504 is not attributed: request id %q emitter %q", resp.Header.Get("hpcburst-request-id"), scEmitterOf(resp))
	}
	rec := f.record(resp.Header.Get("hpcburst-request-id"))
	if rec.CutBy == nil || *rec.CutBy != cutFrontDeadline || rec.Status != 504 {
		t.Errorf("record status %d cutBy %v, want 504 and front_deadline", rec.Status, rec.CutBy)
	}
	// Cut while it waited: it never reached a target, so its record names no provider.
	if rec.Provider != "" {
		t.Errorf("record provider %q: the request reached a target, so the deadline did not cut it while it waited", rec.Provider)
	}
}

// holdTheOneSlot takes the one slot of the deployment's Instance (an InstanceCap of 1) with a reservation from its balancer group, for
// the rest of the test, so the next request waits at the front for it. A first request holding the slot would not do for a test of
// the waiter's deadline: both requests arrive at the same fake time, and a target's deadline is never longer than the front's, so the
// first request's deadline falls due with the waiter's, and the fake clock runs it first. Cut, the first request frees the slot, and the
// router can hand it to the waiter before the waiter's own deadline fires: the waiter then reaches the target and its 504 is the
// target's (TestMetricCutsMoveWithCutBy failed so on CI, 27 Dec 2026). A reservation has no deadline, so nothing frees the slot while
// the clock advances.
func holdTheOneSlot(t *testing.T, h *harness) {
	t.Helper()
	slot, err := h.scGroup(scDep).TryPick("", nil)
	if err != nil {
		t.Fatalf("take the Instance's one slot: %v", err)
	}
	t.Cleanup(slot.Release)
}
