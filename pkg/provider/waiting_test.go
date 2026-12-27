package provider

import (
	"testing"
	"time"
)

// WaitingOf counts only another login's GPU jobs pending with reason Priority or Resources, and keeps the oldest
// submission among them. Every expected value is written out by hand.
func TestWaitingOfCountsOnlyAnotherLoginsGPUJobsWaitingOnPriorityOrResources(t *testing.T) {
	at := func(m int) *time.Time {
		t := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC).Add(time.Duration(m) * time.Minute)
		return &t
	}
	jobs := []PendingJob{
		{User: "other1", GPUs: 1, Reason: "Priority", Submitted: at(-61)},           // counts, the oldest
		{User: "other2", GPUs: 2, Reason: "Resources", Submitted: at(-10)},          // counts
		{User: "other3", GPUs: 1, Reason: "QOSMaxGRESPerUser", Submitted: at(-500)}, // its own cap: not ours to help
		{User: "other4", GPUs: 0, Reason: "Priority", Submitted: at(-400)},          // no GPU
		{User: "us", GPUs: 1, Reason: "Priority", Submitted: at(-300)},              // the Provider's own login, ours or not
		{User: "", GPUs: 1, Reason: "Priority", Submitted: at(-200)},                // no login read: never another user's
		{User: "other5", GPUs: 1, Reason: "Priority"},                               // counts, no submission time
	}
	w := WaitingOf(jobs, "us")
	if w.Others != 3 {
		t.Errorf("others waiting = %d, want 3 (other1, other2, other5)", w.Others)
	}
	if w.OldestSince == nil || !w.OldestSince.Equal(*at(-61)) {
		t.Errorf("oldest = %v, want %v (other1's)", w.OldestSince, *at(-61))
	}
	if w := WaitingOf(jobs, ""); w.Others != 0 || w.OldestSince != nil {
		t.Errorf("with no own login: %+v, want nothing counted", w)
	}
	if w := WaitingOf(nil, "us"); w.Others != 0 || w.OldestSince != nil {
		t.Errorf("an empty queue: %+v, want nothing", w)
	}
}
