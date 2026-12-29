package providerctl

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// A started job's submission-to-start time is recorded as a queue wait only when it is one: not a queued successor's
// pend, not a requeued job's (its start is a later execution's), and not one with no submission time or a start
// before it (a wait of centuries, or a negative one). A 0 s wait is one. It fails a recorder that writes a requeued
// job's runtime or a zero submission into the Provider's waits (#889's code review).
func TestNoQueueWait(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	start := t0.Add(20 * time.Minute)
	plain := &v1alpha1.Allocation{}
	marked := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{v1alpha1.AnnotationQueuedSuccessor: "p"}}}
	same := t0
	for _, c := range []struct {
		name string
		a    *v1alpha1.Allocation
		job  provider.Job
		want bool // a queue wait
	}{
		{"a wait", plain, provider.Job{SubmitTime: t0, StartTime: &start}, true},
		{"a 0 s wait", plain, provider.Job{SubmitTime: t0, StartTime: &same}, true},
		{"a queued successor's pend", marked, provider.Job{SubmitTime: t0, StartTime: &start}, false},
		{"a requeued job", plain, provider.Job{SubmitTime: t0, StartTime: &start, Requeued: true}, false},
		{"a restarted job", plain, provider.Job{SubmitTime: t0, StartTime: &start, RestartCount: 1}, false},
		{"no submission time", plain, provider.Job{StartTime: &start}, false},
		{"a start before the submission", plain, provider.Job{SubmitTime: start, StartTime: &same}, false},
	} {
		if got := noQueueWait(c.a, c.job) == ""; got != c.want {
			t.Errorf("%s: a queue wait %t, want %t (%q)", c.name, got, c.want, noQueueWait(c.a, c.job))
		}
	}
}
