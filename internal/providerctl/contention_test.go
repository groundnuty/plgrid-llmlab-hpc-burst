package providerctl

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// One read per poll interval, the first at once.
func TestContentionReadIsDueOncePerInterval(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name      string
		last, now time.Time
		want      bool
	}{
		{"the first read", time.Time{}, t0, true},
		{"29 s after the last", t0, t0.Add(29 * time.Second), false},
		{"30 s after the last", t0, t0.Add(30 * time.Second), true},
	} {
		if got := contentionReadDue(c.last, c.now, 30*time.Second); got != c.want {
			t.Errorf("%s: due = %v, want %v", c.name, got, c.want)
		}
	}
}

// The status's contention changes when the aggregates change; with the same aggregates, its read time moves only
// once a minute (ProviderPollInterval), so an unchanged read is not written at every pass and a written read time is
// never more than a minute behind the last good read. The times are literals.
func TestContentionIsRewrittenOnAChangeOrOnceAMinute(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	oldest := t0.Add(-61 * time.Minute)
	w := provider.Waiting{Others: 2, OldestSince: &oldest}
	first, changed := nextContention(nil, w, t0)
	if !changed || first.OthersWaiting != 2 || first.OldestWaitingSince == nil || !first.OldestWaitingSince.Equal(&metav1.Time{Time: oldest}) || !first.ReadTime.Equal(&metav1.Time{Time: t0}) {
		t.Fatalf("the first read: %+v changed %v, want 2 waiting since %v, read at %v", first, changed, oldest, t0)
	}
	if next, changed := nextContention(first, w, t0.Add(59*time.Second)); changed || next != first {
		t.Errorf("the same read 59 s later: changed %v, %+v; want the status kept", changed, next)
	}
	if next, changed := nextContention(first, w, t0.Add(time.Minute)); !changed || !next.ReadTime.Equal(&metav1.Time{Time: t0.Add(time.Minute)}) {
		t.Errorf("the same read a minute later: changed %v, %+v; want the read time moved", changed, next)
	}
	fewer := provider.Waiting{Others: 1, OldestSince: &oldest}
	if next, changed := nextContention(first, fewer, t0.Add(5*time.Second)); !changed || next.OthersWaiting != 1 {
		t.Errorf("one fewer waiting 5 s later: changed %v, %+v; want it written", changed, next)
	}
	if next, changed := nextContention(first, provider.Waiting{}, t0.Add(5*time.Second)); !changed || next.OthersWaiting != 0 || next.OldestWaitingSince != nil {
		t.Errorf("nobody waiting 5 s later: changed %v, %+v; want it written with no oldest time", changed, next)
	}
	var none *v1alpha1.Contention
	if _, changed := nextContention(none, provider.Waiting{}, t0); !changed {
		t.Error("the first read finding nobody: want it written, so the read time shows a good read")
	}
}
