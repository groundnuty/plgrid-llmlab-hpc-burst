package providerctl

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The pending queue's cadence (HBEP-4, The Slurm dialect, The pending queue; Provider status, contention). The status
// loop runs more often than once per poll interval (keeper wake-ups, SyncStatus), so the read keeps its own clock: one
// read per poll interval. The status's contention is rewritten when the aggregates change, and otherwise its read time
// at most once per v1alpha1.ProviderPollInterval, as lastSuccessfulStatusRead is (statusRefresh): a reader judges a
// read stale only after three of those (HBEP-7, Fair yielding, Unknown), so a read time up to one interval old never
// looks stale, and a Provider that reads but finds nothing new is not rewritten at every pass.

// contentionReadDue reports whether the pending-queue read is due at now, the last one having been tried at last
// (zero before the first): one per interval.
func contentionReadDue(last, now time.Time, interval time.Duration) bool {
	return last.IsZero() || now.Sub(last) >= interval
}

// nextContention is the status's contention after a good read that found w at now, given what the status holds
// (prev, nil before the first good read); changed says whether it differs from prev. A read that found the same
// aggregates moves the read time only once it is a ProviderPollInterval old.
func nextContention(prev *v1alpha1.Contention, w provider.Waiting, now time.Time) (*v1alpha1.Contention, bool) {
	next := &v1alpha1.Contention{OthersWaiting: w.Others, ReadTime: metav1.NewTime(now.UTC().Truncate(time.Second))}
	if w.OldestSince != nil {
		t := metav1.NewTime(w.OldestSince.UTC().Truncate(time.Second))
		next.OldestWaitingSince = &t
	}
	if prev == nil || prev.OthersWaiting != next.OthersWaiting || !sameTime(prev.OldestWaitingSince, next.OldestWaitingSince) {
		return next, true
	}
	if now.Sub(prev.ReadTime.Time) >= v1alpha1.ProviderPollInterval {
		return next, true
	}
	return prev, false
}

func sameTime(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(b)
}
