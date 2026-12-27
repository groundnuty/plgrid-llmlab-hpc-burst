package provider

import (
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The pending queue's gate and cadence (HBEP-4, The Slurm dialect, The pending queue; Provider status, contention),
// shared by the Provider's controller and the fake Provider's, so both write the status the same way.

// ContentionUnknowable reports why a Provider with fairShare makes no pending-queue read: its platform's privateData
// is absent (not measured: v1alpha1.ReasonPrivateDataUnknown) or lists jobs (other users' jobs are hidden:
// v1alpha1.ReasonJobsHidden). reason is "" when the read may be made. A hidden queue reads exactly like an empty one,
// so only the measured field tells them apart (HBEP-7, Fair yielding, Unknown).
func ContentionUnknowable(spec v1alpha1.PlatformProfileSpec) (reason, message string) {
	switch {
	case spec.PrivateData == nil:
		return v1alpha1.ReasonPrivateDataUnknown, "the platform's privateData is not measured, so other users' jobs may be hidden: contention is unknown and the fair-share cap is not applied"
	case slices.Contains(spec.PrivateData, "jobs"):
		return v1alpha1.ReasonJobsHidden, "the platform's privateData lists jobs, so other users' jobs are hidden: contention is unknown and the fair-share cap is not applied"
	}
	return "", ""
}

// ContentionReadDue reports whether the pending-queue read is due at now, the last one having been tried at last
// (zero before the first): one per interval. The status loop runs more often than once per poll interval, so the read
// keeps its own clock.
func ContentionReadDue(last, now time.Time, interval time.Duration) bool {
	return last.IsZero() || now.Sub(last) >= interval
}

// NextContention is the status's contention after a good read that found w at now, given what the status holds
// (prev, nil before the first good read); changed says whether it differs from prev. A read that found the same
// aggregates moves the read time only once it is a v1alpha1.ProviderPollInterval old, as lastSuccessfulStatusRead is
// refreshed: a reader judges a read stale only after three of those (HBEP-7, Fair yielding, Unknown), so a read time
// up to one interval old never looks stale, and an unchanged read is not written at every pass.
func NextContention(prev *v1alpha1.Contention, w Waiting, now time.Time) (*v1alpha1.Contention, bool) {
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
