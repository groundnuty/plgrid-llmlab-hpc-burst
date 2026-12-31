package lifecycle

import (
	"slices"
	"sort"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The replacement plan (HBEP-7, Handover; open question 2). Every input lives
// in status: the Provider's queue waits (HBEP-4), the ModelDeployment's
// start-to-ready time per class, the Allocation's start and hard end. So a
// restarted controller plans the same time.

// p90Wait is the planning wait of a Provider's observed queue waits (HBEP-7,
// open question 2): with MaxQueueWaits waits or more, their 90th percentile by
// the nearest-rank method, the ceil(0.9 * n)-th smallest (the 18th of 20);
// with fewer, the largest; with none, ok is false. HBEP-7 names the p90 but no
// method; nearest rank picks an observed wait and needs no interpolation.
func p90Wait(waits []v1alpha1.QueueWait) (time.Duration, bool) {
	if len(waits) == 0 {
		return 0, false
	}
	ds := make([]time.Duration, len(waits))
	for i, w := range waits {
		ds[i] = w.Wait()
	}
	slices.Sort(ds)
	if len(ds) < v1alpha1.MaxQueueWaits {
		return ds[len(ds)-1], true
	}
	rank := (9*len(ds) + 9) / 10 // ceil(0.9 * n)
	return ds[rank-1], true
}

// startToReady is the class's last measured start-to-ready time, or 30 min
// until one is measured (HBEP-7, Handover).
func startToReady(md *v1alpha1.ModelDeployment, class v1alpha1.AcceleratorClass) time.Duration {
	for _, s := range md.Status.StartToReady {
		if s.AcceleratorClass == class {
			if d, err := s.Duration.AsDuration(); err == nil {
				return d
			}
		}
	}
	return defaultStartToReady
}

// defaultPlanningWait is a Provider's planning wait while no wait is known on it at all: none recorded, and no started
// Allocation's own (HBEP-7, Handover, When the replacement is submitted; Hedging, The planning wait; the science
// agent's ruling on #834, amended 2026-12-29, which replaced "the primary's start"). A constant for now.
const defaultPlanningWait = time.Hour

// planningWait is a Provider's planning wait, the one definition Handover and hedging read: the p90 of its waits, the
// largest while fewer than 20 are kept, or defaultPlanningWait when none is known. observed is false for the default,
// which hedging never takes for an observed wait (A member's expected start).
func planningWait(waits []v1alpha1.QueueWait) (wait time.Duration, observed bool) {
	if w, ok := p90Wait(waits); ok {
		return w, true
	}
	return defaultPlanningWait, false
}

// replacementTime is when a primary's replacement is created: its drain start minus (the planning wait + the class's
// start-to-ready time + the margin), never before the primary's Allocation started. With no wait known the planning
// wait is the default (planningWait), never the primary's start.
func replacementTime(drainStart, primaryStart time.Time, waits []v1alpha1.QueueWait, s2r, margin time.Duration) time.Time {
	wait, _ := planningWait(waits)
	t := drainStart.Add(-(wait + s2r + margin))
	if t.Before(primaryStart) {
		return primaryStart
	}
	return t
}

// lateAt is when a replacement whose Allocation has not started is late: the
// predecessor's drain start minus the class's start-to-ready time (HBEP-7,
// Handover, lateness). A replacement that starts later cannot be ready before
// the drain starts.
func lateAt(drainStart time.Time, s2r time.Duration) time.Time {
	return drainStart.Add(-s2r)
}

// formatMinutes writes a whole-minute duration as the API keeps it, for
// example "4h0m0s".
func formatMinutes(d time.Duration) v1alpha1.Duration {
	return v1alpha1.Duration(d.Truncate(time.Minute).String())
}

// planningWaits is a Provider's waits as the pass plans from them: those its status records, and the own wait, its
// job's submission to its start, of each started Allocation of the deployment on that Provider whose wait the
// Provider has not yet recorded (status.atProvider.queueWaitRecorded false, and its job not among the status's: one
// recorded and no longer there has aged out of the window). A Provider records a job's wait in a status write of its own, which the pass can see after the
// Allocation's start, so a first deployment on a fresh Provider would otherwise plan from none. Kept to the newest
// MaxQueueWaits by start, as the status keeps them, so an own wait older than all of a full status's (one that has
// aged out) is trimmed again. Not counted: a queued successor's pend, which was behind our own cap, not the scheduler's
// queue (HBEP-7, No-overlap mode; issue #195); a requeued job's, whose start is a later execution's; and a wait with no
// submission time, or a start before it, which would read as centuries (validWait). Such a recorded wait is skipped
// too. A shared Allocation another deployment created, that an Instance of this deployment is on, counts as its own.
func (p *pass) planningWaits(pv *providerView) []v1alpha1.QueueWait {
	var recorded []v1alpha1.QueueWait
	if pv != nil && pv.prov != nil {
		recorded = pv.prov.Status.QueueWaits
	}
	held := map[string]bool{}
	var waits []v1alpha1.QueueWait
	for _, w := range recorded {
		held[w.JobID] = true
		if validWait(w) {
			waits = append(waits, w)
		}
	}
	added := false
	// A shared Allocation another deployment created that an Instance of this one is on (p.foreign; HBEP-259, phase 1)
	// is read as its own is, so every member of a shared Allocation plans its joint replacement from the same waits
	// (jointTime). It is empty for an unshared deployment.
	for _, a := range slices.Concat(orderedValues(p.allocs), orderedValues(p.foreign)) {
		obs := a.Status.AtProvider
		if pv == nil || a.Labels[v1alpha1.LabelProvider] != pv.name || obs.SubmitTime == nil || obs.StartTime == nil || obs.JobID == "" {
			continue
		}
		if held[obs.JobID] || obs.QueueWaitRecorded || a.Annotations[v1alpha1.AnnotationQueuedSuccessor] != "" || obs.Requeued || obs.RestartCount > 0 {
			continue
		}
		w := v1alpha1.QueueWait{JobID: obs.JobID, SubmitTime: *obs.SubmitTime, StartTime: *obs.StartTime}
		if !validWait(w) {
			continue
		}
		held[obs.JobID], added = true, true
		waits = append(waits, w)
	}
	if !added {
		return waits
	}
	sort.SliceStable(waits, func(i, j int) bool {
		if !waits[i].StartTime.Equal(&waits[j].StartTime) {
			return waits[i].StartTime.Before(&waits[j].StartTime)
		}
		return waits[i].JobID < waits[j].JobID
	})
	if len(waits) > v1alpha1.MaxQueueWaits {
		waits = waits[len(waits)-v1alpha1.MaxQueueWaits:]
	}
	return waits
}

// orderedValues are a map's values in its keys' order.
func orderedValues(m map[string]*v1alpha1.Allocation) []*v1alpha1.Allocation {
	out := make([]*v1alpha1.Allocation, 0, len(m))
	for _, k := range orderedKeys(m) {
		out = append(out, m[k])
	}
	return out
}

// validWait reports whether a wait reads as one: a submission time set, and a start not before it.
func validWait(w v1alpha1.QueueWait) bool {
	return !w.SubmitTime.IsZero() && !w.StartTime.IsZero() && !w.StartTime.Before(&w.SubmitTime)
}
