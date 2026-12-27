package provider

import "time"

// The pending queue's aggregates (HBEP-4, The Slurm dialect, The pending queue; HBEP-7, Fair yielding). A Provider with
// a fair-share cap reads its partition's pending queue once per poll interval and keeps only how many jobs of another
// login wait for a GPU, and since when the oldest of them has waited. A job's user name is compared with the Provider's
// own login in memory and never kept; no job ID or job name is kept either.

// Pending-queue reasons that count as waiting for a GPU: the job is held back by its priority or by the resources
// being in use, not by a limit of its own (a reason such as QOSMaxGRESPerUser says the job's user is at a cap, which a
// courtesy of ours cannot help).
const (
	PendReasonPriority  = "Priority"
	PendReasonResources = "Resources"
)

// PendingJob is one job of a partition's pending queue, as read. It lives only in memory, for WaitingOf.
type PendingJob struct {
	// User is the job's login, compared with the Provider's own and dropped.
	User string
	// GPUs is the job's GPU request.
	GPUs int32
	// Reason is the job's pending reason, as the scheduler gives it.
	Reason string
	// Submitted is when the job was submitted; nil when the scheduler did not say.
	Submitted *time.Time
}

// Waiting is the pending queue's aggregates: how many jobs of another login request a GPU and pend with reason
// Priority or Resources, and the oldest such job's submission time (nil when none has one).
type Waiting struct {
	Others      int32
	OldestSince *time.Time
}

// WaitingOf aggregates a partition's pending jobs for a Provider whose own login is own. A job of the Provider's own
// login is never another user's, whether or not it is one of this controller's (HBEP-7, Fair yielding, open question
// 17 (12)). An empty own counts nothing: with no login to compare, no job can be told apart from ours.
func WaitingOf(jobs []PendingJob, own string) Waiting {
	var w Waiting
	if own == "" {
		return w
	}
	for _, j := range jobs {
		if j.User == "" || j.User == own || j.GPUs <= 0 || (j.Reason != PendReasonPriority && j.Reason != PendReasonResources) {
			continue
		}
		w.Others++
		if j.Submitted != nil && (w.OldestSince == nil || j.Submitted.Before(*w.OldestSince)) {
			t := *j.Submitted
			w.OldestSince = &t
		}
	}
	return w
}
