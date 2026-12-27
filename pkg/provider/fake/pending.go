package fake

import (
	"context"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The partition's pending queue as the fake Slurm holds it (HBEP-4, The Slurm dialect, The pending queue): jobs of
// other logins, and of the Provider's own, that a Provider with a fair-share cap reads as counts. The fake's own
// jobs are this controller's and are never in it; a job of the same login that is not this controller's is one with
// User set to the Provider's login.

// FakeLogin is the fake Provider's own login, which a pending job of the same login names.
const FakeLogin = "example-user"

// pendingQueue is the pending jobs a test put in the partition, and the read's fault.
type pendingQueue struct {
	jobs []provider.PendingJob
	err  error
}

// SetPending replaces the partition's pending jobs of other logins (and of the Provider's own login that are not this
// controller's). Each keeps its user, GPU request, reason and submission time; ReadWaiting keeps only their counts.
func (b *Batch) SetPending(jobs ...provider.PendingJob) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pending.jobs = append([]provider.PendingJob(nil), jobs...)
}

// FailPendingReads makes every pending-queue read fail with err until it is called again with nil. The queue listing
// (Poll) is unaffected: contention that can't be read is unknown, not a fault of the Provider.
func (b *Batch) FailPendingReads(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pending.err = err
}

// ReadWaiting reads the partition's pending queue as Batch.ReadWaiting of the Slurm dialect does: one command, logged
// as op "squeue-pending", and only the aggregates come back.
func (b *Batch) ReadWaiting(_ context.Context) (provider.Waiting, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.log("squeue-pending")
	if b.pending.err != nil {
		return provider.Waiting{}, b.pending.err
	}
	return provider.WaitingOf(b.pending.jobs, FakeLogin), nil
}

// PendingSince is a helper for tests: a GPU job of user, pending for reason since at.
func PendingSince(user string, gpus int32, reason string, at time.Time) provider.PendingJob {
	t := at
	return provider.PendingJob{User: user, GPUs: gpus, Reason: reason, Submitted: &t}
}
