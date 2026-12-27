package slurm_test

// The pending-queue read (HBEP-4, The Slurm dialect, The pending queue) through the real Batch over the fake Slurm,
// whose partition holds jobs of the Provider's own login and of other logins. Every expected count and time is
// worked out by hand from the jobs each case submits.

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const otherPart = "example-other"

type waitRig struct {
	plat  *fakeslurm.Platform
	us    *fakeslurm.Session
	clock *fake.Clock
	batch *slurm.Batch
}

func newWaitRig(t *testing.T, privateData []string) *waitRig {
	t.Helper()
	clock := fake.NewClock(fakeStart)
	plat := fakeslurm.New(clock, fakeslurm.Config{
		Partitions:  []fakeslurm.Partition{{Name: fakePart}, {Name: otherPart}},
		PrivateData: privateData,
	})
	us := plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": fakeHome, "SCRATCH": fakeScratch}})
	settings := provider.Settings{Provider: "example", Account: "example-account", Partition: fakePart}
	batch := slurm.NewBatch(us, exampleProfile(""), settings, slurm.Options{Clock: clock, Login: "example-user"})
	return &waitRig{plat: plat, us: us, clock: clock, batch: batch}
}

// submit submits a job as user on partition with gpus GPUs (0 for none) and, when reason is set, makes it pend for
// that reason. It returns the job's ID.
func (r *waitRig) submit(t *testing.T, user, partition string, gpus int, reason string) int {
	t.Helper()
	s := r.us
	if user != "example-user" {
		s = r.plat.Login(fakeslurm.Login{User: user, Env: map[string]string{"HOME": "/home/" + user}})
	}
	line := "sbatch --parsable --partition=" + partition
	if gpus > 0 {
		line += " --gres=gpu:" + strconv.Itoa(gpus)
	}
	line += " '--wrap=true'"
	res, err := s.Run(context.Background(), slurm.Command{Line: line})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("%s's sbatch: %v, exit %d, %s", user, err, res.ExitCode, res.Stderr)
	}
	id, err := strconv.Atoi(strings.TrimSpace(string(res.Stdout)))
	if err != nil {
		t.Fatalf("sbatch printed %q", res.Stdout)
	}
	if reason != "" {
		if err := r.plat.SetPendingReason(id, reason); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

// Only another login's GPU jobs in the Provider's partition, pending with reason Priority or Resources, count; the
// oldest of them gives the time. The read is one command, of the whole partition's pending queue.
func TestReadWaitingCountsOnlyAnotherLoginsGPUJobsInThePartition(t *testing.T) {
	r := newWaitRig(t, []string{"none"})
	oldest := r.clock.Now()
	r.submit(t, "other-a", fakePart, 1, "Priority") // counts: the oldest, submitted at fakeStart
	r.clock.Advance(10 * time.Minute)
	r.submit(t, "other-b", fakePart, 2, "Resources")         // counts
	r.submit(t, "other-c", fakePart, 1, "QOSMaxGRESPerUser") // the job's own limit: no
	r.submit(t, "other-d", fakePart, 0, "Priority")          // no GPU: no
	r.submit(t, "other-e", otherPart, 1, "Priority")         // another partition: no
	r.submit(t, "example-user", fakePart, 1, "Priority")     // the Provider's own login: no
	r.clock.Advance(51 * time.Minute)
	before := r.plat.Count("squeue")
	w, err := r.batch.ReadWaiting(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if w.Others != 2 {
		t.Errorf("others waiting = %d, want 2 (other-a and other-b)", w.Others)
	}
	if w.OldestSince == nil || !w.OldestSince.Equal(oldest) {
		t.Errorf("oldest = %v, want %v (other-a's submission)", w.OldestSince, oldest)
	}
	if n := r.plat.Count("squeue") - before; n != 1 {
		t.Errorf("%d squeue commands for one read, want 1", n)
	}
	calls := r.plat.Calls()
	last := strings.Join(calls[len(calls)-1].Words, " ")
	if last != "squeue --json --states=PENDING --partition="+fakePart {
		t.Errorf("the read ran %q", last)
	}
}

// With PrivateData listing jobs, the cluster hides other users' jobs: the read sees none of them. A hidden queue reads
// exactly like an empty one, which is why the profile's privateData, not the read, decides whether contention is
// known (HBEP-7, Fair yielding, Unknown).
func TestReadWaitingSeesNothingWhenThePlatformHidesJobs(t *testing.T) {
	r := newWaitRig(t, []string{"jobs", "usage"})
	r.submit(t, "other-a", fakePart, 1, "Priority")
	r.clock.Advance(2 * time.Hour)
	w, err := r.batch.ReadWaiting(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if w.Others != 0 || w.OldestSince != nil {
		t.Errorf("with jobs private, the read gave %+v, want nothing", w)
	}
}

// A failed read is an error, and it leaves the Provider's own listing health alone.
func TestReadWaitingFailureLeavesTheListingHealthAlone(t *testing.T) {
	r := newWaitRig(t, []string{"none"})
	if err := r.batch.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.plat.FailNext(1, slurm.ErrTransport)
	if _, err := r.batch.ReadWaiting(context.Background()); err == nil {
		t.Fatal("a read whose command failed returned no error")
	}
	if h := r.batch.Health(); h.ListingFailed || h.ReadFailures != 0 {
		t.Errorf("health after a failed pending-queue read: %+v, want the listing untouched", h)
	}
}
