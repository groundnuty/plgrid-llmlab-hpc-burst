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
	return newWaitRigWith(t, fakeslurm.Config{PrivateData: privateData})
}

// newWaitRigWith is newWaitRig over a fake configured as cfg (its two partitions set here).
func newWaitRigWith(t *testing.T, cfg fakeslurm.Config) *waitRig {
	t.Helper()
	clock := fake.NewClock(fakeStart)
	cfg.Partitions = []fakeslurm.Partition{{Name: fakePart}, {Name: otherPart}}
	plat := fakeslurm.New(clock, cfg)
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
	if last != "squeue --json=v0.0.42 --states=PENDING --partition="+fakePart {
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

// On Slurm 23.11 (the fake's Athena mode) squeue --json applies neither --states nor --partition: the read filters on its
// side, so another partition's waiter is still not counted.
func TestReadWaitingFiltersOnOurSideWhereSqueueDoesNot(t *testing.T) {
	r := newWaitRigWith(t, fakeslurm.Config{PrivateData: []string{"none"}, NotListed: fakeslurm.NotListedAthena})
	oldest := r.clock.Now()
	r.submit(t, "other-a", fakePart, 1, "Priority")
	r.submit(t, "other-e", otherPart, 1, "Priority") // listed by 23.11's --json, dropped by the read
	r.clock.Advance(61 * time.Minute)
	w, err := r.batch.ReadWaiting(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if w.Others != 1 || w.OldestSince == nil || !w.OldestSince.Equal(oldest) {
		t.Errorf("read %+v, want other-a alone, since %v: another partition's job is filtered on our side", w, oldest)
	}
}

// replyRunner answers every command with one fixed squeue reply.
type replyRunner struct{ out []byte }

func (r replyRunner) Run(context.Context, slurm.Command) (slurm.Result, error) {
	return slurm.Result{Stdout: r.out}, nil
}
func (r replyRunner) Generation() uint64 { return 1 }

// A reply whose jobs a 23.11 squeue left unfiltered: one waiter that counts, a job that has left PENDING (cancelled,
// still listed until MinJobAge) whose reason still reads Priority, a held job whose reason reads Priority, and one of
// another partition. Only the first counts.
func TestReadWaitingDropsJobsThatAreNotPendingHeldOrElsewhere(t *testing.T) {
	job := func(id int, user, state, partition string, hold bool, prio int64) string {
		return `{"job_id":` + strconv.Itoa(id) + `,"name":"x","user_name":"` + user + `","job_state":["` + state + `"],"state_reason":"Priority",` +
			`"hold":` + strconv.FormatBool(hold) + `,"priority":{"set":true,"infinite":false,"number":` + strconv.FormatInt(prio, 10) + `},` +
			`"partition":"` + partition + `","tres_req_str":"cpu=1,gres/gpu=1","submit_time":{"set":true,"infinite":false,"number":` +
			strconv.FormatInt(fakeStart.Add(-time.Duration(id)*time.Minute).Unix(), 10) + `}}`
	}
	reply := `{"jobs":[` + strings.Join([]string{
		job(10, "other-a", "PENDING", fakePart, false, 1000),
		job(500, "other-b", "CANCELLED", fakePart, false, 1000),
		job(400, "other-c", "PENDING", fakePart, true, 0),
		job(300, "other-d", "PENDING", otherPart, false, 1000),
	}, ",") + `],"meta":{"plugin":{"data_parser":"data_parser/v0.0.42"}},"errors":[]}`
	settings := provider.Settings{Provider: "example", Account: "example-account", Partition: fakePart}
	b := slurm.NewBatch(replyRunner{out: []byte(reply)}, exampleProfile(""), settings, slurm.Options{Clock: fake.NewClock(fakeStart), Login: "example-user"})
	w, err := b.ReadWaiting(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := fakeStart.Add(-10 * time.Minute); w.Others != 1 || w.OldestSince == nil || !w.OldestSince.Equal(want) {
		t.Errorf("read %+v, want other-a alone, since %v", w, want)
	}
}
