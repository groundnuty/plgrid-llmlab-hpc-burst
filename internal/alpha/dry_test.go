package alpha

// The stand-in steps of the dry run: a scenario in place of the stack, over a
// fake Slurm in run mode in place of a cluster. Each job is a real local process
// that waits for a release file, so the order of events is the test's, never a
// sleep's; the clock is a manual one, so a one-hour run takes seconds and every
// time is exact. What the stand-in reports (the Instances, the streams) is
// derived from the fake cluster's own job times where a cluster has them. The
// judging path (Run, the verdicts, the recorder, the posts) is the live row's,
// untouched.
//
// A fault names one way the live run could go wrong; every fault must make the
// row fail with its label, or the dry run would pass with its checks gone.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const (
	dryOtherPartition = "dry-other-partition"
	dryWait           = 8 * time.Second
)

// dryFaults lists every fault the stand-in knows, per row family. An unknown
// name stops the run: a typo must not pass as "no fault".
var dryFaults = map[string][]string{
	"handover":   {"cut", "no-stream", "two-restarts", "no-restart", "no-handover", "late-successor", "wrong-partition", "untagged", "unattributed", "adds-helios", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "no-responses", "pend-past-bound", "second-never-started", "second-never-started-late", "second-never-started-unknown", "second-never-started-cut", "second-never-started-late-cut", "second-never-started-no-restart", "second-never-started-not-known"},
	"nooverlap":  {"nocap", "nogap", "noslot", "cut", "no-stream", "late-submit", "untagged", "wrong-partition", "adds-athena", "default-lease", "short-lease", "no-release-when-idle", "duplicate-tag", "extra-allocation", "two-restarts", "no-restart", "pend-past-bound", "second-never-started", "second-never-started-late", "second-never-started-unknown", "second-never-started-cut", "second-never-started-late-cut", "second-never-started-no-restart", "second-never-started-not-known"},
	"betabulk":   {"not-ready", "not-registered", "front-without-bulk", "control-took-bulk", "bulk-never-engaged", "bulk-twice", "counter-unread", "fallback", "control-fallback", "control-under-the-prediction", "control-at-the-prediction", "bulk-at-the-prediction", "bulk-above-the-prediction", "bulk-small-margin", "bulk-past-the-margin", "control-short-reply", "bulk-short-reply", "control-status", "bulk-status", "control-stream-cut", "bulk-stream-cut", "control-stream-short", "bulk-stream-short", "control-few-gaps", "bulk-few-gaps", "control-untimed", "control-cut", "bulk-cut", "invalid-and-cut", "finding-and-cut", "double-unnamed", "double-digest-short", "double-digest-upper", "shim-not-staged", "shim-agent-not-shipped", "shim-engine-not-double", "shim-agent-unread", "unattributed", "no-responses", "untagged", "wrong-partition", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "pend-past-bound"},
	"betakeeper": {"window-too-short", "window-at-the-floor", "not-ready", "relays-unread-before", "relays-unread-after", "keeper-e-low", "controller-relays", "controller-relays-after", "relay-replaced-control", "relay-replaced-serving", "relay-seq-changed", "keeper-e-changed", "not-killed", "outcome-unseen", "outcome-late", "outcome-late-ended", "same-controller", "same-holder", "lease-not-risen", "lease-jumped", "fence-not-followed", "agent-not-reported", "agent-registration-changed", "unreachable", "instance-restarted", "cut", "incomplete", "short-stream", "past-deadline", "opened-after-kill", "outcome-at-90s", "outcome-at-60s", "outcome-in-the-margin", "ended-before-outcome", "ended-before-outcome-and-cut", "front-cut", "front-cuts-unread", "unattributed", "no-responses", "untagged", "wrong-partition", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "pend-past-bound"},
	"betarouter": {"glibc-old-probe", "glibc-old-agent", "glibc-at-the-minimum", "glibc-one-under", "glibc-unread", "not-ready", "no-router-launch", "several-workers", "healthy-zero-at-ready", "healthy-absent-after-restart", "router-refused", "not-serving", "no-envoy", "two-envoys", "not-bare", "wrong-digest", "unread-executable", "no-pin", "no-rate", "bytes-short", "bytes-unfinished", "bytes-router-made", "bytes-no-stream-200", "bytes-no-chat-200", "bytes-past-bound", "control-router-alters", "control-both-refuse", "control-prompt-differs", "control-stream-ending", "control-incomplete", "control-ended-alike", "control-ended-router-only", "control-both-cut", "control-unavailable", "unattributed", "no-responses", "no-restart", "two-restarts", "ladder-climb", "untagged", "wrong-partition", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "pend-past-bound"},
	"nowserve":   {"cut", "short-stream", "past-deadline", "unattributed", "no-responses", "no-restart", "two-restarts", "ladder-instance-rung", "ladder-climb", "wrong-identity", "events-missing", "events-unchecked", "gauge-problem", "not-ready", "untagged", "wrong-partition", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "pend-past-bound", "warm-no-image", "warm-file-missing", "warm-other-digest", "warm-other-file", "warm-unread", "warm-cold-then-retry", "warm-failed-then-retry", "warm-cancel-then-retry", "warm-failed-check", "warm-no-start", "warm-restarted", "warm-unknown-first", "warm-foreign-first", "warm-foreign-three", "warm-foreign-four", "warm-truncated", "rehash-cold", "rehash-unread"},
	"tunnel":     {"short", "cut", "no-rate", "short-rate", "wrong-direction", "untagged", "wrong-partition", "adds-other-cluster", "default-lease", "short-lease", "duplicate-tag", "extra-allocation", "past-deadline", "past-drain", "no-drain-start", "stream-cut-error", "reconnect", "disconnected", "sparse-samples", "late-first-sample", "no-concurrency", "slow-streams", "no-idle-gap", "no-long-stream", "no-back-to-back", "no-load-rate", "slow-start", "no-large", "large-apart", "response-overlap", "no-upload-rate", "no-download-rate", "upload-not-under-load", "pend-past-bound"},
}

type drySteps struct {
	t     *testing.T
	cfg   Config
	clock *fake.Clock
	plat  *fakeslurm.Platform
	sess  *fakeslurm.Session
	batch *slurm.Batch
	root  string
	jobs  int
	// tags in the order they were made, for the observation.
	tags []string
	// held are the IDs of the held duplicate submissions a fault made; they are cancelled at the end.
	held []string
	// untaggedAt is the 1-based position of the tag the fault "untagged" does
	// not write down: the successor's, or the only one of a one-job run.
	untaggedAt int
	// baseline is the baseline row's world of the last run, for a test to read what the sequencer called.
	baseline *dryBaseline
	// watchResets is the count the run reports: a dry run has no watch, so none
	// unless a test sets one.
	watchResets int
}

func newDrySteps(t *testing.T, cfg Config, family string) *drySteps {
	t.Helper()
	known := false
	for _, f := range append([]string{""}, dryFaults[family]...) {
		known = known || f == cfg.DryFault
	}
	if !known {
		t.Fatalf("the dry fault %q is not one of %v", cfg.DryFault, dryFaults[family])
	}
	root := t.TempDir()
	home, scratch := filepath.Join(root, "home"), filepath.Join(root, "scratch")
	for _, d := range []string{home, scratch} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	clock := fake.NewClock(time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC))
	fcfg := fakeslurm.Config{
		Run:        &fakeslurm.RunMode{Root: root},
		Partitions: []fakeslurm.Partition{{Name: cfg.Row.Partition}, {Name: dryOtherPartition}},
	}
	if cfg.Row.QOS != "" {
		// The cap that makes no-overlap what it is (HBEP-7 Test plan: "A fixture
		// without a GPU cap proves nothing here").
		q := fakeslurm.QOS{Name: cfg.Row.QOS, MaxGPUsPerUser: fakeslurm.Cap(1)}
		if cfg.DryFault == "nocap" {
			q.MaxGPUsPerUser = fakeslurm.Cap(8)
		}
		fcfg.QOS = []fakeslurm.QOS{q}
	}
	plat := fakeslurm.New(clock, fcfg)
	d := &drySteps{t: t, cfg: cfg, clock: clock, plat: plat, root: root, untaggedAt: 2}
	if family == "tunnel" || family == "nowserve" || family == "betarouter" || family == "betakeeper" || family == "betabulk" || family == "baseline" || family == "modelserve" || family == "operatorcommands" || family == "servingwindow" || family == "sharedgpu" {
		d.untaggedAt = 1
	}
	d.sess = plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": home, "SCRATCH": scratch}})
	prof := provider.Profile{Name: "dry", Spec: v1alpha1.PlatformProfileSpec{JSONDataParser: "v0.0.42", StagingDir: scratch},
		Partition: v1alpha1.PartitionProfile{Name: cfg.Row.Partition}}
	set := provider.Settings{Provider: "dry", Account: "example-account", Partition: cfg.Row.Partition}
	// A listing is never older than a read: the tests move the clock and the jobs, not the cache.
	d.batch = slurm.NewBatch(d.sess, prof, set, slurm.Options{Clock: &tickClock{c: clock}, PollInterval: time.Nanosecond, BusyInterval: time.Nanosecond})
	t.Cleanup(func() {
		// End whatever is left, then close: a Platform in run mode must be closed.
		for i := 1; i <= d.jobs; i++ {
			_ = os.WriteFile(d.gate(i), nil, 0o600)
		}
		for _, id := range d.held {
			_, _ = d.sess.Run(context.Background(), slurm.Command{Line: "scancel " + id})
		}
		waitJobsFinished(plat)
		if err := plat.Close(); err != nil {
			t.Errorf("the fake cluster did not close cleanly: %v", err)
		}
		noJobShellsLeft(t, root) // every case, every fault: none ends with a job's shell alive (#274)
	})
	return d
}

// slurmTime is a duration as sbatch --time takes it, HH:MM:SS.
func slurmTime(x time.Duration) string {
	return fmt.Sprintf("%02d:%02d:%02d", int(x.Hours()), int(x.Minutes())%60, int(x.Seconds())%60)
}

// deployment is what the stand-in's ModelDeployment holds: the row's plan, or the way a fault departs from it.
// The jobs it submits take their time limit from it, as the controller's Allocations do.
func (d *drySteps) deployment() DeploymentSpec {
	dep := d.cfg.Row.Plan()
	switch d.cfg.DryFault {
	case "adds-helios":
		dep.Providers = append(dep.Providers, ProviderRef{Name: "helios", Cluster: "helios"})
	case "adds-athena":
		dep.Providers = append(dep.Providers, ProviderRef{Name: "athena", Cluster: "athena"})
	case "adds-other-cluster":
		other := "helios"
		if d.cfg.Row.Cluster == "helios" {
			other = "athena"
		}
		dep.Providers = append(dep.Providers, ProviderRef{Name: other, Cluster: other})
	case "default-lease":
		dep.LeaseLimit = 2 * dep.LeaseLimit
	case "short-lease":
		// a lease at the lead: PartitionTooShort on the real controller, which would make no Allocation
		dep.LeaseLimit = d.cfg.Row.Clock().Lead()
	case "no-release-when-idle":
		dep.ReleaseWhenIdle, dep.IdleLimit = false, 0
	}
	return dep
}

func (d *drySteps) gate(n int) string      { return filepath.Join(d.root, fmt.Sprintf("release-%d", n)) }
func (d *drySteps) started(n int) string   { return filepath.Join(d.root, fmt.Sprintf("started-%d", n)) }
func (d *drySteps) now() time.Time         { return d.clock.Now() }
func (d *drySteps) tick(x time.Duration)   { d.clock.Advance(x) }
func (d *drySteps) fault(name string) bool { return d.cfg.DryFault == name }

// gateWrap is the batch script of a job that runs until its release file appears. Before it waits, the shell
// writes its own PID to its started file, renamed into place, so "the job's shell runs" is a file that exists,
// written by that shell (holdForKill waits for it).
func (d *drySteps) gateWrap(n int) string {
	st := d.started(n)
	return fmt.Sprintf("echo $$ > %s.tmp && mv %s.tmp %s; while [ ! -e %s ]; do sleep 0.02; done", st, st, st, d.gate(n))
}

// tag makes an Allocation's job tag the way the controller does and, unless
// the fault says otherwise, writes it down first.
func (d *drySteps) tag(p Plan, name string) string {
	tg := v1alpha1.JobTag("dry", name, types.UID("00000000-0000-4000-8000-"+fmt.Sprintf("%012d", len(d.tags)+1)))
	d.tags = append(d.tags, tg)
	if !d.fault("untagged") || len(d.tags) != d.untaggedAt {
		if err := p.Rec.Tag(tg); err != nil {
			d.t.Fatal(err)
		}
	}
	return tg
}

// submit sends a job that waits for its release file, as the Provider's
// controller would send an Allocation's job, and returns its sequence number and ID.
func (d *drySteps) submit(tag, partition, qos string) (n int, id string) {
	d.t.Helper()
	d.jobs++
	n = d.jobs
	line := fmt.Sprintf("sbatch --parsable --no-requeue --job-name=%s --partition=%s --account=example-account --time=%s --gres=gpu:1 --cpus-per-task=1 --mem=1024 --output=%s --error=%s", tag, partition, slurmTime(d.deployment().LeaseLimit), d.out(n), d.out(n))
	if qos != "" {
		line += " --qos=" + qos
	}
	line += " '--wrap=" + d.gateWrap(n) + "'"
	res, err := d.sess.Run(context.Background(), slurm.Command{Line: line})
	if err != nil || res.ExitCode != 0 {
		d.t.Fatalf("sbatch %q: %v exit %d %s", tag, err, res.ExitCode, res.Stderr)
	}
	id = strings.TrimSpace(strings.SplitN(string(res.Stdout), ";", 2)[0])
	if _, err := strconv.Atoi(id); err != nil {
		d.t.Fatalf("sbatch printed %q", res.Stdout)
	}
	holdForKill(n, d.started(n), func() string { return d.queueView() })
	return n, id
}

// queueView is the fake scheduler's view of the run's jobs as squeue's table gives it (state, and a pending job's reason), for the
// held-at-job marker: a parent that finds no job shell at the hold prints it, so the miss names its cause (the job
// pending, and why, or already ended) rather than leaving an empty log.
func (d *drySteps) queueView() string {
	res, err := d.sess.Run(context.Background(), slurm.Command{Line: "squeue"})
	if err != nil {
		return fmt.Sprintf("squeue: %v", err)
	}
	return fmt.Sprintf("squeue (exit %d):\n%s%s", res.ExitCode, res.Stdout, res.Stderr)
}

// holdEnv makes a dry run hold right after its n-th submission, n being the
// variable's value, with the file held-at-job written in the temp directory,
// until the process is killed: the child of TestADryRunKilledMidJobLeavesNoJobShell
// (leak_test.go) is the one run that sets it. The job has started by then, since
// the fake starts a job within the sbatch that made it eligible. Unset, it does nothing.
const holdEnv = "ALPHA_DRY_HOLD_AT_JOB"

// The hold completes only once the job's own shell has written its started file (gateWrap), so a parent that
// sees held-at-job knows the shell runs: an ordering, not a wait. Until then the child keeps the fake scheduler's
// view (view) in hold-pending, so a job that never starts leaves the parent, at its deadline, the cause: pending,
// and why, or ended. Each file is written to a temporary name and renamed into place, so it is read whole.
func holdForKill(n int, started string, view func() string) {
	if os.Getenv(holdEnv) != strconv.Itoa(n) {
		return
	}
	put := func(name, text string) {
		p := filepath.Join(os.TempDir(), name)
		_ = os.WriteFile(p+".tmp", []byte(text), 0o600)
		_ = os.Rename(p+".tmp", p)
	}
	var last time.Time
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Since(last) >= time.Second {
			put("hold-pending", view())
			last = time.Now()
		}
		time.Sleep(5 * time.Millisecond)
	}
	put("held-at-job", view())
	time.Sleep(time.Hour)
}

// submitHeld is a second submission under a tag that already names a job, held so that it never runs: the
// duplicate a lost reply and a retry can leave on a real cluster.
func (d *drySteps) submitHeld(tag, partition, qos string) string {
	d.t.Helper()
	line := fmt.Sprintf("sbatch --parsable --no-requeue --hold --job-name=%s --partition=%s --account=example-account --time=%s --gres=gpu:1 --cpus-per-task=1 --mem=1024", tag, partition, slurmTime(d.deployment().LeaseLimit))
	if qos != "" {
		line += " --qos=" + qos
	}
	res, err := d.sess.Run(context.Background(), slurm.Command{Line: line + " '--wrap=true'"})
	if err != nil || res.ExitCode != 0 {
		d.t.Fatalf("sbatch --hold %q: %v exit %d %s", tag, err, res.ExitCode, res.Stderr)
	}
	id := strings.TrimSpace(strings.SplitN(string(res.Stdout), ";", 2)[0])
	d.held = append(d.held, id)
	return id
}

// extras applies the faults that add jobs the row does not allow: a held second submission under a tag, or a
// further Allocation.
func (d *drySteps) extras(p Plan, firstTag string) {
	switch d.cfg.DryFault {
	case "duplicate-tag":
		d.submitHeld(firstTag, d.cfg.Row.Partition, d.cfg.Row.QOS)
	case "extra-allocation":
		d.submit(d.tag(p, "extra"), d.cfg.Row.Partition, d.cfg.Row.QOS)
	}
}

func (d *drySteps) waitFor(what string, cond func(provider.Job) bool, id string) provider.Job {
	d.t.Helper()
	deadline := time.Now().Add(dryWait)
	for {
		j, found, err := d.batch.Observe(context.Background(), id)
		if err == nil && found && cond(j) {
			return j
		}
		if time.Now().After(deadline) {
			out, _ := os.ReadFile(d.out(1))
			d.t.Fatalf("timed out after %s waiting for %s (last read: found %t, err %v, state %v, phase %s, source %v; job 1 output %q)", dryWait, what, found, err, j.State, j.Phase, j.Source, out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (d *drySteps) running(id string) provider.Job {
	return d.waitFor("a job to run", func(j provider.Job) bool { return j.StartTime != nil && j.EndTime == nil }, id)
}

// end releases a job's process and waits until the cluster says it ended.
func (d *drySteps) end(n int, id string) provider.Job {
	if err := os.WriteFile(d.gate(n), nil, 0o600); err != nil {
		d.t.Fatal(err)
	}
	return d.waitFor("a job to end", func(j provider.Job) bool { return j.EndTime != nil }, id)
}

func (d *drySteps) pending(id string) {
	d.waitFor("a job to pend", func(j provider.Job) bool { return j.StartTime == nil && j.EndTime == nil }, id)
}

// submitOwner is the owner's own job in the one-job QOS, from another project: it holds the QOS's one GPU until its
// release file appears, as submit's jobs do, and the cleanup writes every release file. It is released by that gate
// and by nothing else, so the run's job pends behind it however long the test stalls: no wall-clock window decides
// whether the slot is busy. Its time limit outlasts the bound by an hour, so the fake clock never ends it.
func (d *drySteps) submitOwner(p Plan) string {
	d.t.Helper()
	d.jobs++
	n := d.jobs
	line := fmt.Sprintf("sbatch --parsable --no-requeue --job-name=owner-other-project-job --partition=%s --qos=%s --account=example-account --time=%s --gres=gpu:1 --cpus-per-task=1 --mem=1024 --output=%s --error=%s '--wrap=%s'",
		d.cfg.Row.Partition, d.cfg.Row.QOS, slurmTime(p.PendingMax+time.Hour), d.out(n), d.out(n), d.gateWrap(n))
	res, err := d.sess.Run(context.Background(), slurm.Command{Line: line})
	if err != nil || res.ExitCode != 0 {
		d.t.Fatalf("the owner's job was not accepted: %v exit %d %s", err, res.ExitCode, res.Stderr)
	}
	id := strings.TrimSpace(strings.SplitN(string(res.Stdout), ";", 2)[0])
	if _, err := strconv.Atoi(id); err != nil {
		d.t.Fatalf("sbatch printed %q", res.Stdout)
	}
	return id
}

// pendPastBound is the fault pend-past-bound: the run's first job cannot start, so the first clock runs out.
// Under a one-job QOS the owner's own job holds its one GPU (the case that matters: the owner's slot is busy),
// and the run's job pends behind it; a partition with no cap has the run's job held, which pends just the same.
// The fake clock then moves to one second before the bound, where the cluster still shows the job pending (the
// run must not give up early), and one second past it, where the run cancels its jobs by their tags, as the
// live scenario's Close does, and reports a NotStartedError. The bound is the live steps' first clock
// (FirstClock): the wait asked for, or for a tunnel row a minute before its deployment's first end when that
// comes first (the science agent's ruling on PR 255), at the row's lease and the live drain window. Both readings are logged with the time since the job's
// submission on the fake clock, for the tests to judge against the bound they asked for, written out in them.
// The owner's job is not the run's to touch.
func (d *drySteps) pendPastBound(p Plan) error {
	tag := d.tag(p, "pre")
	var id string
	if d.cfg.Row.QOS != "" {
		d.running(d.submitOwner(p))
		_, id = d.submit(tag, d.cfg.Row.Partition, d.cfg.Row.QOS)
	} else {
		id = d.submitHeld(tag, d.cfg.Row.Partition, "")
	}
	d.pending(id)
	tm := p.Row.Clock()
	bound, pastEnd := FirstClock(p.Row, p.PendingMax, p.Row.Plan().LeaseLimit.Truncate(time.Minute), DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0))
	began := d.now()
	d.tick(bound - time.Second)
	d.pending(id)
	p.Logf(pendStillPending, d.now().Sub(began))
	d.tick(2 * time.Second)
	if err := d.cancelTag(tag); err != nil {
		return err
	}
	p.Logf(pendCancelled, d.now().Sub(began))
	return &NotStartedError{Bound: bound, PastEnd: pastEnd, StartWait: p.Row.StartWait > 0 && !pastEnd}
}

// cancelTag cancels the live jobs of a tag, as the live scenario's Close does, and waits until the cluster says they ended.
func (d *drySteps) cancelTag(tag string) error {
	jobs, err := d.batch.ListByTag(context.Background(), tag)
	if err != nil {
		return fmt.Errorf("listing the run's jobs by their tag: %w", err)
	}
	var ids []string
	for _, j := range jobs {
		if j.EndTime == nil {
			ids = append(ids, j.ID)
		}
	}
	for _, r := range d.batch.Cancel(context.Background(), ids) {
		if r.Outcome == provider.CancelError {
			return fmt.Errorf("cancelling the run's job by its tag: %w", r.Err)
		}
	}
	for _, jid := range ids {
		d.waitFor("a cancelled job to end", func(j provider.Job) bool { return j.EndTime != nil }, jid)
	}
	return nil
}

// secondNeverStarts is whether the fault is one of a first job that ran and a second that never started. On its own
// the row ends NOT RUN, whatever -late and -unknown say was read of ReplacementLate, which is information and no check;
// -cut and -no-restart add a failure of the first job's part, which then wins (review of PR 284, B3); and -not-known a catch-up that cannot
// tell, which fails a run that judges what it read, whichever job started.
func (d *drySteps) secondNeverStarts() bool {
	return strings.HasPrefix(d.cfg.DryFault, "second-never-started")
}

// firstRanSecondPends runs the first job to its end with a second beside it, held so that it never starts, and
// cancels the second by its tag at the end, as the live scenario's Close does. It returns the tags, the first job's
// start and end, and the drain start: the second job is still waiting at each of them.
func (d *drySteps) firstRanSecondPends(p Plan, qos string) (tags []string, opened, ended, drain time.Time, err error) {
	tag0 := d.tag(p, "pre")
	n0, id0 := d.submit(tag0, d.partitionFor(false), qos)
	opened = *d.running(id0).StartTime
	d.tick(10 * time.Minute)
	tag1 := d.tag(p, "suc")
	id1 := d.submitHeld(tag1, d.cfg.Row.Partition, qos)
	d.pending(id1)
	drain = d.now().Add(time.Minute)
	d.tick(3 * time.Minute)
	ended = *d.end(n0, id0).EndTime
	d.tick(time.Minute)
	d.pending(id1)
	return []string{tag0, tag1}, opened, ended, drain, d.cancelTag(tag1)
}

// errDryNotKnown is what the live flows' catch-up says when it cannot tell (stack.CatchUpResult.Err).
var errDryNotKnown = errors.New("the run's result: whether the watch has caught up with the API is not known")

// secondNotStarted is the error of a second job that never started, with what the fault says was read of ReplacementLate.
func (d *drySteps) secondNotStarted() error {
	switch {
	case strings.Contains(d.cfg.DryFault, "-late"):
		return &SecondNotStartedError{ReplacementLate: LateRaised}
	case d.fault("second-never-started-unknown"):
		return &SecondNotStartedError{ReplacementLate: LateUnknown}
	}
	return &SecondNotStartedError{ReplacementLate: LateNotRaised}
}

func (d *drySteps) handoverSecondNeverStarts(p Plan) (HandoverObs, error) {
	tags, opened, ended, drain, err := d.firstRanSecondPends(p, "")
	if err != nil {
		return HandoverObs{}, err
	}
	streams := []Stream{{ID: "s1", Opened: opened, Ended: drain.Add(time.Minute), Complete: true}, {ID: "s2", Opened: opened.Add(time.Minute), Ended: drain.Add(time.Minute), Complete: true}}
	if strings.HasSuffix(d.cfg.DryFault, "-cut") {
		streams[0].Complete, streams[0].CutBy = false, "tunnel"
	}
	if d.fault("second-never-started-not-known") {
		return HandoverObs{}, notKnownBeside(errDryNotKnown, d.secondNotStarted())
	}
	obs := HandoverObs{Tags: tags, Streams: streams, DrainStart: drain, WorkerRestarts: 1, Responses: 20, Attributed: 20,
		Instances: []InstanceSpan{{Tag: tags[0], ReadyAt: opened, EndedAt: ended}, {Tag: tags[1]}}, Deployment: d.deployment()}
	if d.fault("second-never-started-no-restart") {
		obs.WorkerRestarts = 0
	}
	return obs, d.secondNotStarted()
}

func (d *drySteps) noOverlapSecondNeverStarts(p Plan) (NoOverlapObs, error) {
	tags, opened, _, drain, err := d.firstRanSecondPends(p, d.cfg.Row.QOS)
	if err != nil {
		return NoOverlapObs{}, err
	}
	streams := []Stream{{ID: "s1", Opened: opened, Ended: drain.Add(time.Minute), Complete: true}}
	if strings.HasSuffix(d.cfg.DryFault, "-cut") {
		streams[0].Complete, streams[0].CutBy = false, "tunnel"
	}
	if d.fault("second-never-started-not-known") {
		return NoOverlapObs{}, notKnownBeside(errDryNotKnown, d.secondNotStarted())
	}
	obs := NoOverlapObs{Tags: tags, Streams: streams, DrainStart: drain, NoOverlapSlotSeen: true, WorkerRestarts: 1, Deployment: d.deployment()}
	if d.fault("second-never-started-no-restart") {
		obs.WorkerRestarts = 0
	}
	return obs, d.secondNotStarted()
}

// The two readings pendPastBound logs, each with the time since the job's submission on the fake clock.
const (
	pendStillPending = "stand-in: the job is still pending %s after its submission"
	pendCancelled    = "stand-in: the run's jobs are cancelled by their tags %s after the job's submission"
)

func (d *drySteps) Ledger() Ledger              { return dryLedger{d} }
func (d *drySteps) Close(context.Context) error { return nil }
func (d *drySteps) WatchResets() int            { return d.watchResets }

type dryLedger struct{ d *drySteps }

func (l dryLedger) Jobs(ctx context.Context, tags []string) ([]provider.Job, error) {
	var out []provider.Job
	since := l.d.now().Add(-100 * 24 * time.Hour)
	for _, tg := range tags {
		js, err := l.d.batch.FindByTag(ctx, tg, since)
		if err != nil {
			return nil, err
		}
		out = append(out, js...)
	}
	return out, nil
}

func (d *drySteps) partitionFor(second bool) string {
	if second && d.fault("wrong-partition") {
		return dryOtherPartition
	}
	return d.cfg.Row.Partition
}

func (d *drySteps) Handover(_ context.Context, p Plan) (HandoverObs, error) {
	t := d.t
	if d.fault("pend-past-bound") {
		return HandoverObs{}, d.pendPastBound(p)
	}
	if d.secondNeverStarts() {
		return d.handoverSecondNeverStarts(p)
	}
	tag0 := d.tag(p, "pre")
	n0, id0 := d.submit(tag0, d.partitionFor(false), "")
	j0 := d.running(id0)
	opened := *j0.StartTime
	d.extras(p, tag0)
	d.tick(10 * time.Minute)
	var tag1, id1 string
	var n1 int
	var ready, ended0 time.Time
	if d.fault("late-successor") {
		// Break before make: the predecessor ends, then the successor is made.
		d.tick(5 * time.Minute)
		j := d.end(n0, id0)
		ended0 = *j.EndTime
		d.tick(time.Minute)
		tag1 = d.tag(p, "suc")
		n1, id1 = d.submit(tag1, d.partitionFor(true), "")
		ready = *d.running(id1).StartTime
		_ = n1
	} else {
		tag1 = d.tag(p, "suc")
		n1, id1 = d.submit(tag1, d.partitionFor(true), "")
		j1 := d.running(id1)
		ready = *j1.StartTime
		_ = n1
	}
	drain := d.now().Add(time.Minute)
	d.tick(2 * time.Minute)
	streamEnd := d.now()
	if !d.fault("late-successor") {
		d.tick(time.Minute)
		j := d.end(n0, id0)
		ended0 = *j.EndTime
	}
	streams := []Stream{{ID: "s1", Opened: opened, Ended: streamEnd, Complete: true}, {ID: "s2", Opened: opened.Add(time.Minute), Ended: streamEnd, Complete: true}}
	if d.fault("no-stream") {
		streams = []Stream{{ID: "s1", Opened: opened, Ended: drain.Add(-time.Second), Complete: true}}
	}
	if d.fault("cut") {
		streams[0].Complete, streams[0].CutBy = false, "tunnel"
	}
	obs := HandoverObs{Tags: append([]string(nil), d.tags...), Streams: streams, DrainStart: drain, Handovers: 1, WorkerRestarts: 1, Responses: 20, Attributed: 20,
		Instances: []InstanceSpan{{Tag: tag0, ReadyAt: opened, EndedAt: ended0}, {Tag: tag1, ReadyAt: ready}}, Deployment: d.deployment()}
	switch {
	case d.fault("two-restarts"):
		obs.WorkerRestarts = 2
	case d.fault("no-restart"):
		obs.WorkerRestarts = 0
	case d.fault("no-handover"):
		obs.Handovers = 0
	case d.fault("unattributed"):
		obs.Attributed = 19
	case d.fault("no-responses"):
		obs.Responses, obs.Attributed = 0, 0
	}
	t.Logf("stand-in handover: %d streams, %d Allocations", len(streams), len(d.tags))
	return obs, nil
}

func (d *drySteps) NoOverlap(_ context.Context, p Plan) (NoOverlapObs, error) {
	if d.fault("pend-past-bound") {
		return NoOverlapObs{}, d.pendPastBound(p)
	}
	if d.secondNeverStarts() {
		return d.noOverlapSecondNeverStarts(p)
	}
	tag0 := d.tag(p, "pre")
	n0, id0 := d.submit(tag0, d.partitionFor(false), d.cfg.Row.QOS)
	j0 := d.running(id0)
	opened := *j0.StartTime
	var id1 string
	submitSuccessor := func() {
		tag1 := d.tag(p, "suc")
		_, id1 = d.submit(tag1, d.partitionFor(true), d.cfg.Row.QOS)
	}
	if !d.fault("late-submit") {
		// Queued ahead: accepted at once, it pends on the QOS's GPU cap while the predecessor runs.
		d.tick(time.Minute)
		submitSuccessor()
		if !d.fault("nocap") {
			d.pending(id1)
		}
	}
	d.tick(5 * time.Minute)
	drain := d.now()
	d.tick(30 * time.Second)
	streamEnd := d.now()
	d.tick(10 * time.Second)
	if d.fault("nocap") {
		d.running(id1)
	}
	j0e := d.end(n0, id0)
	_ = j0e
	if d.fault("late-submit") {
		d.tick(time.Minute)
		submitSuccessor()
	}
	j1 := d.running(id1)
	d.tick(20 * time.Second)
	ready := d.now()
	streams := []Stream{{ID: "s1", Opened: opened, Ended: streamEnd, Complete: true}}
	if d.fault("no-stream") {
		streams = []Stream{{ID: "s1", Opened: opened, Ended: drain.Add(-time.Second), Complete: true}}
	}
	if d.fault("cut") {
		streams[0].Complete, streams[0].CutBy = false, "tunnel"
	}
	_ = j1
	// After the successor is up: a further Allocation under the QOS's cap would otherwise take the GPU first.
	d.extras(p, tag0)
	obs := NoOverlapObs{Tags: append([]string(nil), d.tags...), Streams: streams, DrainStart: drain, SuccessorReady: ready, NoOverlapSlotSeen: true, NoReadyTarget: 3, WorkerRestarts: 1, Deployment: d.deployment()}
	switch {
	case d.fault("two-restarts"):
		obs.WorkerRestarts = 2
	case d.fault("no-restart"):
		obs.WorkerRestarts = 0
	case d.fault("nogap"):
		obs.SuccessorReady = drain.Add(-time.Second)
	case d.fault("noslot"):
		obs.NoOverlapSlotSeen = false
	}
	return obs, nil
}

func (d *drySteps) TunnelHour(_ context.Context, p Plan) (TunnelHourObs, error) {
	if d.fault("pend-past-bound") {
		return TunnelHourObs{}, d.pendPastBound(p)
	}
	tag := d.tag(p, "tunnel")
	// The run's only job is the one the wrong-partition fault sends elsewhere.
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	j := d.running(id)
	started := *j.StartTime
	d.extras(p, tag)
	// The Instance becomes ready 20 minutes in, and its proxy registers with frps then (35 minutes under the
	// slow-start variant). The drain starts a drain window before the lease ends.
	startToReady := 20 * time.Minute
	if d.fault("slow-start") {
		startToReady = 35 * time.Minute
	}
	d.tick(startToReady)
	ready := d.now()
	session := ready.Add(-10 * time.Second)
	drain := started.Add(d.deployment().LeaseLimit - (MaxRequestDuration + DrainMargin))

	// The hour, as the stack's scenario would drive it, within the 5-minute deadline: requests back to back, near
	// the deadline; a burst of concurrent streams at 20 tokens a second; an idle stretch with heartbeats only; more
	// requests back to back until the hour is over.
	var reqs []Stream
	at := ready
	// long marks the chains of long requests, the role check 2 is judged on (Stream.Long); the burst's streams have none.
	add := func(id string, length time.Duration, tokens int, long bool) Stream {
		r := Stream{ID: id, Opened: at, Ended: at.Add(length), Complete: true, Tokens: tokens, Long: long}
		reqs = append(reqs, r)
		return r
	}
	length, gap := 280*time.Second, time.Second
	if d.fault("no-long-stream") {
		length = 200 * time.Second
	}
	if d.fault("no-back-to-back") {
		gap = 30 * time.Second
	}
	for i := 0; i < 3; i++ {
		add(fmt.Sprintf("a%d", i), length, 0, true)
		at = at.Add(length + gap)
	}
	burst, rate := ConcurrentStreams, 20
	if d.fault("no-concurrency") {
		burst = 8
	}
	if d.fault("slow-streams") {
		rate = 10
	}
	for i := 0; i < burst; i++ {
		add(fmt.Sprintf("c%d", i), 120*time.Second, 120*rate, false)
	}
	// Large request bodies (issue #224), 0.1 to 0.4 MB, sent while the burst's streams are open: each opens and ends
	// strictly inside the burst's 120 s (at 5, 30, 55 and 80 s, 10 s long: 15 s apart, so they are not a run back to
	// back), at 4 tokens a second, so none is a stream. The body goes in the first 5 s of each request, the response
	// takes the other 5. The fault no-large sends bodies under 0.1 MB, the largest one byte under; large-apart sends
	// them in the first request's time, long before the streams; response-overlap (PR 244, B2) sends each body before the
	// streams open and keeps its response open across their start, so the request is open among the streams and its
	// upload was not.
	bodies := []int{MinLargeBody, 200_000, 300_000, 400_000}
	if d.fault("no-large") {
		bodies = []int{20_000, 40_000, 80_000, MinLargeBody - 1}
	}
	for i, body := range bodies {
		openAt := at.Add(time.Duration(5+25*i) * time.Second)
		if d.fault("large-apart") {
			openAt = ready.Add(time.Duration(30+40*i) * time.Second)
		}
		u := Stream{ID: fmt.Sprintf("u%d", i), Opened: openAt, Ended: openAt.Add(10 * time.Second), Complete: true, Tokens: 40, BodyBytes: body,
			BodyStart: openAt, BodyEnd: openAt.Add(5 * time.Second)}
		if d.fault("response-overlap") {
			// The body is gone 6 s before the streams open and the response ends 40 s after they did.
			u.Opened, u.Ended = at.Add(-time.Duration(30+10*i)*time.Second), at.Add(40*time.Second)
			u.BodyStart, u.BodyEnd = u.Opened, at.Add(-6*time.Second)
		}
		reqs = append(reqs, u)
	}
	at = at.Add(120 * time.Second)
	idle := 3 * time.Minute
	if d.fault("no-idle-gap") {
		idle = 90 * time.Second
	}
	at = at.Add(idle)
	stop := ready.Add(TunnelHour)
	if d.fault("short") {
		stop = ready.Add(40 * time.Minute)
	}
	for i := 0; at.Before(stop); i++ {
		add(fmt.Sprintf("b%d", i), length, 0, true)
		at = at.Add(length + gap)
	}
	if d.fault("past-deadline") {
		reqs = append(reqs, Stream{ID: "long", Opened: ready, Ended: ready.Add(61 * time.Minute), Complete: true})
	}
	if d.fault("cut") {
		reqs[1].Complete, reqs[1].CutBy = false, "tunnel"
	}
	if d.fault("stream-cut-error") {
		reqs[1].Error = "stream_cut"
	}
	// The path rate of each direction, measured with the streams open: the upload carries the request bodies, the
	// download the tokens (S1's token direction, the 16 streams at their rate over the 30 s asked).
	up := PathRate{Direction: DirUpload, OK: true, AskedSeconds: 30, TimedSeconds: 30.1, Bytes: 24 << 20, UnderLoad: true}
	down := PathRate{Direction: DirDownload, OK: true, AskedSeconds: 30, TimedSeconds: 30.2, Bytes: 31 << 20, Tokens: int64(ConcurrentStreams * rate * 30), UnderLoad: true}
	switch {
	case d.fault("no-rate"):
		up.OK, down.OK = false, false
	case d.fault("short-rate"):
		down.TimedSeconds = 20
	case d.fault("wrong-direction"):
		up.Direction = DirDownload
	case d.fault("no-load-rate"):
		down.UnderLoad = false
	case d.fault("upload-not-under-load"):
		up.UnderLoad = false
	}
	rates := []PathRate{up, down}
	switch {
	case d.fault("no-upload-rate"):
		rates = []PathRate{down}
	case d.fault("no-download-rate"):
		rates = []PathRate{up}
	}
	_, end := span(reqs)
	if d.fault("past-drain") {
		drain = ready.Add(30 * time.Minute) // the Instance drained in the middle of the hour
	}

	// A look at the session every minute, from the first request to a minute past the last.
	var samples []TunnelSample
	for t := ready; !t.After(end.Add(time.Minute)); t = t.Add(time.Minute) {
		s := TunnelSample{At: t, LastStart: session, Connected: true}
		switch {
		case d.fault("reconnect") && !t.Before(ready.Add(30*time.Minute)):
			s.LastStart = ready.Add(30 * time.Minute) // frpc logged in again; every request still passed
		case d.fault("disconnected") && t.Equal(ready.Add(20*time.Minute)):
			s.Connected = false
		case d.fault("sparse-samples") && t.After(ready.Add(10*time.Minute)) && t.Before(ready.Add(15*time.Minute)):
			continue
		case d.fault("late-first-sample") && t.Equal(ready):
			continue
		}
		samples = append(samples, s)
	}
	d.tick(end.Add(time.Minute).Sub(ready))
	d.end(n, id)
	obs := TunnelHourObs{Deployment: d.deployment(), Tags: append([]string(nil), d.tags...), Requests: reqs, Samples: samples, DrainStart: drain,
		Rates: rates}
	switch {
	case d.fault("no-drain-start"):
		obs.DrainStart = time.Time{}
	}
	return obs, nil
}

// NowServe is row A over the fake cluster (issue #376): one job, run on the manual clock; what the stack would show is
// stood in for, and the run's end is the job's end once the deployment goes (no requeue: #503). Each fault departs from the
// healthy run in one way that must fail the row, or, for warm-unread, end it NOT RUN.
func (d *drySteps) NowServe(_ context.Context, p Plan) (NowServeObs, error) {
	if d.fault("pend-past-bound") {
		return NowServeObs{}, d.pendPastBound(p)
	}
	tm := p.Row.Clock()
	uid := "00000000-0000-4000-8000-" + fmt.Sprintf("%012d", len(d.tags)+1)
	tag := d.tag(p, "now")
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	j := d.running(id)
	started := *j.StartTime
	d.extras(p, tag)
	d.tick(8 * time.Minute) // a warm start, inside the profile's 12 minutes
	ready := d.now()
	drain := started.Add(d.deployment().LeaseLimit - DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0))
	length := 4 * time.Minute
	if d.fault("past-deadline") {
		length = tm.MaxRequestDuration + time.Second
	}
	stream := Stream{ID: "long", Opened: ready.Add(time.Minute), Ended: ready.Add(time.Minute + length), Complete: true, Tokens: tm.ServeTokens}
	switch {
	case d.fault("cut"):
		stream.Complete, stream.CutBy = false, "tunnel"
	case d.fault("short-stream"):
		stream.Tokens = tm.ServeTokens - 1
	}
	full := strings.Repeat("0123456789abcdef", 4)
	identity := IdentityObs{Read: true, Tag: HBEP3Tag("dry", "now", uid), JobName: j.Name, ExternalName: tag, ObservedTag: tag,
		DeploymentID: full, DisplayLabel: full[:12], IdentityRecord: "id-" + full[:12], RecordDisplayLabel: full[:12], RecordKind: v1alpha1.RecordIdentity}
	if d.fault("wrong-identity") {
		identity.DisplayLabel = full[1:13]
	}
	obs := NowServeObs{Deployment: d.deployment(), ReadyAt: ready, DrainStart: drain, Stream: stream, Rate: 30, Identity: identity,
		Events: ObsCheck{Checked: true}, Gauges: ObsCheck{Checked: true}, WorkerRestarts: 1, Ladder: LadderObs{WorkerRestarts: 1}, Responses: 12, Attributed: 12}
	switch {
	case d.fault("not-ready"):
		obs.ReadyAt = time.Time{}
	case d.fault("unattributed"):
		obs.Attributed = 11
	case d.fault("no-responses"):
		obs.Responses, obs.Attributed = 0, 0
	case d.fault("no-restart"):
		obs.WorkerRestarts = 0
	case d.fault("two-restarts"):
		obs.WorkerRestarts = 2
	case d.fault("ladder-instance-rung"):
		obs.WorkerRestarts, obs.Ladder = 2, LadderObs{WorkerRestarts: 2, InstanceRestarts: 1}
	case d.fault("ladder-climb"):
		obs.WorkerRestarts, obs.Ladder = 2, LadderObs{WorkerRestarts: 2, InstanceRestarts: 2, RestartLoop: true}
	case d.fault("events-missing"):
		obs.Events.Missing = []string{"failing/WorkerRestart regarding Instance dry/now"}
	case d.fault("events-unchecked"):
		obs.Events.Checked = false
	case d.fault("gauge-problem"):
		obs.Gauges.Problems = []string{"hpcburst_instance_generation_tokens_total: 0 series and 1 unknown samples, want it known"}
	}
	obs.Warm = d.warm()
	d.tick(20 * time.Minute) // the worker restart and the rest, before the drain start
	// The deployment goes, and the job ends with it.
	d.tick(time.Minute)
	d.end(n, id)
	obs.Tags = append([]string(nil), d.tags...)
	return obs, nil
}

// dryImageDigest and dryFiles are the dry run's image and the files its identity record lists; dryFiles' last is one the
// stager skips (the dry run's rule, drySkip), which has no line.
var (
	dryImageDigest = "sha256:" + strings.Repeat("5e", 32)
	dryFiles       = []string{"config.json", "model.safetensors", "tokenizer.json", "original/consolidated.pth"}
)

// drySkip is the dry run's skip rule: the last file, as the stage package's rule skips a weight file the engine does not
// load. The live steps pass the stage package's own (stageSkipRule).
func drySkip(files []agentapi.FileDigest, _ string) []bool {
	out := make([]bool, len(files))
	for i, f := range files {
		out[i] = f.Path == "original/consolidated.pth"
	}
	return out
}

// dryForeignLine is the text of a line that is not the agent's, in the dry logs that open with some: invented, and long enough to name a directory.
const dryForeignLine = "slurmstepd: an invented scheduler notice about a directory"

// dryAgentLog is an agent's log of a warm start, written from the reason words and the agent's own messages (the
// constants of nowserve.go, which warmpin_test.go pins): a pre-start line, the start line, the stager's lines in its
// own form, a worker's start, and lines of other work around them. A fault takes a line away, names another digest or
// file in one, or shows a first staging that was not the only attempt.
func (d *drySteps) dryAgentLog() string {
	digest := dryImageDigest
	if d.fault("warm-other-digest") {
		digest = "sha256:" + strings.Repeat("6f", 32)
	}
	restart := 0
	if d.fault("warm-restarted") {
		restart = 1
	}
	var b strings.Builder
	// Lines that are not the agent's before its first (the scheduler's, on Sano; issue #735): two are not evidence against the first execution, so the warm start is
	// still shown, and the text to post says how many; three are the most the check takes (MaxLeadingForeign); four are no log it accounts for. The text of each is
	// invented, so that a test can look for it where it must not be (the text to post) and where it must be (the private record).
	leading := 0
	switch {
	case d.fault("warm-foreign-first"):
		leading = 2
	case d.fault("warm-foreign-three"):
		leading = 3
	case d.fault("warm-foreign-four"):
		leading = 4
	}
	for i := 0; i < leading; i++ {
		b.WriteString(dryForeignLine + "\n")
	}
	b.WriteString("time=2026-11-02T09:00:00Z level=INFO msg=\"host-dialed: listening for the relays\" control=1 serving=2\n")
	if d.fault("warm-unknown-first") {
		// A line of the agent's own that the check was not taught, before its start: no first execution that the log accounts for.
		b.WriteString("time=2026-11-02T09:00:00Z level=INFO msg=\"an agent message nobody listed\"\n")
	}
	if !d.fault("warm-no-start") {
		fmt.Fprintf(&b, "time=2026-11-02T09:00:01Z level=INFO msg=%q version=dry mode=host-dialed cpuArch=x86_64 gpus=1 restartCount=%d\n", AgentStartMsg, restart)
	}
	b.WriteString("time=2026-11-02T09:00:01Z level=INFO msg=registered restartCount=0\n")
	switch {
	case d.fault("warm-cold-then-retry"):
		fmt.Fprintf(&b, "time=2026-11-02T09:00:02Z level=INFO msg=%q tmpDir=$TMPDIR\n", AgentBuildMsg)
	case d.fault("warm-failed-then-retry"):
		fmt.Fprintf(&b, "time=2026-11-02T09:00:02Z level=WARN msg=%q uid=u generation=1 err=\"a download failed\"\n", AgentStageFailMsg)
	case d.fault("warm-cancel-then-retry"):
		fmt.Fprintf(&b, "stage: image %s: %s\n", digest, StagedAlreadyVerified)
	case d.fault("warm-failed-check"):
		fmt.Fprintf(&b, "stage: image %s: %s (the sandbox's manifest does not match <image>): staging it again\n", digest, StagedFailedCheck)
	}
	if !d.fault("warm-no-image") {
		fmt.Fprintf(&b, "stage: image %s: %s\n", digest, StagedAlreadyVerified)
	}
	for i, f := range dryFiles[:3] {
		if d.fault("warm-file-missing") && i == 1 {
			continue
		}
		if d.fault("warm-other-file") && i == 1 {
			f = "model.safetensors.index.json" // another file, with the listed one's name inside it
		}
		fmt.Fprintf(&b, "stage: checkpoint file %s: %s\n", f, StagedPresentMatching)
	}
	// The staging's rehash (issue #575): information the post carries and no check reads, so a cold one or none passes.
	switch {
	case d.fault("rehash-unread"):
	case d.fault("rehash-cold"):
		fmt.Fprintf(&b, "time=2026-11-02T09:00:04Z level=INFO msg=%q uid=u generation=1 files=0 listed=4 bytes=0 ms=0\n", AgentRehashMsg)
	default:
		fmt.Fprintf(&b, "time=2026-11-02T09:00:04Z level=INFO msg=%q uid=u generation=1 files=3 listed=4 bytes=15400000000 ms=11000\n", AgentRehashMsg)
	}
	if !d.fault("warm-truncated") {
		fmt.Fprintf(&b, "time=2026-11-02T09:00:05Z level=INFO msg=%q worker=worker-0 pid=1 generation=1 instanceGeneration=1\n", AgentWorkerMsg)
	}
	b.WriteString("time=2026-11-02T09:00:06Z level=INFO msg=\"worker is serving\" worker=worker-0\n")
	return b.String()
}

// warm is the dry run's warm start as the live steps read it: the image digest, the expected files (the record's less
// the skipped one) and the agent's log.
func (d *drySteps) warm() WarmObs {
	var files []agentapi.FileDigest
	for _, f := range dryFiles {
		files = append(files, agentapi.FileDigest{Path: f, SHA256: strings.Repeat("0", 64)})
	}
	w := WarmObs{ImageDigest: dryImageDigest}
	w.Files, w.Skipped = ExpectedWarmFiles(files, "", drySkip)
	if d.fault("warm-unread") {
		return w
	}
	log := []byte(d.dryAgentLog())
	return w.WithLog(log)
}

func (d *drySteps) out(n int) string { return filepath.Join(d.root, fmt.Sprintf("job-%d.out", n)) }

// tickClock is the manual clock plus one nanosecond for every reading, so that
// the Batch's cached listing is always due: the manual clock alone never moves
// between two reads, and the Batch would serve the first listing for ever.
type tickClock struct {
	c *fake.Clock
	n atomic.Int64
}

func (t *tickClock) Now() time.Time { return t.c.Now().Add(time.Duration(t.n.Add(1))) }

// waitJobsFinished waits until every job's execution is terminal and none of its processes is left (the
// fake's Finished), so that Close never meets a process in the middle of exiting. It waits on that state,
// with a generous deadline; a job that is not finished by then is Close's to report.
func waitJobsFinished(plat *fakeslurm.Platform) {
	deadline := time.Now().Add(dryWait * 4)
	for time.Now().Before(deadline) {
		all := true
		for _, j := range plat.Jobs() {
			all = all && j.Finished
		}
		if all {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
