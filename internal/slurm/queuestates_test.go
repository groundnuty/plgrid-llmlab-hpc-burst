package slurm_test

// Batch.QueueStates (hpcburst can-submit, #834) over the fake Slurm. The fake cannot list a base state the plugin does
// not know, so the runner below rewrites the state of the jobs it is told to in squeue's reply; the rest of the listing
// is the fake's own. Expected values are written out from the design: Queue fails the whole listing on one job it can
// give no phase (HBEP-4, Phases: any other base state, or none, is an error), and QueueStates reads the states and
// nothing else.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// stateRunner lists the named jobs in the given state, whatever the fake holds.
type stateRunner struct {
	*fakeslurm.Session
	t      *testing.T
	states map[string][]string
}

func (r *stateRunner) Run(ctx context.Context, cmd slurm.Command) (slurm.Result, error) {
	res, err := r.Session.Run(ctx, cmd)
	if err != nil || !strings.HasPrefix(cmd.Line, "squeue ") {
		return res, err
	}
	var doc map[string]any
	if err := json.Unmarshal(res.Stdout, &doc); err != nil {
		r.t.Fatalf("the fake's squeue reply is not JSON: %v", err)
	}
	for _, j := range doc["jobs"].([]any) {
		job := j.(map[string]any)
		if st, ok := r.states[job["name"].(string)]; ok {
			l := make([]any, len(st))
			for i, s := range st {
				l[i] = s
			}
			job["job_state"] = l
		}
	}
	out, err := json.Marshal(doc)
	if err != nil {
		r.t.Fatal(err)
	}
	res.Stdout = out
	return res, nil
}

type stateRig struct {
	batch *slurm.Batch
	plat  *fakeslurm.Platform
	run   *stateRunner
}

func newStateRig(t *testing.T, names ...string) *stateRig {
	t.Helper()
	clock := fake.NewClock(fakeStart)
	plat := fakeslurm.New(clock, fakeslurm.Config{Partitions: []fakeslurm.Partition{{Name: fakePart}}})
	sess := plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": fakeHome, "SCRATCH": fakeScratch}})
	r := &stateRunner{Session: sess, t: t, states: map[string][]string{}}
	for _, n := range names {
		res, err := sess.Run(context.Background(), slurm.Command{Line: "sbatch --parsable --job-name=" + n + " --partition=" + fakePart + " --wrap=true"})
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("sbatch %s: %v %d %s", n, err, res.ExitCode, res.Stderr)
		}
		id, err := strconv.Atoi(strings.TrimSpace(string(res.Stdout)))
		if err != nil {
			t.Fatal(err)
		}
		if err := plat.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	settings := provider.Settings{Provider: "example", Account: "example-account", Partition: fakePart}
	return &stateRig{batch: slurm.NewBatch(r, exampleProfile("$SCRATCH/stage"), settings, slurm.Options{Clock: clock}), plat: plat, run: r}
}

// A foreign job in a base state the plugin has no phase for fails Queue as before, and QueueStates returns it beside the
// running job, each with the scheduler's own state.
func TestQueueStatesSurvivesAJobQueueCannotRead(t *testing.T) {
	for _, st := range [][]string{{"SPECIAL_EXIT"}, {"RESIZING"}, {"STAGE_OUT"}, {"special_exit", "requeue_hold"}, {}} {
		t.Run(fmt.Sprintf("state %v", st), func(t *testing.T) {
			r := newStateRig(t, "hb-example-0123456789ab", "somebody-elses")
			r.run.states["somebody-elses"] = st
			if _, err := r.batch.Queue(context.Background()); err == nil {
				t.Fatalf("Queue read a listing with a job in state %v: it is to fail, as it always did", st)
			}
			got, err := r.batch.QueueStates(context.Background())
			if err != nil {
				t.Fatalf("QueueStates: %v", err)
			}
			submitted := fakeStart.Truncate(time.Second)
			want := []slurm.QueueState{
				{ID: "1001", Name: "hb-example-0123456789ab", State: []string{"RUNNING"}, SubmitTime: &submitted},
				{ID: "1002", Name: "somebody-elses", State: []string{}, SubmitTime: &submitted},
			}
			for _, s := range st {
				want[1].State = append(want[1].State, strings.ToUpper(s))
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("QueueStates = %+v, want %+v", got, want)
			}
		})
	}
}

// A listing every job of which has a phase reads the same through both, in the same order: the states are the listing's
// own, with the COMPLETING flag after the base state.
func TestQueueStatesAgreesWithQueueOnAReadableListing(t *testing.T) {
	r := newStateRig(t, "a-job", "b-job")
	if err := r.plat.End(1001, fakeslurm.Completed); err != nil {
		t.Fatal(err)
	}
	if err := r.plat.HoldCompleting(1001, true); err != nil {
		t.Fatal(err)
	}
	jobs, err := r.batch.Queue(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	states, err := r.batch.QueueStates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 || len(states) != 2 {
		t.Fatalf("%d jobs and %d states, want 2 each", len(jobs), len(states))
	}
	for i := range jobs {
		if jobs[i].ID != states[i].ID || jobs[i].Name != states[i].Name || !reflect.DeepEqual(jobs[i].State, states[i].State) ||
			states[i].SubmitTime == nil || !states[i].SubmitTime.Equal(jobs[i].SubmitTime) {
			t.Errorf("job %d: Queue %+v, QueueStates %+v", i, jobs[i], states[i])
		}
	}
	if !reflect.DeepEqual(states[0].State, []string{"COMPLETED", "COMPLETING"}) || !reflect.DeepEqual(states[1].State, []string{"RUNNING"}) {
		t.Errorf("states %v and %v, want COMPLETED,COMPLETING and RUNNING", states[0].State, states[1].State)
	}
}

// It fails when the listing itself cannot be read, and only then.
func TestQueueStatesFailsOnTheListing(t *testing.T) {
	r := newStateRig(t, "a-job")
	r.plat.FailNext(1, slurm.ErrTransport)
	if _, err := r.batch.QueueStates(context.Background()); !errors.Is(err, slurm.ErrTransport) {
		t.Errorf("QueueStates = %v, want the transport error", err)
	}
}

// QueueStates carries each job's submit time as the listing gives it (can-submit's restore rule reads it: HBEP-11, Can
// anything still submit). The fake stamps a job's submit time from its clock, which reads fakeStart.
func TestQueueStatesCarriesTheSubmitTime(t *testing.T) {
	r := newStateRig(t, "hb-example-aaaaa-0123456789ab")
	got, err := r.batch.QueueStates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].SubmitTime == nil || !got[0].SubmitTime.Equal(fakeStart.Truncate(time.Second)) {
		t.Fatalf("QueueStates %+v, want one job submitted at %s", got, fakeStart)
	}
}

// The fake keeps a job's --comment and its squeue gives it back, as Slurm's queue listing does, and QueueStates
// returns it: the stack's marker is read from the queue (stable; HBEP-4, The Slurm dialect, JSON fields).
func TestQueueStatesReadsTheComment(t *testing.T) {
	r := newStateRig(t)
	sess := r.run.Session
	for _, line := range []string{
		"sbatch --parsable --job-name=hb-example-0123456789ab --comment=hpcburst:0123456789ab --partition=" + fakePart + " --wrap=true",
		"sbatch --parsable --job-name=somebody-elses --partition=" + fakePart + " --wrap=true",
	} {
		if res, err := sess.Run(context.Background(), slurm.Command{Line: line}); err != nil || res.ExitCode != 0 {
			t.Fatalf("%s: %v %d %s", line, err, res.ExitCode, res.Stderr)
		}
	}
	got, err := r.batch.QueueStates(context.Background())
	if err != nil || len(got) != 2 {
		t.Fatalf("QueueStates: %+v, %v", got, err)
	}
	if got[0].Comment != "hpcburst:0123456789ab" || got[1].Comment != "" {
		t.Errorf("comments %q and %q, want the marker and none", got[0].Comment, got[1].Comment)
	}
}
