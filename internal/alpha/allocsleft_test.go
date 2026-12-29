package alpha

// The run's teardown after its verdict (allocsleft.go), run through Run and liveRun.Close as they are, with no stack. hpcburst is a double
// whose down marks the stack stopped. The API is a fake client holding the run's deployment and Allocations, and a stand-in for the Provider's
// controller (providerDouble) works their delete path. It keeps each Allocation's files at the provider, a directory with a credential in it.
// It removes them, then lifts the finalizer, only on the read of the Allocations its plan says, counted from the Allocation's deletion: a
// running Allocation that nothing deletes keeps them, as a deployment's delete alone would (its drain is far past the close's bound). It does
// nothing once the down has left its mark: a down stops the controllers, and the run's stack is thrown away. So a close that stops the stack
// before the delete path is done, or deletes only the deployment, leaves the directory, as the rows did. It also notes what was written of the
// run's verdict when the first delete came, and when the failed run's evidence was kept.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// allocPlan is one Allocation of a case: its phase, whether it is being deleted when the run ends (endDeployment's), the read on which the
// lifecycle provisions it (0: it is there from the start; else a replacement made after the deployment's delete, on that read of the close's),
// how many reads after its deletion its delete path is done (stuck: never), and its conditions.
type allocPlan struct {
	name       string
	phase      v1alpha1.AllocationPhase
	deleting   bool
	createAt   int
	goneAfter  int
	stuck      bool
	conditions []xpv2.Condition
}

// providerDouble is the fake API with the stand-in for the Provider's controller in it. Every LIST of Allocations after the run's end (armed)
// is one read: on it, while the stack is up (no down mark), the lifecycle provisions the Allocations planned for that read, and the Provider's
// controller removes the files of each whose delete path is done, then lifts its finalizer, so that it is gone from the read's answer. Every
// delete is noted, the first with what the record directory held of the verdict then.
type providerDouble struct {
	client.Client
	t       *testing.T
	plans   []allocPlan
	files   string // the provider's staging root: <files>/<name>/credentials
	down    string // the double's down mark
	events  string // the order of what happened: "evidence", "delete <kind> <name>", "provisioned <name>", "gone <name>", "down"
	out     string // the run's record directory
	mu      sync.Mutex
	armed   bool
	reads   int
	afterUp []string // what happened on a read after the down: a read the wait made once the stack had stopped
	// unreadable makes every read after the run's end fail, as an API server that stopped answering does.
	unreadable bool
	// deletedAt is the read after which each Allocation was deleted (0: before the close's first read); atFirstDelete is what the record
	// directory held when the first delete came.
	deletedAt     map[string]int
	atFirstDelete string
}

// errUnreadable is the failure of every read of an unreadable providerDouble.
var errUnreadable = errors.New("the API server is unavailable (the test's injected failure of a LIST of Allocations)")

func (p *providerDouble) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.AllocationList); ok {
		if err := p.read(ctx); err != nil {
			return err
		}
	}
	return p.Client.List(ctx, list, opts...)
}

func (p *providerDouble) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	p.mu.Lock()
	if p.atFirstDelete == "" {
		p.atFirstDelete = verdictWritten(p.out)
	}
	kind := "object"
	switch obj.(type) {
	case *v1alpha1.Allocation:
		kind = "Allocation"
		if _, ok := p.deletedAt[obj.GetName()]; !ok {
			p.deletedAt[obj.GetName()] = p.reads
		}
	case *v1alpha1.ModelDeployment:
		kind = "ModelDeployment"
	}
	p.event("delete " + kind + " " + obj.GetName())
	p.mu.Unlock()
	return p.Client.Delete(ctx, obj, opts...)
}

// verdictWritten is what the record directory holds of the run's verdict: its record and its whole text to post (the watch resets' line is the
// text's last), or what is missing.
func verdictWritten(out string) string {
	var missing []string
	if _, err := os.Stat(filepath.Join(out, RecordFile)); err != nil {
		missing = append(missing, "no record")
	}
	if b, err := os.ReadFile(filepath.Join(out, PostsFile)); err != nil || !strings.Contains(string(b), "- watch resets over the run: ") {
		missing = append(missing, "no whole text to post")
	}
	if len(missing) > 0 {
		return strings.Join(missing, ", ")
	}
	return "the record and the text to post written"
}

func (p *providerDouble) arm() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armed = true
}

func (p *providerDouble) read(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.armed {
		return nil
	}
	p.reads++
	if _, err := os.Stat(p.down); err == nil {
		p.afterUp = append(p.afterUp, fmt.Sprintf("read %d", p.reads))
		return nil // the controllers stopped with the stack
	}
	if p.unreadable {
		return errUnreadable
	}
	for _, pl := range p.plans {
		if pl.createAt == p.reads {
			if err := p.Client.Create(ctx, newPlanned(p.t, pl, p.files)); err != nil {
				p.t.Errorf("the lifecycle's Allocation %s: %v", pl.name, err)
			}
			p.event("provisioned " + pl.name)
		}
	}
	for _, pl := range p.plans {
		var a v1alpha1.Allocation
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: "default", Name: pl.name}, &a); err != nil {
			continue // not yet provisioned, or gone
		}
		if a.DeletionTimestamp.IsZero() || pl.stuck || p.reads-p.deletedAt[pl.name] < pl.goneAfter {
			continue
		}
		// RemoveAllocationFiles, then the finalizer (internal/providerctl, observeDeleting).
		if err := os.RemoveAll(filepath.Join(p.files, pl.name)); err != nil {
			p.t.Error(err)
		}
		a.Finalizers = nil
		if err := p.Client.Update(ctx, &a); err != nil {
			p.t.Errorf("the finalizer of %s: %v", pl.name, err)
		}
		p.event("gone " + pl.name)
	}
	return nil
}

// newPlanned is a planned Allocation, with the Provider's finalizer, and its files at the provider.
func newPlanned(t *testing.T, pl allocPlan, files string) *v1alpha1.Allocation {
	t.Helper()
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: pl.name, Namespace: "default", Finalizers: []string{v1alpha1.FinalizerCancelAll}}}
	a.Status.AtProvider.Phase = pl.phase
	a.Status.Conditions = pl.conditions
	if err := os.MkdirAll(filepath.Join(files, pl.name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(files, pl.name, "credentials"), []byte("a stand-in credential\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return a
}

func (p *providerDouble) event(e string) {
	f, err := os.OpenFile(p.events, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		p.t.Fatal(err)
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, e); err != nil {
		p.t.Fatal(err)
	}
}

// filesLeft lists the Allocations whose files are still at the provider.
func (p *providerDouble) filesLeft() []string {
	var left []string
	for _, pl := range p.plans {
		if _, err := os.Stat(filepath.Join(p.files, pl.name, "credentials")); err == nil {
			left = append(left, pl.name)
		}
	}
	return left
}

// noJobs is the cluster's record of a run whose jobs are not what the case is about.
type noJobs struct{}

func (noJobs) Jobs(context.Context, []string) ([]provider.Job, error) { return nil, nil }

// endedRun is a tunnel row's run that ends at once: with an observation Run judges (a FAIL of its checks, with a text to post) or, with
// broken set, with an error that stops it before any record or text. As it ends it records how each Allocation stood, then arms the
// providerDouble: what follows is the run's close.
type endedRun struct {
	*liveRun
	p      *providerDouble
	broken bool
	// panics makes the scenario panic as it ends, after the providerDouble is armed: a step that panics, which leaves no record and does not
	// mark the test failed before Run's deferred close runs.
	panics bool
	atEnd  map[string]string
}

func (s endedRun) TunnelHour(ctx context.Context, _ Plan) (TunnelHourObs, error) {
	var al v1alpha1.AllocationList
	if err := s.p.Client.List(ctx, &al); err != nil {
		s.t.Fatal(err)
	}
	for _, a := range al.Items {
		s.atEnd[a.Name] = fmt.Sprintf("phase %s, deleting %t", a.Status.AtProvider.Phase, !a.DeletionTimestamp.IsZero())
	}
	s.p.arm()
	if s.panics {
		panic("a step of the run panicked")
	}
	if s.broken {
		return TunnelHourObs{}, errors.New("the scenario broke")
	}
	return TunnelHourObs{}, nil
}

func (s endedRun) Ledger() Ledger { return noJobs{} }

// goneWorld is a case's run: the double, the fake API with its Allocations and their files, and the run, ready for Run.
type goneWorld struct {
	p     *providerDouble
	steps endedRun
	cfg   Config
	rec   *Recorder
}

func newGoneWorld(t *testing.T, plans []allocPlan, broken bool) *goneWorld {
	t.Helper()
	dir := t.TempDir()
	state := filepath.Join(dir, "st")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	p := &providerDouble{t: t, plans: plans, files: filepath.Join(dir, "staging"), down: filepath.Join(dir, "downed"), events: filepath.Join(dir, "events"),
		out: filepath.Join(dir, "out"), deletedAt: map[string]int{}}
	objs := []client.Object{&v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Name: "alpha-0a1b2c3d4e", Namespace: "default"}}}
	for _, pl := range plans {
		if pl.createAt == 0 {
			objs = append(objs, newPlanned(t, pl, p.files))
		}
	}
	p.Client = crfake.NewClientBuilder().WithScheme(eventScheme(t)).WithObjects(objs...).Build()
	for _, pl := range plans {
		if pl.deleting {
			if err := p.Client.Delete(context.Background(), &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: pl.name, Namespace: "default"}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	bin := filepath.Join(dir, "hpcburst")
	script := "#!/bin/sh\ncase \"$1\" in\ndown) echo down >> \"$HB_TEST_EVENTS\"; : > \"$HB_TEST_DOWN\" ;;\n*) exit 2 ;;\nesac\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h := &stack.Host{T: t, B: stack.Binaries{HPCBurst: bin}, State: state, Env: append(os.Environ(), "HB_TEST_EVENTS="+p.events, "HB_TEST_DOWN="+p.down),
		Ports: stack.Ports{Base: 29880}}
	row := rowOf("tunnel-hour-athena")
	cfg := Config{Row: row, Out: filepath.Join(dir, "out"), PendingMax: 10 * time.Minute, FrontLabel: testFrontLabel}
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	r := &liveRun{t: t, cfg: cfg, guardFail: make(chan struct{}), h: h, c: p, goneWait: 2 * time.Second, goneEvery: 10 * time.Millisecond,
		keepLogsFn: func(context.Context) { p.event("evidence") }}
	r.w.md = &v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Name: "alpha-0a1b2c3d4e", Namespace: "default"}}
	return &goneWorld{p: p, steps: endedRun{liveRun: r, p: p, broken: broken, atEnd: map[string]string{}}, cfg: cfg, rec: rec}
}

// run runs the row through Run, its close included, within a bound far past the wait's: a wait with no bound fails here, not at the
// test's deadline.
func (w *goneWorld) run(t *testing.T) ([]string, error) {
	t.Helper()
	type result struct {
		failures []string
		err      error
	}
	done := make(chan result, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				done <- result{err: fmt.Errorf("the run panicked: %v", p)}
			}
		}()
		f, err := Run(context.Background(), w.cfg, w.steps, w.rec, t.Logf)
		done <- result{f, err}
	}()
	select {
	case r := <-done:
		return r.failures, r.err
	case <-time.After(w.steps.goneWait + 30*time.Second):
		t.Fatalf("the run's close did not end within %s of its wait's bound of %s", 30*time.Second, w.steps.goneWait)
		return nil, nil
	}
}

func (w *goneWorld) events(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(w.p.events)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.Fields(strings.ReplaceAll(strings.TrimSpace(string(b)), " ", "_"))
}

// The ruling on #903: once the row's verdict is recorded, its teardown deletes the run's deployments and then its Allocations directly, and
// Close waits for the Allocations to be gone before hpcburst down. Each case has an Allocation still there, running or still in its delete
// path, when the run ends, as the case checks, and each goes only on a later read of the close's, once deleted: a close that stopped the stack
// first, or deleted only the deployment, or deleted the Allocations once and not the one the lifecycle provisions after, leaves a directory,
// which is what the case looks for, with the order of the deletes, the goings and the down.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestCloseDeletesTheRunsAllocationsDirectlyAndWaitsForThemBeforeTheStackStops(t *testing.T) {
	const md = "delete_ModelDeployment_alpha-0a1b2c3d4e"
	for _, c := range []struct {
		name   string
		plans  []allocPlan
		broken bool
		want   []string // what happened, in order
	}{
		{"a two-job row's end: its predecessor being deleted, its successor still running, with no drain", []allocPlan{
			{name: "alpha-0a1b2c3d4e-p1abc", phase: v1alpha1.AllocationEnded, deleting: true, goneAfter: 2},
			{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationRunning, goneAfter: 2}}, false,
			[]string{"evidence", md, "delete_Allocation_alpha-0a1b2c3d4e-s2def", "gone_alpha-0a1b2c3d4e-p1abc", "gone_alpha-0a1b2c3d4e-s2def", "down"}},
		{"a one-job row after endDeployment: its Allocation already being deleted", []allocPlan{
			{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, goneAfter: 3}}, false,
			[]string{"evidence", md, "gone_alpha-0a1b2c3d4e-x7k2p", "down"}},
		{"a run that broke with its job pending", []allocPlan{
			{name: "alpha-0a1b2c3d4e-q9pen", phase: v1alpha1.AllocationPending, goneAfter: 1}}, true,
			[]string{"evidence", md, "delete_Allocation_alpha-0a1b2c3d4e-q9pen", "gone_alpha-0a1b2c3d4e-q9pen", "down"}},
		{"an Allocation the lifecycle provisioned before it saw the deployment go", []allocPlan{
			{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationRunning, goneAfter: 1},
			{name: "alpha-0a1b2c3d4e-r3new", phase: v1alpha1.AllocationPending, createAt: 2, goneAfter: 1}}, false,
			[]string{"evidence", md, "delete_Allocation_alpha-0a1b2c3d4e-s2def", "provisioned_alpha-0a1b2c3d4e-r3new", "gone_alpha-0a1b2c3d4e-s2def",
				"delete_Allocation_alpha-0a1b2c3d4e-r3new", "gone_alpha-0a1b2c3d4e-r3new", "down"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newGoneWorld(t, c.plans, c.broken)
			_, err := w.run(t)
			if err != nil && (strings.Contains(err.Error(), "closing the steps") || strings.Contains(err.Error(), FilesLeftWords)) {
				t.Errorf("the close failed: %v", err)
			}
			for _, pl := range c.plans {
				if got := w.steps.atEnd[pl.name]; pl.createAt == 0 && got == "" {
					t.Errorf("%s was not in the API when the run ended", pl.name)
				}
			}
			if left := w.p.filesLeft(); len(left) > 0 {
				t.Errorf("files left at the provider after the close: %v's: the stack stopped before their delete path was done", left)
			}
			if got := w.events(t); !equalStrings(got, c.want) {
				t.Errorf("what happened, in order: %v; want %v", got, c.want)
			}
			var al v1alpha1.AllocationList
			if err := w.p.Client.List(context.Background(), &al); err != nil {
				t.Fatal(err)
			}
			if len(al.Items) > 0 {
				t.Errorf("%d Allocations are in the API after the close", len(al.Items))
			}
			if len(w.p.afterUp) > 0 {
				t.Errorf("the close read the Allocations after the down (%v): its release must come first", w.p.afterUp)
			}
		})
	}
}

// The order is the point (the ruling on #903): the verdict is decided and recorded, the record and the whole text to post written, before the
// first direct delete, so that the deletes cannot change it; and a failed run's evidence, its agents' logs, is kept before them too, while the
// API and the jobs still answer. The fake API notes what the record directory held when the first delete came, and the evidence's place among
// the deletes.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestTheVerdictIsRecordedBeforeTheFirstDelete(t *testing.T) {
	w := newGoneWorld(t, []allocPlan{{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationRunning, goneAfter: 1}}, false)
	failures, err := w.run(t)
	if err != nil || len(failures) == 0 {
		t.Fatalf("failures %v, err %v; want the run's FAIL judged and recorded", failures, err)
	}
	if got, want := w.p.atFirstDelete, "the record and the text to post written"; got != want {
		t.Errorf("when the first delete came: %s; want %s", got, want)
	}
	ev := w.events(t)
	evidence, first := -1, -1
	for i, e := range ev {
		if e == "evidence" && evidence < 0 {
			evidence = i
		}
		if strings.HasPrefix(e, "delete_") && first < 0 {
			first = i
		}
	}
	if evidence < 0 || first < 0 || evidence > first {
		t.Errorf("the evidence is event %d and the first delete %d: the evidence comes first:\n%v", evidence, first, ev)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// An Allocation still in its delete path at the wait's bound fails the row. Its delete never ends here: the Provider's controller holds
// it on a job that is still completing, as its JobCompleting condition says. The close then stops the stack all the same, after its last read,
// and its error, the test's log, names the Allocation with its phase, its deletion, its finalizer and its conditions. The private record holds the
// same; the text to post says "an Allocation's files may be left at the provider" with a count, and names no Allocation, tag, path or job. A run
// that wrote a text gets the line added below a head that is now FAIL; a run that broke before any text gets one, a FAIL head with the front's
// line and the line.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAnAllocationStillThereAtTheBoundFailsTheRow(t *testing.T) {
	const name = "alpha-0a1b2c3d4e-x7k2p"
	completing := []xpv2.Condition{{Type: v1alpha1.ConditionJobCompleting, Status: corev1.ConditionTrue, Reason: "Completing",
		Message: "job 4242424 is COMPLETING on node seednode07"}}
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("the run broke before its text: %t", broken), func(t *testing.T) {
			w := newGoneWorld(t, []allocPlan{{name: name, phase: v1alpha1.AllocationEnded, deleting: true, stuck: true, conditions: completing}}, broken)
			w.steps.goneWait = 300 * time.Millisecond
			began := time.Now()
			_, err := w.run(t)
			if err == nil || !strings.Contains(err.Error(), "closing the steps") {
				t.Fatalf("the run's error is %v, want the close's failure", err)
			}
			var left *AllocationsLeftError
			if !errors.As(err, &left) {
				t.Fatalf("the run's error %v carries no AllocationsLeftError", err)
			}
			for _, want := range []string{FilesLeftWords, "1 Allocation of the run still in the API", "default/" + name, "phase Ended", "being deleted since",
				"finalizers [" + v1alpha1.FinalizerCancelAll + "]", "JobCompleting=True (Completing: job 4242424 is COMPLETING on node seednode07)"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the run's error, the test's log, lacks %q: %v", want, err)
				}
			}
			if d := time.Since(began); d < w.steps.goneWait {
				t.Errorf("the close gave up %s after the run began, before its wait's bound of %s", d, w.steps.goneWait)
			}
			if w.p.reads < 2 {
				t.Errorf("the close read the Allocations %d times, want it to wait on them", w.p.reads)
			}
			if got, want := w.events(t), []string{"evidence", "delete_ModelDeployment_alpha-0a1b2c3d4e", "down"}; !equalStrings(got, want) || len(w.p.afterUp) > 0 {
				t.Errorf("what happened: %v, reads after the down %v; want %v, the down after the wait's last read", got, w.p.afterUp, want)
			}
			private, ok, rerr := w.rec.ReadText(AllocationsLeftFile)
			if rerr != nil || !ok {
				t.Fatalf("the private record %s: present %t, %v", AllocationsLeftFile, ok, rerr)
			}
			for _, want := range []string{"default/" + name, "finalizers [" + v1alpha1.FinalizerCancelAll + "]", "job 4242424"} {
				if !strings.Contains(private, want) {
					t.Errorf("the private record lacks %q:\n%s", want, private)
				}
			}
			post, ok, rerr := w.rec.ReadText(PostsFile)
			if rerr != nil || !ok {
				t.Fatalf("the text to post: present %t, %v", ok, rerr)
			}
			if !strings.Contains(post, "- "+FilesLeftWords+": 1 Allocation of the run was still in the API ") {
				t.Errorf("the text to post does not say an Allocation's files may be left:\n%s", post)
			}
			for _, leak := range []string{name, "x7k2p", "hb-", "4242424", "seednode07", "default/", w.p.files} {
				if strings.Contains(post, leak) {
					t.Errorf("the text to post holds %q:\n%s", leak, post)
				}
			}
			if !strings.HasPrefix(post, w.cfg.Row.Name+": FAIL (posts to "+w.cfg.Row.PostsTo+")\n"+FrontLine(testFrontLabel)+"\n") {
				t.Errorf("the text to post does not begin with a FAIL head and the front's line:\n%s", post)
			}
			if broken && strings.Count(post, "\n") != 3 {
				t.Errorf("a run that broke before its text gets the head, the front's line and the line alone:\n%s", post)
			}
			if !broken && !strings.Contains(post, "- watch resets over the run: ") {
				t.Errorf("the run's own text is not kept above the line:\n%s", post)
			}
		})
	}
}

// A read that fails tells nothing (silent-fallback rule): an API that stops answering at the run's end, with an Allocation in its delete
// path, is no Allocation gone. The close waits out its bound, then fails the row, saying the Allocations could not be read, and the text
// to post says an Allocation's files may be left.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAnUnreadableAPIAtTheBoundFailsTheRow(t *testing.T) {
	w := newGoneWorld(t, []allocPlan{{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, goneAfter: 1}}, false)
	w.p.unreadable = true
	w.steps.goneWait = 300 * time.Millisecond
	_, err := w.run(t)
	var left *AllocationsLeftError
	if !errors.As(err, &left) || !errors.Is(left.ReadErr, errUnreadable) {
		t.Fatalf("the run's error is %v, want an AllocationsLeftError over the failed read", err)
	}
	if !strings.Contains(err.Error(), FilesLeftWords+": the run's Allocations could not be read ") || w.p.reads < 2 {
		t.Errorf("the run's error is %v after %d reads; want the failed read named, after a wait", err, w.p.reads)
	}
	post, _, _ := w.rec.ReadText(PostsFile)
	if !strings.Contains(post, "- "+FilesLeftWords+": the run's Allocations could not be read before its stack stopped; the private record says why\n") {
		t.Errorf("the text to post does not say the Allocations could not be read:\n%s", post)
	}
}

// The text's head: a PASS becomes FAIL, since the row fails with the close's error; any other head stays, the added line saying why.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAPassHeadBecomesAFailWhenAnAllocationWasLeft(t *testing.T) {
	row := rowOf("alpha-athena-now-serve")
	pass := "alpha-athena-now-serve: PASS (posts to #145)\n- front: x\n"
	if got := failHead(pass, row); got != "alpha-athena-now-serve: FAIL (posts to #145)\n- front: x\n" {
		t.Errorf("failHead(PASS) = %q", got)
	}
	for _, other := range []string{"alpha-athena-now-serve: FAIL (posts to #145)\n- failed checks: a\n", "alpha-athena-now-serve: NOT RUN (posts to #145): why\n",
		"tunnel-hour-athena: PASS (posts to #145)\n"} {
		if got := failHead(other, row); got != other {
			t.Errorf("failHead(%q) = %q, want it unchanged", other, got)
		}
	}
}

// A run that recorded no PASS keeps its agents' logs before the release deletes the Allocations' directories that hold them (the delta review of
// #903), a step that panics included: Run's deferred close then runs before the test is marked failed, and with no record. The release still
// happens, after the evidence.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAPanickingStepKeepsTheAgentsLogsBeforeTheFirstDelete(t *testing.T) {
	w := newGoneWorld(t, []allocPlan{{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationRunning, goneAfter: 1}}, false)
	w.steps.panics = true
	_, err := w.run(t)
	if err == nil || !strings.Contains(err.Error(), "the run panicked: a step of the run panicked") {
		t.Fatalf("the run's end is %v, want the step's panic", err)
	}
	want := []string{"evidence", "delete_ModelDeployment_alpha-0a1b2c3d4e", "delete_Allocation_alpha-0a1b2c3d4e-s2def", "gone_alpha-0a1b2c3d4e-s2def", "down"}
	if got := w.events(t); !equalStrings(got, want) {
		t.Errorf("what happened, in order: %v; want %v: the agents' logs kept before the first delete", got, want)
	}
	if got := w.p.atFirstDelete; got != "no record, no whole text to post" {
		t.Errorf("when the first delete came: %s; a panicking step records nothing", got)
	}
}

// A release that fails fails the row, a recorded PASS too, and keeps the stack's logs, the controllers' account of the delete path (the delta review
// of #903). A recorded PASS keeps no agents' logs: only a run that recorded no PASS does. Here Close runs on a record that says pass, with an
// Allocation whose delete never ends, and the stack's state holds a controller's log.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAFailedReleaseKeepsTheStacksLogs(t *testing.T) {
	w := newGoneWorld(t, []allocPlan{{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, stuck: true}}, false)
	w.steps.goneWait = 300 * time.Millisecond
	if err := w.rec.SaveJSON(RecordFile, map[string]any{"row": w.cfg.Row.Name, "verdict": "pass"}); err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(w.steps.h.State, "logs")
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logs, "controller.log"), []byte("the Allocation's finalizer stays: a job is completing\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	w.p.arm()
	err := w.steps.liveRun.Close(context.Background())
	var left *AllocationsLeftError
	if !errors.As(err, &left) {
		t.Fatalf("Close: %v; want the release's failure", err)
	}
	if b, err := os.ReadFile(filepath.Join(w.cfg.Out, EvidenceDir, "controller.log")); err != nil || !strings.Contains(string(b), "a job is completing") {
		t.Errorf("the stack's controller log is not kept after a failed release (%v): %q", err, b)
	}
	if got := w.events(t); slices.Contains(got, "evidence") {
		t.Errorf("what happened: %v; a recorded PASS keeps no agents' logs", got)
	}
}

// What the close reads of the verdict: a record whose verdict is pass is a recorded PASS; no record, an unreadable one and every other verdict are
// none, so the evidence is kept.
//
//livecheck:none a unit test of the rows' close; it runs no row
func TestOnlyARecordThatSaysPassIsARecordedPass(t *testing.T) {
	for _, c := range []struct {
		name, record string
		want         bool
	}{
		{"pass", `{"verdict": "pass"}`, true},
		{"fail", `{"verdict": "fail"}`, false},
		{"not run", `{"verdict": "not run"}`, false},
		{"no verdict", `{"row": "x"}`, false},
		{"not JSON", `pass`, false},
		{"no record", "", false},
	} {
		dir := t.TempDir()
		if c.record != "" {
			if err := os.WriteFile(filepath.Join(dir, RecordFile), []byte(c.record), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got := RecordedPass(dir); got != c.want {
			t.Errorf("%s: RecordedPass = %t, want %t", c.name, got, c.want)
		}
	}
}
