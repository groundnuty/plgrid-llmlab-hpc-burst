package alpha

// Close's wait for the run's leaving Allocations before hpcburst down (allocsleft.go), run through Run and liveRun.Close as they are, with
// no stack. hpcburst is a double whose down marks the stack stopped. The API is a fake client holding the run's Allocations, and a stand-in
// for the Provider's controller (providerDouble) works their delete path. It keeps each Allocation's files at the provider, a directory with
// a credential in it. It removes them, then lifts the finalizer, only on the read of the Allocations its plan says, counted from the run's
// end. It does nothing once the down has left its mark: a down stops the controllers, and the run's stack is thrown away. So a close that
// stops the stack before the delete path is done leaves the directory, as the rows did.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

// allocPlan is one Allocation of a case: its phase, whether it is being deleted when the run ends, the read (counted from the run's end) on
// which the lifecycle releases it (0: never; it deletes it, as retention does an ended one) and the read on which its delete path is done
// (0: never), and its conditions.
type allocPlan struct {
	name       string
	phase      v1alpha1.AllocationPhase
	deleting   bool
	releaseAt  int
	goneAt     int
	conditions []xpv2.Condition
}

// providerDouble is the fake API with the stand-in for the Provider's controller in it. Every LIST of Allocations after the run's end (armed)
// is one read: on it, while the stack is up (no down mark), the lifecycle releases the Allocations planned for that read, and the
// Provider's controller removes the files of each planned to go on it, then lifts its finalizer, so that it is gone from the read's answer.
type providerDouble struct {
	client.Client
	t       *testing.T
	plans   []allocPlan
	files   string // the provider's staging root: <files>/<name>/credentials
	down    string // the double's down mark
	events  string // the order of what happened: "gone <name>", "down"
	mu      sync.Mutex
	armed   bool
	reads   int
	afterUp []string // what happened on a read after the down: a read the wait made once the stack had stopped
	// unreadable makes every read after the run's end fail, as an API server that stopped answering does.
	unreadable bool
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
		key := client.ObjectKey{Namespace: "default", Name: pl.name}
		if pl.releaseAt == p.reads {
			var a v1alpha1.Allocation
			if err := p.Client.Get(ctx, key, &a); err != nil {
				p.t.Errorf("the lifecycle's release of %s: %v", pl.name, err)
				continue
			}
			if err := p.Client.Delete(ctx, &a); err != nil {
				p.t.Errorf("the lifecycle's release of %s: %v", pl.name, err)
			}
		}
		if pl.goneAt == p.reads {
			var a v1alpha1.Allocation
			if err := p.Client.Get(ctx, key, &a); err != nil {
				p.t.Errorf("the delete path of %s: %v", pl.name, err)
				continue
			}
			if a.DeletionTimestamp.IsZero() {
				p.t.Errorf("the plan has %s's delete path done on read %d, before anything deleted it", pl.name, p.reads)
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
	}
	return nil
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
	p := &providerDouble{t: t, plans: plans, files: filepath.Join(dir, "staging"), down: filepath.Join(dir, "downed"), events: filepath.Join(dir, "events")}
	var objs []client.Object
	for _, pl := range plans {
		a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: pl.name, Namespace: "default", Finalizers: []string{v1alpha1.FinalizerCancelAll}}}
		a.Status.AtProvider.Phase = pl.phase
		a.Status.Conditions = pl.conditions
		objs = append(objs, a)
		if err := os.MkdirAll(filepath.Join(p.files, pl.name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p.files, pl.name, "credentials"), []byte("a stand-in credential\n"), 0o600); err != nil {
			t.Fatal(err)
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
	r := &liveRun{t: t, cfg: cfg, guardFail: make(chan struct{}), h: h, c: p, goneWait: 2 * time.Second, goneEvery: 10 * time.Millisecond}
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

// Rule 1: before hpcburst down, Close waits until every Allocation of the run that is leaving, being deleted or with its job ended, is gone
// from the API, the sign that its files were removed at the provider; and it does not wait for a live one. In each case an Allocation that
// Close must wait for is still in its delete path (or not yet released) when the run ends, as the case checks, and goes only on a later read
// of the close's: a close that stopped the stack first leaves its directory, which is what the case looks for, and the order of its going and
// the down. A live Allocation stays through the close, which must not wait for it (the bound is 2 s here, and a wait for it would fail the
// row); its job is the cancel by tag's.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestCloseWaitsForTheRunsLeavingAllocationsBeforeTheStackStops(t *testing.T) {
	for _, c := range []struct {
		name  string
		plans []allocPlan
		gone  []string // what the close must see gone before the down, in order
		stays string   // a live Allocation, still there after the close, its files with it
	}{
		{"one being deleted, its delete path done on the close's third read",
			[]allocPlan{{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, goneAt: 3}},
			[]string{"alpha-0a1b2c3d4e-x7k2p"}, ""},
		{"one whose job ended, released by the lifecycle on the close's second read and gone on its fourth",
			[]allocPlan{{name: "alpha-0a1b2c3d4e-p1abc", phase: v1alpha1.AllocationEnded, releaseAt: 2, goneAt: 4}},
			[]string{"alpha-0a1b2c3d4e-p1abc"}, ""},
		{"a failed one and a lost one, both released and gone in turn",
			[]allocPlan{{name: "alpha-0a1b2c3d4e-f4lld", phase: v1alpha1.AllocationFailed, releaseAt: 1, goneAt: 2},
				{name: "alpha-0a1b2c3d4e-l0st1", phase: v1alpha1.AllocationLost, releaseAt: 3, goneAt: 5}},
			[]string{"alpha-0a1b2c3d4e-f4lld", "alpha-0a1b2c3d4e-l0st1"}, ""},
		{"a live one beside one being deleted: only the second is waited for",
			[]allocPlan{{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationRunning},
				{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, goneAt: 3}},
			[]string{"alpha-0a1b2c3d4e-x7k2p"}, "alpha-0a1b2c3d4e-s2def"},
		{"a live one alone: nothing is waited for",
			[]allocPlan{{name: "alpha-0a1b2c3d4e-s2def", phase: v1alpha1.AllocationPending}},
			nil, "alpha-0a1b2c3d4e-s2def"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newGoneWorld(t, c.plans, false)
			_, err := w.run(t)
			if err != nil && (strings.Contains(err.Error(), "closing the steps") || strings.Contains(err.Error(), FilesLeftWords)) {
				t.Errorf("the close failed: %v", err)
			}
			// The Allocations Close must wait for were there, and not gone, when the run ended.
			for _, name := range c.gone {
				if got := w.steps.atEnd[name]; got == "" {
					t.Errorf("%s was not in the API when the run ended", name)
				}
			}
			if left := w.p.filesLeft(); !equalStrings(left, onlyLive(c.stays)) {
				t.Errorf("the files left at the provider after the close are %v's, want %v's: the stack stopped before their delete path was done", left, onlyLive(c.stays))
			}
			want := append(gonePrefixed(c.gone), "down")
			if got := w.events(t); !equalStrings(got, want) {
				t.Errorf("what happened, in order: %v; want %v", got, want)
			}
			var al v1alpha1.AllocationList
			if err := w.p.Client.List(context.Background(), &al); err != nil {
				t.Fatal(err)
			}
			var still []string
			for _, a := range al.Items {
				still = append(still, a.Name)
			}
			if !equalStrings(still, onlyLive(c.stays)) {
				t.Errorf("the Allocations in the API after the close: %v, want %v", still, onlyLive(c.stays))
			}
			if len(w.p.afterUp) > 0 {
				t.Errorf("the close read the Allocations after the down (%v): its wait must come first", w.p.afterUp)
			}
		})
	}
}

func onlyLive(name string) []string {
	if name == "" {
		return nil
	}
	return []string{name}
}

func gonePrefixed(names []string) []string {
	var out []string
	for _, n := range names {
		out = append(out, "gone_"+n)
	}
	return out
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

// Rule 2: an Allocation still in its delete path at the wait's bound fails the row. Its delete never ends here: the Provider's controller holds
// it on a job that is still completing, as its JobCompleting condition says. The close then stops the stack all the same, after its last read,
// and its error, the test's log, names the Allocation with its phase, its deletion, its finalizer and its conditions. The private record holds the
// same; the text to post says "an Allocation's files may be left at the provider" with a count, and names no Allocation, tag, path or job. A run
// that wrote a text gets the line added below a head that is now FAIL; a run that broke before any text gets one, a FAIL head with the front's
// line and the line.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestAnAllocationStillLeavingAtTheBoundFailsTheRow(t *testing.T) {
	const name = "alpha-0a1b2c3d4e-x7k2p"
	completing := []xpv2.Condition{{Type: v1alpha1.ConditionJobCompleting, Status: corev1.ConditionTrue, Reason: "Completing",
		Message: "job 4242424 is COMPLETING on node seednode07"}}
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("the run broke before its text: %t", broken), func(t *testing.T) {
			w := newGoneWorld(t, []allocPlan{{name: name, phase: v1alpha1.AllocationEnded, deleting: true, conditions: completing}}, broken)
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
			if got := w.events(t); !equalStrings(got, []string{"down"}) || len(w.p.afterUp) > 0 {
				t.Errorf("what happened: %v, reads after the down %v; want the down alone, after the wait's last read", got, w.p.afterUp)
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
	w := newGoneWorld(t, []allocPlan{{name: "alpha-0a1b2c3d4e-x7k2p", phase: v1alpha1.AllocationEnded, deleting: true, goneAt: 1}}, false)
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

// Which Allocations Close waits for: one being deleted, whatever its phase, and one whose job has ended, failed, been lost or been refused,
// the phases retention releases at once (internal/lifecycle, retentionFate); not a live one, whose job the cancel by tag ends.
//
//livecheck:none a unit test of the rows' close, with a double of hpcburst and a fake API; it runs no row
func TestCloseWaitsForAnAllocationThatIsBeingDeletedOrWhoseJobEnded(t *testing.T) {
	now := metav1.Now()
	for _, phase := range []v1alpha1.AllocationPhase{"", v1alpha1.AllocationSubmitting, v1alpha1.AllocationSubmissionUnknown, v1alpha1.AllocationHeld,
		v1alpha1.AllocationPending, v1alpha1.AllocationRunning, v1alpha1.AllocationEnded, v1alpha1.AllocationFailed, v1alpha1.AllocationLost, v1alpha1.AllocationRefused} {
		a := &v1alpha1.Allocation{}
		a.Status.AtProvider.Phase = phase
		ended := phase == v1alpha1.AllocationEnded || phase == v1alpha1.AllocationFailed || phase == v1alpha1.AllocationLost || phase == v1alpha1.AllocationRefused
		if got := AllocationLeaving(a); got != ended {
			t.Errorf("phase %q, not being deleted: leaving %t, want %t", phase, got, ended)
		}
		a.DeletionTimestamp = &now
		if !AllocationLeaving(a) {
			t.Errorf("phase %q, being deleted: not leaving", phase)
		}
	}
}
