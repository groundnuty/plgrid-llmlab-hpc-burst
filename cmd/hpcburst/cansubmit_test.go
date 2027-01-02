package main

// hpcburst can-submit through the command, over a controller-runtime fake client and the fake Slurm (HBEP-11, Can
// anything still submit; issue #834). Every Provider's profile and credentials are read by the real
// slurm.ProfileReader from real mode-600 files, so the credentials check is the controller's own; only the step
// after it, the batch connection, is the command's injectable seam, handed slurm.NewBatch over a fakeslurm session.
//
// What the tests hold to, worked out from the design text and not from the command's output:
//   - A deployment is classified by deploymentspec.ShutsDown, the lifecycle controller's own test. No test here has
//     a copy of its rule: the population writes the specs the controller's cases name, and the expected class and
//     reason of each is the design's word for it (held, ended, being deleted, managed, windowed, able to submit).
//   - Every SAFE population is proven by a flip: start from a population whose verdict is SAFE (exit 0), add ONE
//     live item, and the verdict is UNSAFE (exit 1) with exactly one reason. A SAFE verdict that no single live item
//     can flip would prove nothing, so each kind of live item has its own flip, and the base itself reads a cluster
//     Provider's queue (one listing, asserted) so that "no live job" is a read result and not an absence of reading.
//   - Jobs are matched by EXACT tag. A live job named like a dead Allocation's tag plus a suffix, or minus a digit,
//     leaves the verdict SAFE; a prefix match would flip it.
//   - Every run is also a guard test: the fake client fails the test on any write, and the fake Slurm's call log must
//     hold only squeue listings and leave every job as it was.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

var csNow = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

const (
	csPart = "example-gpu"
	csNs1  = "ns-one"
	csNs2  = "ns-two"
	// csMain is the cluster Provider whose queue is read; the Provider kinds below are named for what they are.
	csMain = "p-main"
	// csMaybeOurs is an Allocation-name part that fits the Provider p-main, as the controller names its Allocations
	// (p-main, '-', 5 of [a-z0-9]): a tag-shaped job with it that matches no Allocation may be this stack's (UNKNOWN).
	csMaybeOurs = "p-main-zz9zz"
	csManaged   = "p-managed"
)

// csRunner is the fake Slurm's session, except that a job whose name is in states is listed in the state the test
// gives it: the fake has no control for SUSPENDED, CONFIGURING, PREEMPTED, OUT_OF_MEMORY, BOOT_FAIL or DEADLINE, and
// the rest of the listing, the clock and the call log stay the fake's own. fakeslurm itself is not changed.
type csRunner struct {
	*fakeslurm.Session
	t      *testing.T
	states map[string][]string
	// noSubmit names jobs whose submit time the listing leaves out, as a listing that gives none.
	noSubmit map[string]bool
}

func (r *csRunner) Run(ctx context.Context, cmd slurm.Command) (slurm.Result, error) {
	res, err := r.Session.Run(ctx, cmd)
	if err != nil || (len(r.states) == 0 && len(r.noSubmit) == 0) || !strings.HasPrefix(cmd.Line, "squeue ") {
		return res, err
	}
	var doc map[string]any
	if err := json.Unmarshal(res.Stdout, &doc); err != nil {
		r.t.Fatalf("the fake's squeue reply is not JSON: %v", err)
	}
	jobs, _ := doc["jobs"].([]any)
	for _, j := range jobs {
		job := j.(map[string]any)
		if st, ok := r.states[job["name"].(string)]; ok {
			l := make([]any, len(st))
			for i, s := range st {
				l[i] = s
			}
			job["job_state"] = l
		}
		if r.noSubmit[job["name"].(string)] {
			delete(job, "submit_time")
		}
	}
	out, err := json.Marshal(doc)
	if err != nil {
		r.t.Fatalf("encode the squeue reply: %v", err)
	}
	res.Stdout = out
	return res, nil
}

// csWorld is one population: the API's objects and the cluster behind each cluster Provider.
type csWorld struct {
	t         *testing.T
	clock     *pfake.Clock
	dir       string
	creds     string
	objs      []client.Object
	plats     map[string]*fakeslurm.Platform
	runners   map[string]*csRunner
	listFail  map[string]error // by list kind: "ModelDeploymentList"
	clientErr error
	// restore and restoreErr are the state directory's restore record as the command would read it.
	restore    *launcher.RestoreRecord
	restoreErr error
	// stackID and stackIDErr are the state directory's stack id as the command would read it; noStateDir is
	// --kubeconfig's case.
	stackID    string
	stackIDErr error
	noStateDir bool
	writes     int
	onWrite    func(what string) // nil: a write fails the test
	// ran holds, per Provider, the calls the fake cluster logged DURING the last run of the command; the test's own
	// setup (the sbatch of each job) is not among them.
	ran map[string][]fakeslurm.Call
}

func newCSWorld(t *testing.T) *csWorld {
	t.Helper()
	dir, err := os.MkdirTemp("", "cs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	key := filepath.Join(dir, "key")
	creds := filepath.Join(dir, "creds")
	// Mode 600 and owned by this user, as the controller demands of both files; the key is checked, never read.
	if err := os.WriteFile(key, []byte("not a real key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(creds, []byte("Host example\n  HostName login.example.org\n  User example-user\n  IdentityFile "+key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	w := &csWorld{t: t, clock: pfake.NewClock(csNow), dir: dir, creds: creds,
		plats: map[string]*fakeslurm.Platform{}, runners: map[string]*csRunner{}, listFail: map[string]error{}, ran: map[string][]fakeslurm.Call{}}
	arch := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH]
	d := func(v string) *v1alpha1.Duration { x := v1alpha1.Duration(v); return &x }
	one, two := int32(1), int32(2)
	mem := resource.MustParse("2Gi")
	w.add(&v1alpha1.PlatformProfile{ObjectMeta: metav1.ObjectMeta{Name: "prof-batch"}, Spec: v1alpha1.PlatformProfileSpec{
		ProviderKind: v1alpha1.PlatformBatch, HoldRelease: true, JSONDataParser: "v0.0.42", StagingDir: "$SCRATCH/stage", InflightWindow: d("5m"),
		Partitions: []v1alpha1.PartitionProfile{{Name: csPart, AcceleratorClass: v1alpha1.AcceleratorClass{GPUModel: "example-gpu-model", CPUArch: arch},
			MaxTime: d("30m"), GPUsPerNode: &one, CPUsPerGPU: &two, MemPerGPU: &mem}},
	}})
	w.add(&v1alpha1.PlatformProfile{ObjectMeta: metav1.ObjectMeta{Name: "prof-managed"}, Spec: v1alpha1.PlatformProfileSpec{ProviderKind: v1alpha1.PlatformManaged}})
	return w
}

func (w *csWorld) add(o ...client.Object) { w.objs = append(w.objs, o...) }

// cluster adds a cluster Provider on its own fake cluster. The cluster lists an ended job for 10 s after it ends
// (Athena's shape), and the clock never moves, so an ended job of the test IS in the listing and the command must
// leave it out by its state: with the default shape the fake drops it at once and a "recently ended job is not
// counted" check would pass without the command having done anything.
func (w *csWorld) cluster(name string) *fakeslurm.Platform {
	w.t.Helper()
	plat := fakeslurm.New(w.clock, fakeslurm.Config{NotListed: fakeslurm.NotListedAthena, Partitions: []fakeslurm.Partition{{Name: csPart}}})
	sess := plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": "/home/example-user", "SCRATCH": "/scratch/example-user"}})
	w.plats[name] = plat
	w.runners[name] = &csRunner{Session: sess, t: w.t, states: map[string][]string{}}
	w.add(&v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-batch"}, AllowedPartitions: []string{csPart},
		CredentialsRef: &v1alpha1.CredentialsReference{File: w.creds},
	}})
	return plat
}

func (w *csWorld) managed(name string) {
	w.add(&v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-managed"},
	}})
}

// How a job stands on its cluster.
type jobHow int

const (
	jobEnded           jobHow = iota // COMPLETED, still listed
	jobPending                       // PENDING
	jobHeld                          // PENDING on a user hold
	jobRunning                       // RUNNING
	jobRequeuedRunning               // RUNNING again after a requeue: restart count 1
	jobRequeuedPending               // PENDING after a requeue
	jobCompleting                    // COMPLETED with the COMPLETING flag
)

// submit sends a job named name to the cluster of Provider prov, straight to the fake past the code under test, and
// puts it in the state how says. It returns the job ID.
func (w *csWorld) submit(prov, name string, how jobHow) int {
	w.t.Helper()
	return w.submitMarked(prov, name, "", how)
}

// submitMarked is submit with the job's --comment, when comment is not "".
func (w *csWorld) submitMarked(prov, name, comment string, how jobHow) int {
	w.t.Helper()
	plat := w.plats[prov]
	line := "sbatch --parsable --job-name=" + name + " --partition=" + csPart + " --wrap=true"
	if comment != "" {
		line += " --comment=" + comment
	}
	if how == jobHeld {
		line += " --hold"
	}
	res, err := w.runners[prov].Session.Run(context.Background(), slurm.Command{Line: line})
	if err != nil || res.ExitCode != 0 {
		w.t.Fatalf("sbatch %s: %v exit %d %s", name, err, res.ExitCode, res.Stderr)
	}
	var id int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(res.Stdout)), "%d", &id); err != nil {
		w.t.Fatalf("sbatch printed %q", res.Stdout)
	}
	must := func(err error) {
		w.t.Helper()
		if err != nil {
			w.t.Fatalf("job %d (%s): %v", id, name, err)
		}
	}
	switch how {
	case jobPending, jobHeld:
	case jobRunning:
		must(plat.Start(id))
	case jobEnded:
		must(plat.Start(id))
		must(plat.End(id, fakeslurm.Completed))
	case jobCompleting:
		must(plat.Start(id))
		must(plat.End(id, fakeslurm.Completed))
		must(plat.HoldCompleting(id, true))
	case jobRequeuedRunning:
		must(plat.Start(id))
		must(plat.Requeue(id))
		must(plat.Start(id))
	case jobRequeuedPending:
		must(plat.Start(id))
		must(plat.Requeue(id))
	default:
		w.t.Fatalf("no such job state %d", how)
	}
	return id
}

// rewrite makes squeue list the named job of the Provider's cluster in the given state, whatever the fake holds.
func (w *csWorld) rewrite(prov, name string, state ...string) { w.runners[prov].states[name] = state }

func csDeployment(ns, name string, instances int32, end *time.Time) *v1alpha1.ModelDeployment {
	md := &v1alpha1.ModelDeployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1alpha1.ModelDeploymentSpec{Instances: instances, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{}}},
	}
	if end != nil {
		t := metav1.NewTime(*end)
		md.Spec.EndTime = &t
	}
	return md
}

func csInstance(ns, name, alloc string, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1alpha1.InstanceSpec{AllocationRef: v1alpha1.ObjectReference{Name: alloc}},
		Status:     v1alpha1.InstanceStatus{Phase: phase},
	}
}

// csAlloc is an Allocation of Provider prov; its job tag is returned with it.
func csAlloc(ns, name, uid, prov, md string, phase v1alpha1.AllocationPhase, completing bool) (*v1alpha1.Allocation, string) {
	a := &v1alpha1.Allocation{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Spec: v1alpha1.AllocationSpec{
			ProviderConfigReference: &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: prov},
			ModelDeploymentRef:      &v1alpha1.ObjectReference{Name: md},
			ForProvider:             v1alpha1.AllocationParameters{Batch: &v1alpha1.BatchParameters{Partition: csPart}},
		},
		Status: v1alpha1.AllocationStatus{AtProvider: v1alpha1.AllocationObservation{Phase: phase, JobCompleting: completing}},
	}
	return a, v1alpha1.JobTag(ns, name, a.UID)
}

func (w *csWorld) alloc(ns, name, uid, prov, md string, phase v1alpha1.AllocationPhase, completing bool) string {
	a, tag := csAlloc(ns, name, uid, prov, md, phase, completing)
	w.add(a)
	return tag
}

// input is what the command runs on: a fake client that fails the test on any write, and the fake clusters behind
// an opener that records every Provider whose queue was opened.
func (w *csWorld) input() canSubmitInput {
	w.t.Helper()
	objs := make([]client.Object, len(w.objs))
	for i, o := range w.objs {
		objs[i] = o.DeepCopyObject().(client.Object)
	}
	refuse := func(what string) error {
		w.writes++
		if w.onWrite != nil {
			w.onWrite(what)
		} else {
			w.t.Errorf("the command wrote to the API: %s", what)
		}
		return errors.New("the test's API refuses writes")
	}
	c := clientfake.NewClientBuilder().WithScheme(acctScheme(w.t)).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := w.listFail[reflect.TypeOf(list).Elem().Name()]; err != nil {
				return err
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return refuse("create")
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return refuse("update")
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return refuse("patch")
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return refuse("delete")
		},
		DeleteAllOf: func(context.Context, client.WithWatch, client.Object, ...client.DeleteAllOfOption) error {
			return refuse("deleteAllOf")
		},
		SubResourceCreate: func(context.Context, client.Client, string, client.Object, client.Object, ...client.SubResourceCreateOption) error {
			return refuse("subresource create")
		},
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return refuse("subresource update")
		},
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return refuse("subresource patch")
		},
	}).Build()
	open := func(v slurm.Validated) (queueLister, io.Closer, error) {
		r, ok := w.runners[v.Settings.Provider]
		if !ok {
			w.t.Errorf("the command opened a queue for Provider %q, which has no cluster in the test", v.Settings.Provider)
			return nil, nil, errors.New("no cluster")
		}
		// Every read is fresh, as the production batch's is; the clock is the test's.
		fresh := slurm.Options{Clock: w.clock, PollInterval: time.Nanosecond, BusyInterval: time.Nanosecond}
		return slurm.NewBatch(r, v.Profile, v.Settings, fresh), nopCloser{}, nil
	}
	in := canSubmitInput{Client: c, Open: open, Now: csNow, ClientErr: w.clientErr, Restore: w.restore, RestoreErr: w.restoreErr,
		StackID: w.stackID, StackIDErr: w.stackIDErr, NoStateDir: w.noStateDir}
	return in
}

// csResult is one run of the command: its exit code, its JSON report and the raw JSON.
type csResult struct {
	code int
	rep  *canSubmitReport
	raw  string
}

// run runs the command in --json mode, and checks the guard on the way out: no API write was made (the client fails
// the test on one), and the fake clusters were asked for nothing but squeue listings and hold every job as it was.
func (w *csWorld) run() csResult {
	w.t.Helper()
	before := map[string][]fakeslurm.Job{}
	setup := map[string]int{}
	for n, p := range w.plats {
		before[n], setup[n] = p.Jobs(), len(p.Calls())
	}
	var out bytes.Buffer
	code := runCanSubmit(context.Background(), w.input(), true, &out)
	for n, p := range w.plats {
		w.ran[n] = p.Calls()[setup[n]:]
		if err := onlyQueueListing(w.ran[n]); err != nil {
			w.t.Errorf("Provider %s's cluster: %v", n, err)
		}
		if !reflect.DeepEqual(before[n], p.Jobs()) {
			w.t.Errorf("Provider %s's cluster: a job changed during the command", n)
		}
	}
	var env canSubmitEnvelope
	if err := json.Unmarshal(out.Bytes(), &env); err != nil {
		w.t.Fatalf("not JSON: %v\n%s", err, out.String())
	}
	if env.SchemaVersion != 1 || env.CanSubmit == nil {
		w.t.Fatalf("the envelope is %+v, want schemaVersion 1 and a canSubmit report:\n%s", env, out.String())
	}
	return csResult{code: code, rep: env.CanSubmit, raw: out.String()}
}

// onlyQueueListing is the cluster half of the guard: every call the fake logged is the queue listing, squeue --me
// --json=v0.0.42 (the profile's version), and nothing else (no sbatch, scancel, scontrol, sacct, cat or srun).
func onlyQueueListing(calls []fakeslurm.Call) error {
	for _, c := range calls {
		if got := strings.Join(c.Words, " "); got != "squeue --me --json=v0.0.42" {
			return fmt.Errorf("a command other than the queue listing ran: %q", got)
		}
	}
	return nil
}

// reasons are the report's reasons of one kind.
func (r csResult) reasons(kind string) []string {
	var out []string
	for _, x := range r.rep.Reasons {
		if x.Kind == kind {
			out = append(out, x.Text)
		}
	}
	return out
}

func (r csResult) provider(name string) canSubmitProvider {
	for _, p := range r.rep.Providers {
		if p.Name == name {
			return p
		}
	}
	return canSubmitProvider{}
}

// wantExit checks the exit code and the verdict together: 0 safe, 1 unsafe, 3 unknown.
func (r csResult) wantExit(t *testing.T, code int, verdict string) {
	t.Helper()
	if r.code != code || r.rep.Verdict != verdict {
		t.Errorf("exit %d, verdict %q; want exit %d, verdict %q\nreasons: %v", r.code, r.rep.Verdict, code, verdict, r.rep.Reasons)
	}
}

// csBase is a population whose verdict is SAFE, and proven so by flips: every deployment is shut down (held, ended,
// being deleted, managed, and one in a second namespace), the one Instance has ended, every Allocation is dead and
// none has a completing job, and the one cluster Provider's queue is READ and holds only jobs the command must not
// count: the stack's own job that ended (still listed), another name under the same login, and a tag-shaped job of
// another stack that has ended. A managed Provider stands beside it, and Operations of every kind of finish.
// How the stack's job J stands is the one thing a flip may change, through how; everything else is added by the flip.
func csBase(t *testing.T, how jobHow) (*csWorld, string) {
	t.Helper()
	w := newCSWorld(t)
	w.cluster(csMain)
	w.managed(csManaged)
	past := csNow.Add(-time.Hour)
	deleting := csDeployment(csNs1, "md-deleting", 1, nil)
	deleting.Finalizers = []string{"example.test/hold"}
	del := metav1.NewTime(csNow.Add(-time.Minute))
	deleting.DeletionTimestamp = &del
	managed := csDeployment(csNs1, "md-managed", 1, nil)
	managed.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{}}
	w.add(csDeployment(csNs1, "md-held", 0, nil), csDeployment(csNs1, "md-ended", 1, &past), deleting, managed,
		csDeployment(csNs2, "md-second-held", 0, nil))
	w.add(csInstance(csNs1, "inst-ended", "alloc-ended", v1alpha1.InstanceEnded))
	for _, p := range []struct {
		name  string
		phase v1alpha1.AllocationPhase
	}{{"alloc-ended", v1alpha1.AllocationEnded}, {"alloc-failed", v1alpha1.AllocationFailed}, {"alloc-lost", v1alpha1.AllocationLost}, {"alloc-refused", v1alpha1.AllocationRefused}} {
		w.alloc(csNs1, p.name, "uid-"+p.name, csMain, "md-held", p.phase, false)
	}
	w.alloc(csNs2, "alloc-second-ended", "uid-second", csMain, "md-second-held", v1alpha1.AllocationEnded, false)
	tagJ := w.alloc(csNs1, "alloc-job", "uid-job", csMain, "md-held", v1alpha1.AllocationEnded, false)
	w.submit(csMain, tagJ, how)
	// Another name under the same login: not the framework's, and live, so a count of the login's jobs would show it.
	w.submit(csMain, "other-session", jobPending)
	// A tag-shaped job of another stack that has ended: ignored, as only a live one makes UNKNOWN.
	w.submit(csMain, v1alpha1.JobTag(csNs1, "elsewhere", "uid-elsewhere"), jobEnded)
	// Operations: finished ones (a PartlyFailed one is finished only with status.finishedAt set), an unconfirmed one,
	// and two confirmed and not finished, an Executing one and a PartlyFailed one still retried: information only.
	w.add(csOperation("op-done", true, v1alpha1.OperationPhaseDone, false), csOperation("op-stale", true, v1alpha1.OperationPhaseStale, false),
		csOperation("op-refused", true, v1alpha1.OperationPhaseRefused, false),
		csOperation("op-partly-failed-final", true, v1alpha1.OperationPhasePartlyFailed, true),
		csOperation("op-planned", false, v1alpha1.OperationPhasePlanned, false),
		csOperation("op-executing", true, v1alpha1.OperationPhaseExecuting, false),
		csOperation("op-partly-failed-retried", true, v1alpha1.OperationPhasePartlyFailed, false))
	return w, tagJ
}

// csOperation is an Operation of ns-one on md-held, confirmed or not, with status.finishedAt set or not.
func csOperation(name string, confirm bool, phase v1alpha1.OperationPhase, finished bool) *v1alpha1.Operation {
	o := &v1alpha1.Operation{ObjectMeta: metav1.ObjectMeta{Namespace: csNs1, Name: name},
		Spec:   v1alpha1.OperationSpec{Action: v1alpha1.OperationActionScale, ModelDeploymentRef: v1alpha1.ObjectReference{Name: "md-held"}, Owner: "example-owner"},
		Status: v1alpha1.OperationStatus{Phase: phase}}
	if confirm {
		o.Spec.Confirm = &v1alpha1.OperationConfirm{PlanID: "plan-1"}
	}
	if finished {
		t := metav1.NewTime(csNow.Add(-time.Minute))
		o.Status.FinishedAt = &t
	}
	return o
}

// The base is SAFE, and it is proven to read: exactly one queue listing, the stack's ended job listed and not
// counted, the other name ignored, the managed Provider neither read nor counted as not read.
func TestCanSubmitBaseIsSafe(t *testing.T) {
	w, tagJ := csBase(t, jobEnded)
	r := w.run()
	r.wantExit(t, 0, verdictSafe)
	if len(r.rep.Reasons) != 0 {
		t.Errorf("a SAFE verdict with reasons: %v", r.rep.Reasons)
	}
	if n := len(w.ran[csMain]); n != 1 || strings.Join(w.ran[csMain][0].Words, " ") != "squeue --me --json=v0.0.42" {
		t.Errorf("%d calls on the cluster Provider during the command, want exactly one: the queue listing; a SAFE verdict that read nothing proves nothing", n)
	}
	p := r.provider(csMain)
	if p.Kind != "cluster" || p.Queue != queueRead || p.Listed != 3 {
		t.Errorf("Provider %s = %+v, want a cluster Provider whose queue was read and listed 3 jobs", csMain, p)
	}
	if len(p.Jobs) != 1 || p.Jobs[0].Name != tagJ || p.Jobs[0].Live || p.Jobs[0].Allocation != csNs1+"/alloc-job" || strings.Join(p.Jobs[0].State, ",") != "COMPLETED" {
		t.Errorf("the stack's jobs = %+v, want the one ended job %s, listed as COMPLETED and not live", p.Jobs, tagJ)
	}
	if p.Ignored != 2 || len(p.Unmatched) != 0 {
		t.Errorf("ignored %d, unmatched %v; want 2 ignored (another name, an ended tag-shaped stranger) and none unmatched", p.Ignored, p.Unmatched)
	}
	if m := r.provider(csManaged); m.Kind != "managed" || m.Queue != queueManaged || m.Error != "" {
		t.Errorf("the managed Provider = %+v, want kind managed, queue none and no error", m)
	}
	if got := r.rep.Seen; got != (canSubmitSeen{ModelDeployments: 5, Instances: 1, Allocations: 6, Providers: 2}) {
		t.Errorf("seen %+v, want 5 ModelDeployments, 1 Instance, 6 Allocations and 2 Providers", got)
	}
	// The classes are the design's words for the controller's cases.
	want := map[string][2]string{
		csNs1 + "/md-held": {classShutDown, "held"}, csNs1 + "/md-ended": {classShutDown, "ended"},
		csNs1 + "/md-deleting": {classShutDown, "being deleted"}, csNs1 + "/md-managed": {classShutDown, "managed"},
		csNs2 + "/md-second-held": {classShutDown, "held"},
	}
	for _, d := range r.rep.Deployments {
		if g := want[d.Namespace+"/"+d.Name]; d.Class != g[0] || d.Reason != g[1] {
			t.Errorf("deployment %s/%s: class %q reason %q; want %q %q", d.Namespace, d.Name, d.Class, d.Reason, g[0], g[1])
		}
		delete(want, d.Namespace+"/"+d.Name)
	}
	if len(want) != 0 {
		t.Errorf("deployments not reported: %v", want)
	}
	// Only the confirmed Operations that are not finished are listed, and they change nothing: the Executing one, and
	// the PartlyFailed one whose failures are still retried (no finishedAt), which holds the slot as an Executing one
	// does. The PartlyFailed one with finishedAt set is finished and not listed.
	var ops []string
	for _, o := range r.rep.Operations {
		ops = append(ops, o.Name+" "+o.Phase)
	}
	if !reflect.DeepEqual(ops, []string{"op-executing Executing", "op-partly-failed-retried PartlyFailed"}) {
		t.Errorf("operations %q, want op-executing and op-partly-failed-retried only", ops)
	}
}

// An Operation is open when confirmed and not finished, the lifecycle controller's own reading (isExecuting for
// Executing and PartlyFailed): Done, Stale and Refused are finished; PartlyFailed is finished only with finishedAt set.
func TestCanSubmitOperationIsOpen(t *testing.T) {
	for _, c := range []struct {
		phase    v1alpha1.OperationPhase
		confirm  bool
		finished bool
		want     bool
	}{
		{"", true, false, true}, // no phase yet: not finished
		{v1alpha1.OperationPhasePlanning, true, false, true},
		{v1alpha1.OperationPhasePlanned, true, false, true},
		{v1alpha1.OperationPhaseAwaitingApproval, true, false, true},
		{v1alpha1.OperationPhaseExecuting, true, false, true},
		{v1alpha1.OperationPhasePartlyFailed, true, false, true},
		{v1alpha1.OperationPhasePartlyFailed, true, true, false},
		{v1alpha1.OperationPhaseDone, true, false, false},
		{v1alpha1.OperationPhaseStale, true, false, false},
		{v1alpha1.OperationPhaseRefused, true, false, false},
		{v1alpha1.OperationPhaseExecuting, false, false, false}, // not confirmed
		{v1alpha1.OperationPhasePartlyFailed, false, false, false},
	} {
		if got := operationIsOpen(csOperation("op", c.confirm, c.phase, c.finished)); got != c.want {
			t.Errorf("phase %q, confirmed %t, finishedAt set %t: open %t, want %t", c.phase, c.confirm, c.finished, got, c.want)
		}
	}
}

// flip adds one live item to the SAFE base: UNSAFE, exit 1, exactly one reason naming it, every part still read.
func flip(t *testing.T, how jobHow, item func(w *csWorld, tagJ string), wantInReason string) {
	t.Helper()
	w, tagJ := csBase(t, how)
	if item != nil {
		item(w, tagJ)
	}
	r := w.run()
	r.wantExit(t, 1, verdictUnsafe)
	if u := r.reasons(verdictUnsafe); len(u) != 1 || !strings.Contains(u[0], wantInReason) {
		t.Errorf("unsafe reasons %q; want exactly one, naming %q", u, wantInReason)
	}
	if k := r.reasons(verdictUnknown); len(k) != 0 {
		t.Errorf("unknown reasons %q; the population reads every part", k)
	}
}

// Each kind of deployment that can still submit flips the base, whichever namespace it is in.
func TestCanSubmitADeploymentThatCanSubmitFlipsTheBase(t *testing.T) {
	far := csNow.Add(30 * 24 * time.Hour)
	soon := csNow.Add(time.Minute)
	for _, c := range []struct {
		name  string
		md    *v1alpha1.ModelDeployment
		class string
		want  string
	}{
		{"instances 1 and a far endTime", csDeployment(csNs1, "md-windowed", 1, &far), classWindowed, csNs1 + "/md-windowed can submit until 2027-01-25T12:00:00Z"},
		{"an endTime a minute ahead", csDeployment(csNs1, "md-soon", 1, &soon), classWindowed, csNs1 + "/md-soon can submit until 2026-12-26T12:01:00Z"},
		{"instances 1 and no endTime", csDeployment(csNs1, "md-able", 1, nil), classAble, csNs1 + "/md-able can submit"},
		{"able to submit in a second namespace", csDeployment(csNs2, "md-able2", 3, nil), classAble, csNs2 + "/md-able2 can submit"},
	} {
		t.Run(c.name, func(t *testing.T) {
			flip(t, jobEnded, func(w *csWorld, _ string) { w.add(c.md) }, c.want)
			// The same population again for the class: a flip reports only the verdict.
			w, _ := csBase(t, jobEnded)
			w.add(c.md.DeepCopy())
			r := w.run()
			found := false
			for _, d := range r.rep.Deployments {
				if d.Name == c.md.Name && d.Namespace == c.md.Namespace {
					found = true
					if d.Class != c.class {
						t.Errorf("class %q, want %q", d.Class, c.class)
					}
					if (c.class == classWindowed) != (d.EndTime != nil) {
						t.Errorf("endTime %v for class %q", d.EndTime, d.Class)
					}
				}
			}
			if !found {
				t.Errorf("deployment %s not reported", c.md.Name)
			}
		})
	}
}

// Each phase of a live Instance flips the base; only ended does not.
func TestCanSubmitALiveInstanceFlipsTheBase(t *testing.T) {
	for _, ph := range []v1alpha1.InstancePhase{"", v1alpha1.InstancePending, v1alpha1.InstanceStarting, v1alpha1.InstanceVerifying, v1alpha1.InstanceReady, v1alpha1.InstanceDraining} {
		t.Run("phase "+string(ph), func(t *testing.T) {
			flip(t, jobEnded, func(w *csWorld, _ string) {
				w.add(csInstance(csNs1, "inst-live", "alloc-ended", ph))
			}, "Instance "+csNs1+"/inst-live is live")
		})
	}
}

// Each live phase of an Allocation flips the base, a Submitting one under a held deployment among them (the
// Provider's controller submits it whatever its deployment's state), and so does each dead phase with a completing job.
func TestCanSubmitALiveAllocationFlipsTheBase(t *testing.T) {
	for _, ph := range []v1alpha1.AllocationPhase{"", v1alpha1.AllocationSubmitting, v1alpha1.AllocationSubmissionUnknown, v1alpha1.AllocationHeld, v1alpha1.AllocationPending, v1alpha1.AllocationRunning} {
		t.Run("phase "+string(ph), func(t *testing.T) {
			flip(t, jobEnded, func(w *csWorld, _ string) {
				w.alloc(csNs1, "alloc-live", "uid-live", csMain, "md-held", ph, false)
			}, "Allocation "+csNs1+"/alloc-live is live")
		})
	}
	for _, ph := range []v1alpha1.AllocationPhase{v1alpha1.AllocationEnded, v1alpha1.AllocationFailed, v1alpha1.AllocationLost, v1alpha1.AllocationRefused} {
		t.Run("phase "+string(ph)+" with a completing job", func(t *testing.T) {
			flip(t, jobEnded, func(w *csWorld, _ string) {
				w.alloc(csNs1, "alloc-completing", "uid-completing", csMain, "md-held", ph, true)
			}, "Allocation "+csNs1+"/alloc-completing is live (phase "+string(ph)+", a job is completing)")
		})
	}
}

// Each state of a live job of the stack flips the base, read from the scheduler's own state.
func TestCanSubmitALiveJobFlipsTheBase(t *testing.T) {
	for _, c := range []struct {
		name    string
		how     jobHow
		rewrite []string // the state squeue lists instead of the fake's own
		state   string   // what the report shows
	}{
		{"pending", jobPending, nil, "PENDING"},
		{"held", jobHeld, nil, "PENDING"},
		{"running", jobRunning, nil, "RUNNING"},
		{"requeued and running again", jobRequeuedRunning, nil, "RUNNING"},
		{"requeued and pending", jobRequeuedPending, nil, "PENDING"},
		{"completing", jobCompleting, nil, "COMPLETED,COMPLETING"},
		{"suspended", jobRunning, []string{"SUSPENDED"}, "SUSPENDED"},
		{"configuring", jobRunning, []string{"RUNNING", "CONFIGURING"}, "RUNNING,CONFIGURING"},
		{"requeued state", jobRunning, []string{"REQUEUED"}, "REQUEUED"},
		{"a requeued state with the completing flag", jobRunning, []string{"REQUEUED", "COMPLETING"}, "REQUEUED,COMPLETING"},
	} {
		t.Run(c.name, func(t *testing.T) {
			flip(t, c.how, func(w *csWorld, tagJ string) {
				if c.rewrite != nil {
					w.rewrite(csMain, tagJ, c.rewrite...)
				}
			}, "of Allocation "+csNs1+"/alloc-job is live on Provider "+csMain+" (state "+c.state+")")
		})
	}
	// Each final state with the completing flag is live too: the end state is set while processes may still run.
	for _, st := range finalStatesLiteral {
		t.Run(st+" completing", func(t *testing.T) {
			flip(t, jobRunning, func(w *csWorld, tagJ string) { w.rewrite(csMain, tagJ, st, "COMPLETING") },
				"(state "+st+",COMPLETING)")
		})
	}
}

// The scheduler's final states, written out from the design text and not read from the command's table.
var finalStatesLiteral = []string{"COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "NODE_FAIL", "PREEMPTED", "OUT_OF_MEMORY", "BOOT_FAIL", "DEADLINE"}

// A job in a final state and not completing is not live, whichever final state: the verdict stays SAFE, and the job is
// listed as the stack's and not live (so the state was read, not the job missed).
func TestCanSubmitAFinalJobStateIsNotLive(t *testing.T) {
	for _, st := range finalStatesLiteral {
		t.Run(st, func(t *testing.T) {
			w, tagJ := csBase(t, jobRunning)
			w.rewrite(csMain, tagJ, st)
			r := w.run()
			r.wantExit(t, 0, verdictSafe)
			p := r.provider(csMain)
			if len(p.Jobs) != 1 || p.Jobs[0].Name != tagJ || p.Jobs[0].Live || strings.Join(p.Jobs[0].State, ",") != st {
				t.Errorf("jobs %+v, want the stack's job listed in %s and not live", p.Jobs, st)
			}
		})
	}
}

// The phase the provider derives is not what counts: a requeued job that runs again is Failed by SlurmPhase, and the
// command still counts it, by its state RUNNING.
func TestCanSubmitCountsARequeuedJobByItsStateNotItsPhase(t *testing.T) {
	w, tagJ := csBase(t, jobRequeuedRunning)
	in := w.input()
	v, err := (&slurm.ProfileReader{Reader: in.Client}).Read(context.Background(), csMain)
	if err != nil {
		t.Fatal(err)
	}
	q, _, err := in.Open(v)
	if err != nil {
		t.Fatal(err)
	}
	// The provider's own view of the listing, which the command does not use: Queue, with a phase for each job.
	jobs, err := q.(*slurm.Batch).Queue(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, j := range jobs {
		if j.Name == tagJ {
			found = true
			if j.Phase != v1alpha1.AllocationFailed || j.State[0] != "RUNNING" || j.RestartCount != 1 {
				t.Errorf("the provider's view of the job: phase %s, state %v, restarts %d; want Failed, RUNNING, 1: the population must separate state from phase", j.Phase, j.State, j.RestartCount)
			}
		}
	}
	if !found {
		t.Fatalf("the requeued job is not listed")
	}
	r := w.run()
	r.wantExit(t, 1, verdictUnsafe)
}

// A job is the stack's by its EXACT tag. A name that is a dead Allocation's tag with a suffix, or with a digit left
// off, is no tag and no job of the stack, and the verdict stays SAFE: a match by prefix would flip it. A live job
// whose tag differs from an Allocation's of the same name only in its hash (the other UID: another stack's) is
// tag-shaped and unmatched, and makes the verdict UNKNOWN.
func TestCanSubmitMatchesByExactTag(t *testing.T) {
	t.Run("a longer name and a shorter hash are not the stack's", func(t *testing.T) {
		w, tagJ := csBase(t, jobEnded)
		w.submit(csMain, tagJ+"-extra", jobRunning)
		w.submit(csMain, tagJ[:len(tagJ)-1], jobRunning)
		w.submit(csMain, strings.TrimSuffix(tagJ[:len(tagJ)-12], "-"), jobRunning) // the tag without its hash
		r := w.run()
		r.wantExit(t, 0, verdictSafe)
		if p := r.provider(csMain); len(p.Jobs) != 1 || len(p.Unmatched) != 0 || p.Ignored != 5 {
			t.Errorf("jobs %v, unmatched %v, ignored %d; want only the ended job matched and five names ignored", p.Jobs, p.Unmatched, p.Ignored)
		}
	})
	t.Run("the same Allocation name under another UID is unmatched", func(t *testing.T) {
		w, tagJ := csBase(t, jobEnded)
		// An Allocation named as the controller names one on p-main, and a stranger of the same name under another UID.
		same := w.alloc(csNs1, "p-main-sam3e", "uid-same", csMain, "md-held", v1alpha1.AllocationEnded, false)
		stranger := v1alpha1.JobTag(csNs1, "p-main-sam3e", "uid-another-stack")
		if stranger == same || stranger[:len(stranger)-12] != same[:len(same)-12] {
			t.Fatalf("the stranger %s must differ from %s only in its hash", stranger, same)
		}
		w.submit(csMain, stranger, jobRunning)
		r := w.run()
		r.wantExit(t, 3, verdictUnknown)
		p := r.provider(csMain)
		if len(p.Unmatched) != 1 || p.Unmatched[0].Name != stranger || len(p.Jobs) != 1 || p.Jobs[0].Name != tagJ {
			t.Errorf("jobs %+v, unmatched %+v; want the ended job matched and the stranger unmatched", p.Jobs, p.Unmatched)
		}
		if k := r.reasons(verdictUnknown); len(k) != 1 || !strings.Contains(k[0], stranger) {
			t.Errorf("unknown reasons %q, want one naming %s", k, stranger)
		}
	})
}

// A tag whose Allocation-name part was cut at 40 characters can end in '-': the tag then holds "--" before the hash.
// The job of such an Allocation is matched exactly and counts; the shape that keeps a live stranger of that form
// UNKNOWN allows it.
func TestCanSubmitTagCutAt40CharactersEndingInADash(t *testing.T) {
	name := strings.Repeat("a", 39) + "-bcd" // the 40th character is '-'
	w, _ := csBase(t, jobEnded)
	tag := w.alloc(csNs1, name, "uid-long", csMain, "md-held", v1alpha1.AllocationEnded, false)
	if !strings.HasPrefix(tag, "hb-"+strings.Repeat("a", 39)+"--") || len(tag) != 3+40+1+12 {
		t.Fatalf("the tag %q is not the 40-character cut of the name followed by -<12 hex>", tag)
	}
	w.submit(csMain, tag, jobRunning)
	r := w.run()
	r.wantExit(t, 1, verdictUnsafe)
	if u := r.reasons(verdictUnsafe); len(u) != 1 || !strings.Contains(u[0], tag) || !strings.Contains(u[0], csNs1+"/"+name) {
		t.Errorf("unsafe reasons %q, want one for the job %s of Allocation %s", u, tag, name)
	}
	// The same name of a stranger (another UID) is tag-shaped, whatever its dash; it fits the 39-character Provider that
	// an accounting record names (its Allocation names cut at 40 end in the dash), so it may be this stack's.
	w2, _ := csBase(t, jobEnded)
	w2.add(acctRecord(csNs1, "acct-long", recJSON(strings.Repeat("a", 39), csPart, 60, "")))
	w2.submit(csMain, v1alpha1.JobTag(csNs1, name, "uid-other"), jobPending)
	r2 := w2.run()
	r2.wantExit(t, 3, verdictUnknown)
}

// The shape of a tag is what JobTag can make: hb-, 1 to 40 characters of [a-z0-9.-], '-', 12 lowercase hex digits.
func TestTagShape(t *testing.T) {
	hex12 := "0123456789ab"
	for _, c := range []struct {
		name string
		in   string
		want bool
	}{
		{"one character", "hb-a-" + hex12, true},
		{"forty characters", "hb-" + strings.Repeat("a", 40) + "-" + hex12, true},
		{"forty characters ending in a dash", "hb-" + strings.Repeat("a", 39) + "--" + hex12, true},
		{"dots and digits", "hb-a.b0-" + hex12, true},
		{"no name", "hb--" + hex12, false},
		{"forty-one characters", "hb-" + strings.Repeat("a", 41) + "-" + hex12, false},
		{"eleven hex digits", "hb-a-" + hex12[:11], false},
		{"thirteen hex digits", "hb-a-" + hex12 + "c", false},
		{"an uppercase hex digit", "hb-a-0123456789aB", false},
		{"an uppercase name", "hb-A-" + hex12, false},
		{"another prefix", "xb-a-" + hex12, false},
		{"a suffix", "hb-a-" + hex12 + "-x", false},
		{"an underscore", "hb-a_b-" + hex12, false},
	} {
		if got := tagShape.MatchString(c.in); got != c.want {
			t.Errorf("%s: tagShape.MatchString(%q) = %t, want %t", c.name, c.in, got, c.want)
		}
	}
}

// A live tag-shaped job that matches none of the stack's Allocations is UNKNOWN, whichever its live state. An ended one
// is ignored (the base holds one).
func TestCanSubmitAStrangerWithATagShapeIsUnknown(t *testing.T) {
	for _, c := range []struct {
		name string
		how  jobHow
	}{{"running", jobRunning}, {"pending", jobPending}, {"held", jobHeld}, {"requeued", jobRequeuedRunning}, {"completing", jobCompleting}} {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			stranger := v1alpha1.JobTag(csNs2, csMaybeOurs, "uid-not-ours")
			w.submit(csMain, stranger, c.how)
			r := w.run()
			r.wantExit(t, 3, verdictUnknown)
			if u := r.reasons(verdictUnsafe); len(u) != 0 {
				t.Errorf("unsafe reasons %q", u)
			}
			if p := r.provider(csMain); len(p.Unmatched) != 1 || p.Unmatched[0].Name != stranger {
				t.Errorf("unmatched %+v, want the stranger %s", p.Unmatched, stranger)
			}
		})
	}
}

// Parts that cannot be read make the verdict UNKNOWN, each alone on the SAFE base; UNKNOWN is never SAFE.
func TestCanSubmitAPartThatCannotBeReadIsUnknown(t *testing.T) {
	cases := []struct {
		name string
		do   func(w *csWorld)
		want string // in the unknown reason
	}{
		{"the queue cannot be read", func(w *csWorld) { w.plats[csMain].FailNext(1, slurm.ErrTransport) }, "the queue of Provider " + csMain + " was not read"},
		{"a credentials file others can read", func(w *csWorld) {
			if err := os.Chmod(w.creds, 0o644); err != nil {
				w.t.Fatal(err)
			}
		}, "its mode is 644"},
		{"a Provider whose PlatformProfile is missing", func(w *csWorld) {
			w.cluster("p-noprofile")
			for _, o := range w.objs {
				if p, ok := o.(*v1alpha1.Provider); ok && p.Name == "p-noprofile" {
					p.Spec.PlatformProfileRef.Name = "no-such-profile"
				}
			}
		}, "the queue of Provider p-noprofile was not read"},
		{"the ModelDeployments cannot be listed", func(w *csWorld) { w.listFail["ModelDeploymentList"] = errors.New("list refused") }, "the ModelDeployments were not read"},
		{"the Instances cannot be listed", func(w *csWorld) { w.listFail["InstanceList"] = errors.New("list refused") }, "the Instances were not read"},
		{"the Allocations cannot be listed", func(w *csWorld) { w.listFail["AllocationList"] = errors.New("list refused") }, "the Allocations were not read"},
		{"the Operations cannot be listed", func(w *csWorld) { w.listFail["OperationList"] = errors.New("list refused") }, "the Operations were not read"},
		{"the Providers cannot be listed", func(w *csWorld) { w.listFail["ProviderList"] = errors.New("list refused") }, "the Providers were not read"},
		{"the PlatformProfiles cannot be listed", func(w *csWorld) { w.listFail["PlatformProfileList"] = errors.New("list refused") }, "the PlatformProfiles were not read"},
		{"the API cannot be reached", func(w *csWorld) { w.clientErr = errors.New("read the kubeconfig: no such file") }, "the API was not read"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			c.do(w)
			r := w.run()
			r.wantExit(t, 3, verdictUnknown)
			if u := r.reasons(verdictUnsafe); len(u) != 0 {
				t.Errorf("unsafe reasons %q on a SAFE population with one part unread", u)
			}
			k := r.reasons(verdictUnknown)
			if len(k) == 0 || !strings.Contains(strings.Join(k, "\n"), c.want) {
				t.Errorf("unknown reasons %q, want one naming %q", k, c.want)
			}
		})
	}
	// The Providers' kinds: an unlisted PlatformProfile list leaves the managed Provider unreadable as a cluster one,
	// so it is not skipped as managed, and the unread profiles are why.
	t.Run("a managed Provider is not skipped when the profiles were not read", func(t *testing.T) {
		w, _ := csBase(t, jobEnded)
		w.listFail["PlatformProfileList"] = errors.New("list refused")
		r := w.run()
		if m := r.provider(csManaged); m.Queue != queueNotRead {
			t.Errorf("the managed Provider = %+v, want its queue not read: its kind was not known", m)
		}
	})
	t.Run("a credentials file others can read makes no call to its cluster", func(t *testing.T) {
		w, _ := csBase(t, jobEnded)
		if err := os.Chmod(w.creds, 0o644); err != nil {
			t.Fatal(err)
		}
		r := w.run()
		if n := len(w.ran[csMain]); n != 0 {
			t.Errorf("%d calls to a cluster whose credentials were refused, want 0", n)
		}
		if p := r.provider(csMain); p.Queue != queueNotRead || !strings.Contains(p.Error, "credentials") {
			t.Errorf("Provider %+v, want its queue not read for its credentials", p)
		}
	})
}

// UNSAFE wins over UNKNOWN: a fact seen live or able to submit stands whatever else could not be read.
func TestCanSubmitUnsafeWinsOverUnknown(t *testing.T) {
	far := csNow.Add(time.Hour)
	for _, c := range []struct {
		name string
		do   func(w *csWorld)
	}{
		{"a windowed deployment and an unreadable queue", func(w *csWorld) {
			w.add(csDeployment(csNs1, "md-windowed", 1, &far))
			w.plats[csMain].FailNext(1, slurm.ErrTransport)
		}},
		{"a windowed deployment and an unreadable Allocation list", func(w *csWorld) {
			w.add(csDeployment(csNs1, "md-windowed", 1, &far))
			w.listFail["AllocationList"] = errors.New("list refused")
		}},
		{"a live Instance and an unmatched tag-shaped job", func(w *csWorld) {
			w.add(csInstance(csNs1, "inst-live", "alloc-ended", v1alpha1.InstanceReady))
			w.submit(csMain, v1alpha1.JobTag(csNs2, csMaybeOurs, "uid-not-ours"), jobRunning)
		}},
		{"a live Instance and a Provider whose profile is missing", func(w *csWorld) {
			w.add(csInstance(csNs1, "inst-live", "alloc-ended", v1alpha1.InstancePending))
			w.cluster("p-noprofile")
			for _, o := range w.objs {
				if p, ok := o.(*v1alpha1.Provider); ok && p.Name == "p-noprofile" {
					p.Spec.PlatformProfileRef.Name = "no-such-profile"
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			c.do(w)
			r := w.run()
			r.wantExit(t, 1, verdictUnsafe)
			if len(r.reasons(verdictUnsafe)) != 1 || len(r.reasons(verdictUnknown)) != 1 {
				t.Errorf("reasons %v, want one unsafe and one unknown, both listed", r.rep.Reasons)
			}
		})
	}
}

// The whole population of the design's test plan, through the command: what can submit, what is shut down, what
// is live and what is read, with the expected set written out from the design.
func TestCanSubmitThePopulationOfTheTestPlan(t *testing.T) {
	w := newCSWorld(t)
	w.cluster(csMain)
	w.cluster("p-down")
	w.managed(csManaged)
	far := csNow.Add(72 * time.Hour)
	past := csNow.Add(-time.Hour)
	deleting := csDeployment(csNs1, "md-deleting", 1, nil)
	deleting.Finalizers = []string{"example.test/hold"}
	del := metav1.NewTime(csNow.Add(-time.Minute))
	deleting.DeletionTimestamp = &del
	managed := csDeployment(csNs1, "md-managed", 1, nil)
	managed.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{}}
	w.add(csDeployment(csNs1, "md-able", 1, nil), csDeployment(csNs1, "md-windowed", 1, &far), csDeployment(csNs1, "md-held", 0, nil),
		csDeployment(csNs1, "md-ended", 1, &past), deleting, managed, csDeployment(csNs2, "md-second", 2, nil))
	w.add(csInstance(csNs1, "inst-ready", "alloc-submitting", v1alpha1.InstanceReady), csInstance(csNs1, "inst-gone", "alloc-job-live", v1alpha1.InstanceEnded))

	// A Submitting Allocation under a held deployment, an Allocation whose job is completing, and the jobs.
	w.alloc(csNs1, "alloc-submitting", "uid-submitting", csMain, "md-held", v1alpha1.AllocationSubmitting, false)
	tagCompleting := w.alloc(csNs1, "alloc-completing", "uid-completing", csMain, "md-held", v1alpha1.AllocationEnded, true)
	tagLive := w.alloc(csNs1, "alloc-job-live", "uid-job-live", csMain, "md-held", v1alpha1.AllocationLost, false)       // gone from the Provider's view, its job still runs
	tagRequeued := w.alloc(csNs1, "alloc-requeued", "uid-requeued", csMain, "md-held", v1alpha1.AllocationFailed, false) // what a requeue reads as
	tagSuspended := w.alloc(csNs1, "alloc-suspended", "uid-suspended", csMain, "md-held", v1alpha1.AllocationEnded, false)
	tagEnded := w.alloc(csNs1, "alloc-recent", "uid-recent", csMain, "md-held", v1alpha1.AllocationEnded, false)
	longName := strings.Repeat("a", 39) + "-bcd"
	tagLong := w.alloc(csNs2, longName, "uid-long", csMain, "md-second", v1alpha1.AllocationEnded, false)
	w.submit(csMain, tagCompleting, jobCompleting)
	w.submit(csMain, tagLive, jobRunning)
	w.submit(csMain, tagRequeued, jobRequeuedRunning)
	w.submit(csMain, tagSuspended, jobRunning)
	w.rewrite(csMain, tagSuspended, "SUSPENDED")
	w.submit(csMain, tagEnded, jobEnded)
	w.submit(csMain, tagLong, jobPending)
	w.submit(csMain, "somebody-elses-notebook", jobRunning)
	stranger := v1alpha1.JobTag(csNs1, csMaybeOurs, "uid-other-stack")
	w.submit(csMain, stranger, jobRunning)
	// A second cluster Provider whose queue cannot be read.
	w.plats["p-down"].FailNext(1, slurm.ErrTransport)

	r := w.run()
	r.wantExit(t, 1, verdictUnsafe)

	// The classes.
	wantDeployments := map[string][2]string{
		csNs1 + "/md-able": {classAble, ""}, csNs1 + "/md-windowed": {classWindowed, ""}, csNs1 + "/md-held": {classShutDown, "held"},
		csNs1 + "/md-ended": {classShutDown, "ended"}, csNs1 + "/md-deleting": {classShutDown, "being deleted"},
		csNs1 + "/md-managed": {classShutDown, "managed"}, csNs2 + "/md-second": {classAble, ""},
	}
	if len(r.rep.Deployments) != len(wantDeployments) {
		t.Errorf("%d deployments reported, want %d", len(r.rep.Deployments), len(wantDeployments))
	}
	for _, d := range r.rep.Deployments {
		g := wantDeployments[d.Namespace+"/"+d.Name]
		if d.Class != g[0] || d.Reason != g[1] {
			t.Errorf("deployment %s/%s: %q %q, want %q %q", d.Namespace, d.Name, d.Class, d.Reason, g[0], g[1])
		}
		if d.Name == "md-windowed" && (d.EndTime == nil || !d.EndTime.Equal(far)) {
			t.Errorf("the windowed deployment's end is %v, want %v", d.EndTime, far)
		}
	}

	// What is live: one Instance (the ended one is not listed) and two Allocations.
	if len(r.rep.Instances) != 1 || r.rep.Instances[0].Name != "inst-ready" {
		t.Errorf("live Instances %+v, want inst-ready only", r.rep.Instances)
	}
	var liveAllocs []string
	for _, a := range r.rep.Allocations {
		liveAllocs = append(liveAllocs, a.Name)
	}
	if !reflect.DeepEqual(liveAllocs, []string{"alloc-completing", "alloc-submitting"}) {
		t.Errorf("live Allocations %v, want alloc-completing and alloc-submitting (every other Allocation of the population is dead)", liveAllocs)
	}

	// The jobs of the stack: five live, one ended (not counted); the notebook ignored; the stranger unmatched.
	p := r.provider(csMain)
	live := map[string]bool{}
	for _, j := range p.Jobs {
		if j.Live {
			live[j.Name] = true
		}
	}
	wantLive := map[string]bool{tagCompleting: true, tagLive: true, tagRequeued: true, tagSuspended: true, tagLong: true}
	if !reflect.DeepEqual(live, wantLive) || len(p.Jobs) != 6 {
		t.Errorf("live jobs of the stack %v among %d, want exactly %v among 6 (the ended job %s is listed and not live)", live, len(p.Jobs), wantLive, tagEnded)
	}
	if p.Listed != 8 || p.Ignored != 1 || len(p.Unmatched) != 1 || p.Unmatched[0].Name != stranger {
		t.Errorf("listed %d, ignored %d, unmatched %+v; want 8, 1 and the stranger %s", p.Listed, p.Ignored, p.Unmatched, stranger)
	}
	if d := r.provider("p-down"); d.Queue != queueNotRead || d.Error == "" {
		t.Errorf("p-down = %+v, want its queue not read, with the reason", d)
	}

	// The reasons: 3 deployments, 1 Instance, 2 Allocations and 5 jobs make UNSAFE; the stranger and p-down make UNKNOWN too.
	if u := r.reasons(verdictUnsafe); len(u) != 11 {
		t.Errorf("%d unsafe reasons, want 11:\n%s", len(u), strings.Join(u, "\n"))
	}
	if k := r.reasons(verdictUnknown); len(k) != 2 {
		t.Errorf("%d unknown reasons, want 2:\n%s", len(k), strings.Join(k, "\n"))
	}

	// The text shows the same: every class, the verdict and the unmatched job. The unreadable queue is read again,
	// and fails again.
	w.plats["p-down"].FailNext(1, slurm.ErrTransport)
	var out bytes.Buffer
	if code := runCanSubmit(context.Background(), w.input(), false, &out); code != exitUnsafe {
		t.Errorf("text mode: exit %d, want %d", code, exitUnsafe)
	}
	for _, want := range []string{
		canSubmitHeading,
		csNs1 + "/md-able: able to submit: no endTime",
		csNs1 + "/md-windowed: windowed: can submit until 2026-12-29T12:00:00Z",
		csNs1 + "/md-held: shut down (held)",
		csNs1 + "/md-ended: shut down (ended)",
		csNs1 + "/md-deleting: shut down (being deleted)",
		csNs1 + "/md-managed: shut down (managed)",
		csNs2 + "/md-second: able to submit: no endTime",
		"p-managed (managed): no queue, nothing to read",
		"p-down (cluster): queue NOT READ:",
		"UNMATCHED job",
		"verdict: UNSAFE",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the text lacks %q:\n%s", want, out.String())
		}
	}
}

// The guard: no API write, and no cluster call but the queue listing. Every other test checks it on its way out;
// this one holds it on the largest population, and shows that the guard can fail: a write through the same client
// is counted, and the call check names a command that is not the listing.
func TestCanSubmitWritesNothing(t *testing.T) {
	w, _ := csBase(t, jobRunning)
	far := csNow.Add(time.Hour)
	w.add(csDeployment(csNs1, "md-windowed", 1, &far), csInstance(csNs1, "inst-live", "alloc-ended", v1alpha1.InstanceReady))
	w.cluster("p-second")
	r := w.run()
	r.wantExit(t, 1, verdictUnsafe)
	if w.writes != 0 {
		t.Errorf("%d API writes", w.writes)
	}
	for n := range w.plats {
		if len(w.ran[n]) != 1 {
			t.Errorf("cluster of %s: %d calls during the command, want exactly one, the listing", n, len(w.ran[n]))
		}
	}

	// The guard can fail. A write through the test's client is refused and counted.
	w2 := newCSWorld(t)
	w2.onWrite = func(string) {} // the guard's failure, expected here
	c := w2.input().Client.(client.Client)
	if err := c.Create(context.Background(), &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "x"}}); err == nil || w2.writes != 1 {
		t.Errorf("the API guard let a create through: err %v, writes %d", err, w2.writes)
	}
	// And the cluster guard names any command that is not the listing.
	for _, line := range []string{"sbatch --parsable --wrap=true", "scancel 1001", "sacct --json", "squeue --json", "squeue --me", "squeue --me --json"} {
		if err := onlyQueueListing([]fakeslurm.Call{{Words: strings.Fields(line)}}); err == nil {
			t.Errorf("the cluster guard accepted %q", line)
		}
	}
	if err := onlyQueueListing([]fakeslurm.Call{{Words: []string{"squeue", "--me", "--json=v0.0.42"}}}); err != nil {
		t.Errorf("the cluster guard refused the queue listing: %v", err)
	}
}

// The JSON output is an envelope: schemaVersion 1 and the report under canSubmit, with no boolean anywhere that a
// consumer could read UNKNOWN as safe from, lists that are always arrays, and times in RFC 3339.
func TestCanSubmitJSONShape(t *testing.T) {
	w, _ := csBase(t, jobEnded)
	far := csNow.Add(time.Hour)
	w.add(csDeployment(csNs1, "md-windowed", 1, &far))
	r := w.run()
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(r.raw), &top); err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 || string(top["schemaVersion"]) != "1" {
		t.Errorf("the envelope has keys %v, want schemaVersion 1 and canSubmit only", keys(top))
	}
	var rep map[string]json.RawMessage
	if err := json.Unmarshal(top["canSubmit"], &rep); err != nil {
		t.Fatalf("canSubmit is not an object: %v", err)
	}
	for _, k := range []string{"verdict", "reasons", "readAt", "seen", "deployments", "instances", "allocations", "providers", "operations"} {
		if _, ok := rep[k]; !ok {
			t.Errorf("canSubmit lacks %q:\n%s", k, r.raw)
		}
	}
	for _, k := range []string{"reasons", "deployments", "instances", "allocations", "providers", "operations"} {
		if !strings.HasPrefix(string(rep[k]), "[") {
			t.Errorf("%s = %s, want an array even when empty", k, rep[k])
		}
	}
	if string(rep["verdict"]) != `"unsafe"` || string(rep["readAt"]) != `"2026-12-26T12:00:00Z"` {
		t.Errorf("verdict %s, readAt %s", rep["verdict"], rep["readAt"])
	}
	for k, v := range rep {
		if k == "nothingWillSubmit" {
			// No verdict, and there only when true (TestCanSubmitSaysWhenNothingWillSubmit); this population has a deployment.
			t.Errorf("canSubmit.nothingWillSubmit = %s on a population with deployments and Allocations", v)
			continue
		}
		if string(v) == "true" || string(v) == "false" {
			t.Errorf("canSubmit.%s = %s: the report holds no boolean for a consumer to read UNKNOWN from", k, v)
		}
	}
	if _, ok := rep["canSubmit"]; ok {
		t.Errorf("the report holds a canSubmit of its own")
	}
	// An UNKNOWN verdict says so, and nothing in it is a boolean for "can submit".
	w2, _ := csBase(t, jobEnded)
	w2.clientErr = errors.New("no kubeconfig")
	r2 := w2.run()
	if r2.code != exitUnknown || r2.rep.Verdict != verdictUnknown || !strings.Contains(r2.raw, `"verdict": "unknown"`) {
		t.Errorf("exit %d, verdict %q:\n%s", r2.code, r2.rep.Verdict, r2.raw)
	}
}

func keys(m map[string]json.RawMessage) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// The command line: the help, a usage error exits 2, and a kubeconfig or state directory that cannot be used is the
// API not read (UNKNOWN, exit 3), never the failure whose exit code (1) means UNSAFE here.
func TestCanSubmitCommandLine(t *testing.T) {
	code, out, errs := runInProcess(t, "can-submit", "-h")
	if code != exitOK || !strings.Contains(out+errs, "hpcburst can-submit") || !strings.Contains(out+errs, "--json") {
		t.Errorf("can-submit -h: exit %d, output %q", code, out+errs)
	}
	for _, args := range [][]string{{"--no-such-flag"}, {"extra"}, {"--state-dir", "x", "--kubeconfig", "y"}} {
		if code, _, _ := runInProcess(t, append([]string{"can-submit"}, args...)...); code != exitUsage {
			t.Errorf("can-submit %v: exit %d, want %d", args, code, exitUsage)
		}
	}
	for _, args := range [][]string{{"--kubeconfig", t.TempDir() + "/no-such-kubeconfig"}, {"--state-dir", t.TempDir()}} {
		code, out, errs := runInProcess(t, append([]string{"can-submit"}, args...)...)
		if code != exitUnknown || !strings.Contains(out, "verdict: UNKNOWN") || !strings.Contains(out, "the API was not read") || errs != "" {
			t.Errorf("can-submit %v: exit %d, stdout %q, stderr %q; want exit 3 and an UNKNOWN verdict naming the API", args, code, out, errs)
		}
	}
	code, out, _ = runInProcess(t, "can-submit", "--json", "--kubeconfig", t.TempDir()+"/no-such-kubeconfig")
	if code != exitUnknown || !strings.Contains(out, `"verdict": "unknown"`) || !strings.Contains(out, `"schemaVersion": 1`) {
		t.Errorf("--json with no kubeconfig: exit %d, stdout %q", code, out)
	}
	if code, out, _ := runInProcess(t, "-h"); code != exitOK || !strings.Contains(out, "can-submit") {
		t.Errorf("hpcburst -h: exit %d, stdout %q, want the summary to list can-submit", code, out)
	}
}

// The production opener builds the Provider controller's batch (a slurm.Batch over an ssh transport) from the
// validated credentials, makes its control directory private and removes it when the run is done, and connects to
// nothing by itself: no cluster is reached until the first listing.
func TestCanSubmitProductionOpenerBuildsTheBatchAndCleansUp(t *testing.T) {
	// A short base: sshrun caps the control socket's path at 90 bytes, and the opener adds about 55 to the base's.
	base := shortTmp(t, false)
	if len(base) > 30 {
		d, err := os.MkdirTemp("/tmp", "cs")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(d) })
		base = d
	}
	t.Setenv("XDG_RUNTIME_DIR", base)
	open, done := sshQueueOpener()
	v := slurm.Validated{
		Settings: provider.Settings{Provider: "example-provider"},
		SSH:      slurm.SSHConfig{HostName: "login.example.org", User: "example-user", IdentityFile: base + "/key"},
	}
	q, closer, err := open(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := q.(*slurm.Batch); !ok {
		t.Errorf("the opener made a %T, want the controller's *slurm.Batch", q)
	}
	dirs, _ := filepath.Glob(filepath.Join(base, "hpcburst-cs-*"))
	if len(dirs) != 1 {
		t.Fatalf("control directories %v, want exactly one under XDG_RUNTIME_DIR", dirs)
	}
	if fi, err := os.Stat(dirs[0]); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the control directory %v (%v), want mode 700", fi, err)
	}
	if err := closer.Close(); err != nil {
		t.Errorf("Close of a transport that never connected: %v", err)
	}
	done()
	if left, _ := filepath.Glob(filepath.Join(base, "hpcburst-cs-*")); len(left) != 0 {
		t.Errorf("the control directory was left behind: %v", left)
	}
}

// States the scheduler can list that the plugin has no phase for (or none at all): SlurmPhase refuses them, so Queue
// fails the whole listing on any one job in them. can-submit reads the states themselves, so one job of another name
// under the same login cannot hide the stack's jobs, and a job in such a state is read as live (a state that cannot be
// read is not a final one).
var csUnknownStates = [][]string{{"SPECIAL_EXIT"}, {"RESIZING"}, {"STAGE_OUT"}, {}}

func csStateText(st []string) string { return strings.Join(st, ",") }

func TestCanSubmitAJobInAnUnknownStateDoesNotHideTheListing(t *testing.T) {
	for _, st := range csUnknownStates {
		name := "state " + csStateText(st)
		if len(st) == 0 {
			name = "no state"
		}
		t.Run("a foreign job in "+name+" beside a live job of the stack is UNSAFE, not UNKNOWN", func(t *testing.T) {
			flip(t, jobRunning, func(w *csWorld, _ string) {
				w.submit(csMain, "somebody-elses", jobRunning)
				w.rewrite(csMain, "somebody-elses", st...)
			}, "of Allocation "+csNs1+"/alloc-job is live on Provider "+csMain+" (state RUNNING)")
		})
		t.Run("a job of the stack in "+name+" is live", func(t *testing.T) {
			flip(t, jobRunning, func(w *csWorld, tagJ string) { w.rewrite(csMain, tagJ, st...) },
				"of Allocation "+csNs1+"/alloc-job is live on Provider "+csMain+" (state "+csStateText(st)+")")
		})
		t.Run("a tag-shaped stranger in "+name+" is UNKNOWN", func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			stranger := v1alpha1.JobTag(csNs2, csMaybeOurs, "uid-not-ours")
			w.submit(csMain, stranger, jobRunning)
			w.rewrite(csMain, stranger, st...)
			r := w.run()
			r.wantExit(t, 3, verdictUnknown)
			if p := r.provider(csMain); p.Queue != queueRead || len(p.Unmatched) != 1 || p.Unmatched[0].Name != stranger {
				t.Errorf("Provider %+v, want its queue read and the stranger unmatched", p)
			}
		})
		t.Run("a foreign job in "+name+" alone leaves the base SAFE", func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			w.submit(csMain, "somebody-elses", jobRunning)
			w.rewrite(csMain, "somebody-elses", st...)
			r := w.run()
			r.wantExit(t, 0, verdictSafe)
			// The queue was read, with the foreign job among the ignored: three names of the base and this one.
			if p := r.provider(csMain); p.Queue != queueRead || p.Listed != 4 || p.Ignored != 3 {
				t.Errorf("Provider %+v, want its queue read, 4 jobs listed and 3 ignored", p)
			}
		})
	}
}

// A kubeconfig whose parse error would quote a bearer token never shows the token, in the text or in the JSON, on stdout
// or stderr, whether it is named by --kubeconfig or is the state directory's; the API is then not read, so UNKNOWN (3)
// with a message that names the file and the kind of fault (agentcli's, which the commands that act as the caller use).
func TestCanSubmitNeverPrintsACredentialOfAKubeconfig(t *testing.T) {
	const tokOne, tokTwo = "tok-should-never-print-one", "tok-should-never-print-two"
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// Two users of one name: client-go's own error prints the list of users, tokens included.
	dup := write("dup", "apiVersion: v1\nkind: Config\nclusters: [{name: c, cluster: {server: \"http://127.0.0.1:1\"}}]\n"+
		"users:\n- {name: u, user: {token: "+tokOne+"}}\n- {name: u, user: {token: "+tokTwo+"}}\n"+
		"contexts: [{name: x, context: {cluster: c, user: u}}]\ncurrent-context: x\n")
	garbled := write("garbled", "users: [{name: u, user: {token: "+tokOne+"}"+"\n\t not yaml: [")
	dangling := write("dangling", "apiVersion: v1\nkind: Config\nclusters: [{name: c, cluster: {server: \"http://127.0.0.1:1\"}}]\n"+
		"users: [{name: other, user: {token: "+tokTwo+"}}]\ncontexts: [{name: x, context: {cluster: c, user: other}}]\ncurrent-context: nope\n")
	for name, path := range map[string]string{"two users of one name": dup, "unparsable": garbled, "a current context that does not exist": dangling} {
		for _, asJSON := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, json %t", name, asJSON), func(t *testing.T) {
				// Named by --kubeconfig, and as the kubeconfig of a state directory.
				state := t.TempDir()
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(state, "kubeconfig"), data, 0o600); err != nil {
					t.Fatal(err)
				}
				for _, args := range [][]string{{"--kubeconfig", path}, {"--state-dir", state}} {
					if asJSON {
						args = append(args, "--json")
					}
					code, out, errs := runInProcess(t, append([]string{"can-submit"}, args...)...)
					if code != exitUnknown {
						t.Errorf("%v: exit %d, want %d (the API was not read)", args, code, exitUnknown)
					}
					for _, tok := range []string{tokOne, tokTwo} {
						if strings.Contains(out+errs, tok) {
							t.Errorf("%v: a bearer token was printed:\nstdout %q\nstderr %q", args, out, errs)
						}
					}
					if !strings.Contains(out, "the API was not read") || !strings.Contains(out, "kubeconfig") {
						t.Errorf("%v: stdout %q, want the API not read, naming the kubeconfig", args, out)
					}
					if asJSON && !strings.Contains(out, `"verdict": "unknown"`) {
						t.Errorf("%v: stdout %q, want the unknown verdict", args, out)
					}
				}
			})
		}
	}
	// The message for two users of one name is the fixed one.
	code, out, _ := runInProcess(t, "can-submit", "--kubeconfig", dup)
	if code != exitUnknown || !strings.Contains(out, "is not a valid kubeconfig") {
		t.Errorf("two users of one name: exit %d, stdout %q, want agentcli's fixed message", code, out)
	}
}

// A flag that is given and empty is a usage error, whatever the way it is given; so is giving both. An empty
// kubeconfig file is not the default API or the in-cluster one: the API is not read (3), and the message says the file
// holds no configuration.
func TestCanSubmitRefusesAnEmptyFlagAndAnEmptyKubeconfig(t *testing.T) {
	// The default state directory is an empty one of the test's, so a command that fell back to it would find no
	// kubeconfig and exit 3, not 2; and the in-cluster variables are set, so a fallback to them would show.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	t.Setenv("KUBECONFIG", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	for _, args := range [][]string{
		{"--kubeconfig", ""}, {"--kubeconfig="}, {"--state-dir", ""}, {"--state-dir="},
		{"--state-dir", "", "--kubeconfig", ""}, {"--state-dir", "x", "--kubeconfig", "y"}, {"--json", "--kubeconfig", ""},
	} {
		code, out, errs := runInProcess(t, append([]string{"can-submit"}, args...)...)
		if code != exitUsage || out != "" || errs == "" {
			t.Errorf("%q: exit %d, stdout %q, stderr %q; want a usage error (2) before any read", args, code, out, errs)
		}
	}
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	if err := os.WriteFile(filepath.Join(state, "kubeconfig"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"--kubeconfig", empty}, {"--state-dir", state}} {
		code, out, errs := runInProcess(t, append([]string{"can-submit"}, args...)...)
		if code != exitUnknown || !strings.Contains(out, "holds no configuration") || strings.Contains(out+errs, "in-cluster") {
			t.Errorf("%v: exit %d, stdout %q, stderr %q; want UNKNOWN (3), the file holding no configuration, and no in-cluster try", args, code, out, errs)
		}
	}
}

// HBEP-11, Can anything still submit, on a login shared with another framework stack: a live tag-shaped job that matches
// none of the stack's Allocations is another stack's (listed, not counted) only when its Allocation-name part fits no
// Provider this stack has, current or named by an accounting record, and both were read whole. Otherwise it is UNKNOWN.
// The accounting records decide only that: with no such job, their read does not change the verdict.
func TestCanSubmitOnALoginSharedWithAnotherStack(t *testing.T) {
	// Another stack's job, of Provider "sano-a100" (its Allocation name sano-a100-a16dq), live on the same login.
	foreign := v1alpha1.JobTag("their-ns", "sano-a100-a16dq", "uid-theirs")
	// A foreign Provider whose name has this stack's p-main as a proper prefix: p-main-x2's Allocation p-main-x2-abcde.
	prefixed := v1alpha1.JobTag("their-ns", "p-main-x2-abcde", "uid-theirs-2")
	t.Run("another stack's job keeps a SAFE population SAFE, listed apart with its Provider prefix", func(t *testing.T) {
		w, _ := csBase(t, jobEnded)
		w.submit(csMain, foreign, jobRunning)
		w.submit(csMain, prefixed, jobPending)
		r := w.run()
		r.wantExit(t, 0, verdictSafe)
		p := r.provider(csMain)
		if len(p.Unmatched) != 0 || len(p.Foreign) != 2 {
			t.Fatalf("unmatched %+v, foreign %+v; want none unmatched and both foreign", p.Unmatched, p.Foreign)
		}
		prefixes := map[string]string{}
		for _, j := range p.Foreign {
			prefixes[j.Name] = j.ProviderPrefix
		}
		if prefixes[foreign] != "sano-a100" || prefixes[prefixed] != "p-main-x2" {
			t.Errorf("Provider prefixes %v, want sano-a100 and p-main-x2", prefixes)
		}
		if !r.rep.Records.Read || len(r.rep.Reasons) != 0 {
			t.Errorf("records %+v, reasons %v; want the records read and no reason", r.rep.Records, r.rep.Reasons)
		}
		var out bytes.Buffer
		if code := runCanSubmit(context.Background(), w.input(), false, &out); code != exitOK {
			t.Errorf("text mode: exit %d, want 0", code)
		}
		for _, want := range []string{"2 of another stack", "another stack's job ", foreign, "Provider sano-a100…, not counted", "accounting records: read"} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("the text lacks %q:\n%s", want, out.String())
			}
		}
	})
	cases := []struct {
		name    string
		setup   func(w *csWorld)
		stray   string // the unmatched job's tag
		exit    int
		verdict string
		reason  string // a substring of the one unknown reason; empty for SAFE
	}{
		{"one that fits a current cluster Provider is UNKNOWN", nil,
			v1alpha1.JobTag(csNs2, csMaybeOurs, "uid-x"), 3, verdictUnknown, "fits p-main, a Provider of this stack"},
		{"one that fits a current managed Provider is UNKNOWN", nil,
			v1alpha1.JobTag(csNs2, "p-managed-ab12c", "uid-x"), 3, verdictUnknown, "fits p-managed, a Provider of this stack"},
		{"one that fits a Provider known only from an accounting record is UNKNOWN",
			func(w *csWorld) { w.add(acctRecord(csNs2, "acct-gone", recJSON("p-gone", csPart, 60, ""))) },
			v1alpha1.JobTag(csNs2, "p-gone-ab12c", "uid-x"), 3, verdictUnknown, "fits p-gone, a Provider this stack had (an accounting record names it)"},
		{"another stack's job with the accounting records not listed is UNKNOWN, never SAFE",
			func(w *csWorld) { w.listFail["ControllerRevisionList"] = errors.New("the API refuses the list") },
			foreign, 3, verdictUnknown, "the accounting records were not listed"},
		{"another stack's job with one record that does not parse is UNKNOWN, never SAFE",
			func(w *csWorld) { w.add(acctRecord(csNs2, "acct-broken", `[1]`)) }, // JSON, but not a record
			foreign, 3, verdictUnknown, "the accounting record " + csNs2 + "/acct-broken could not be read"},
		{"another stack's job with one record that names no Provider is UNKNOWN, never SAFE",
			func(w *csWorld) { w.add(acctRecord(csNs2, "acct-noprov", recJSON("", csPart, 60, ""))) },
			foreign, 3, verdictUnknown, "the accounting record " + csNs2 + "/acct-noprov could not be read"},
		{"with no unmatched tag-shaped job, the accounting records not listed leave SAFE",
			func(w *csWorld) { w.listFail["ControllerRevisionList"] = errors.New("the API refuses the list") },
			"", 0, verdictSafe, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			if c.setup != nil {
				c.setup(w)
			}
			if c.stray != "" {
				w.submit(csMain, c.stray, jobRunning)
			}
			r := w.run()
			r.wantExit(t, c.exit, c.verdict)
			p := r.provider(csMain)
			if c.reason == "" {
				if len(r.rep.Reasons) != 0 || len(p.Unmatched) != 0 {
					t.Errorf("reasons %v, unmatched %+v; want none", r.rep.Reasons, p.Unmatched)
				}
				return
			}
			if len(p.Foreign) != 0 || len(p.Unmatched) != 1 || p.Unmatched[0].Name != c.stray {
				t.Errorf("foreign %+v, unmatched %+v; want the job unmatched and none foreign", p.Foreign, p.Unmatched)
			}
			if k := r.reasons(verdictUnknown); len(k) != 1 || !strings.Contains(k[0], c.reason) || !strings.Contains(k[0], c.stray) {
				t.Errorf("unknown reasons %q, want one naming %s and saying %q", k, c.stray, c.reason)
			}
		})
	}
}

// The fit is what the lifecycle controller's naming can make (randomName: the Provider's name with trailing '-' and '.'
// trimmed, '-', 5 of [a-z0-9]; JobTag keeps 40 characters), at the boundaries the amendment names. The expected name
// parts are built here from that naming, not from fitsProvider.
func TestFitsProviderIsTheControllersNaming(t *testing.T) {
	named := func(p, suffix string) string { // the Allocation name the controller gives on p, cut as JobTag cuts it
		n := strings.TrimRight(p, "-.") + "-" + suffix
		return n[:min(40, len(n))]
	}
	alpha := func(k int) string { return strings.Repeat("q", k) }
	for _, p := range []string{"sano", "s." + alpha(32), alpha(34), alpha(35), alpha(39), alpha(40), alpha(45), "p-main.", "ends-in-dash-"} {
		real := named(p, "a1b2c")
		if !fitsProvider(real, p) {
			t.Errorf("Provider %q (%d): its real name part %q does not fit", p, len(p), real)
		}
		off := fitBoundaryOffs(p, real)
		for _, n := range off {
			if n != real && fitsProvider(n, p) {
				t.Errorf("Provider %q (%d): %q fits, and the controller cannot make it", p, len(p), n)
			}
		}
	}
	// The shared-login case of the live run: another stack's sano-a100 Allocation never fits this stack's opcheck-sano.
	if fitsProvider(named("sano-a100", "a16dq"), "opcheck-sano") || !fitsProvider(named("sano-a100", "a16dq"), "sano-a100") {
		t.Error("sano-a100's Allocation name must fit sano-a100 and not opcheck-sano")
	}
	// A proper-prefix Provider name: this stack's sano against another stack's sano-a100.
	if fitsProvider(named("sano-a100", "a16dq"), "sano") {
		t.Error("sano-a100's Allocation name fits sano")
	}
}

// fitBoundaryOffs are the name parts a character off the real one that the controller cannot make on p (HBEP-11's test plan): one a
// character longer (only below 40: a longer one has no tag's shape), one a character shorter, one with a '-' and one with a '.' in the
// 5-character tail where the cut at 40 keeps at least 3 of its characters, and one with its first character changed.
func fitBoundaryOffs(p, real string) []string {
	var off []string
	if len(real) < 40 {
		off = append(off, real+"x")
	}
	off = append(off, real[:len(real)-1])
	if kept := 40 - (len(strings.TrimRight(p, "-.")) + 1); kept >= 3 {
		n := func(suffix string) string { // as the controller would name it, with suffix in place of its 5 characters
			x := strings.TrimRight(p, "-.") + "-" + suffix
			return x[:min(40, len(x))]
		}
		off = append(off, n("a1-2c"), n("a1.2c"))
	}
	return append(off, "z"+real[1:])
}

// HBEP-11's fit boundaries through the command, on a population: a Provider of 4, 34, 35, 39, 40 and 45 characters that the
// stack had (an accounting record names it). A tag-shaped live job with the real name part fits it, so it may be this stack's:
// UNKNOWN. Each name part a character off fits no Provider of the stack: another stack's, and the population stays SAFE.
func TestCanSubmitFitBoundariesThroughTheCommand(t *testing.T) {
	q := func(k int) string { return strings.Repeat("q", k) }
	for _, p := range []string{"sano", q(34), q(35), q(39), q(40), q(45)} {
		real := (p + "-a1b2c")[:min(40, len(p)+6)]
		run := func(t *testing.T, n string) csResult {
			w, _ := csBase(t, jobEnded)
			w.add(acctRecord(csNs2, "acct-boundary", recJSON(p, csPart, 60, "")))
			w.submit(csMain, v1alpha1.JobTag("their-ns", n, "uid-boundary"), jobRunning)
			return w.run()
		}
		t.Run(fmt.Sprintf("%d characters, the real name part", len(p)), func(t *testing.T) {
			r := run(t, real)
			r.wantExit(t, 3, verdictUnknown)
			if k := r.reasons(verdictUnknown); len(k) != 1 || !strings.Contains(k[0], "fits "+p+", a Provider this stack had") {
				t.Errorf("unknown reasons %q, want one saying it fits %s", k, p)
			}
		})
		for _, n := range fitBoundaryOffs(p, real) {
			t.Run(fmt.Sprintf("%d characters, %q", len(p), n), func(t *testing.T) {
				r := run(t, n)
				r.wantExit(t, 0, verdictSafe)
				if f := r.provider(csMain).Foreign; len(f) != 1 {
					t.Errorf("foreign %+v, want the job a character off as another stack's", f)
				}
			})
		}
	}
}

// With the Allocations not read, no job is shown to match none of them, so none is another stack's: the foreign job stays unmatched,
// and the verdict is UNKNOWN.
func TestCanSubmitWithTheAllocationsUnreadNoJobIsAnotherStacks(t *testing.T) {
	foreign := v1alpha1.JobTag("their-ns", "sano-a100-a16dq", "uid-theirs")
	w, _ := csBase(t, jobEnded)
	w.listFail["AllocationList"] = errors.New("the API refuses the list")
	w.submit(csMain, foreign, jobRunning)
	r := w.run()
	r.wantExit(t, 3, verdictUnknown)
	p := r.provider(csMain)
	if len(p.Foreign) != 0 || len(p.Unmatched) != 1 || p.Unmatched[0].Name != foreign {
		t.Errorf("foreign %+v, unmatched %+v; want the job unmatched", p.Foreign, p.Unmatched)
	}
	found := false
	for _, k := range r.reasons(verdictUnknown) {
		found = found || (strings.Contains(k, foreign) && strings.Contains(k, "the Allocations were not read"))
	}
	if !found {
		t.Errorf("unknown reasons %q, want one naming %s and the Allocations not read", r.reasons(verdictUnknown), foreign)
	}
}

// The production client's scheme knows the accounting records' kind, or the list the fake client answers in tests would
// fail in production.
func TestCanSubmitSchemeKnowsTheAccountingRecords(t *testing.T) {
	s, err := canSubmitScheme()
	if err != nil {
		t.Fatal(err)
	}
	if !s.Recognizes(appsv1.SchemeGroupVersion.WithKind("ControllerRevisionList")) || !s.Recognizes(v1alpha1.GroupVersion.WithKind("ProviderList")) {
		t.Error("can-submit's scheme does not know ControllerRevisionList and ProviderList")
	}
}

// HBEP-11, Can anything still submit, a job submitted before a restore ((r2'), #856): a restore drops the Providers,
// Allocations and accounting records made after its backup while their jobs may still run, so while the state directory
// holds a restore record, an unmatched tag-shaped live job submitted before restoredAt plus the skew margin, or with no
// submit time, stays UNKNOWN whatever its fit; one submitted after it is judged by the fit. The fake cluster stamps a
// job's submit time from the test's clock, which reads csNow.
func TestCanSubmitAfterARestore(t *testing.T) {
	foreign := v1alpha1.JobTag("their-ns", "sano-a100-a16dq", "uid-theirs")
	at := func(d time.Duration) *launcher.RestoreRecord {
		return &launcher.RestoreRecord{RestoredAt: csNow.Add(d), Backup: "/backups/example"}
	}
	cases := []struct {
		name       string
		restore    *launcher.RestoreRecord
		restoreErr error
		withJob    bool
		exit       int
		verdict    string
		reason     string
	}{
		{"a foreign job submitted before the restore is UNKNOWN, naming the restore", at(time.Hour), nil, true, 3, verdictUnknown, "the store was restored at"},
		{"one submitted within the skew margin after it is UNKNOWN", at(-5 * time.Minute), nil, true, 3, verdictUnknown, "the store was restored at"},
		{"one submitted after the restore and its margin is another stack's: SAFE", at(-time.Hour), nil, true, 0, verdictSafe, ""},
		{"an unreadable restore record keeps it UNKNOWN", nil, errors.New("the restore record does not parse"), true, 3, verdictUnknown, "whether a restore could have orphaned it cannot be told"},
		{"one whose submit time the listing does not give is UNKNOWN, even long after the restore", at(-24 * time.Hour), nil, true, 3, verdictUnknown, "its submit time is unknown"},
		{"a restore alone, with no such job, leaves SAFE", at(time.Hour), nil, false, 0, verdictSafe, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			w.restore, w.restoreErr = c.restore, c.restoreErr
			if c.withJob {
				w.submit(csMain, foreign, jobRunning)
			}
			if strings.Contains(c.reason, "submit time is unknown") {
				if w.runners[csMain].noSubmit == nil {
					w.runners[csMain].noSubmit = map[string]bool{}
				}
				w.runners[csMain].noSubmit[foreign] = true
			}
			r := w.run()
			r.wantExit(t, c.exit, c.verdict)
			p := r.provider(csMain)
			if c.reason == "" {
				if len(r.rep.Reasons) != 0 || len(p.Unmatched) != 0 {
					t.Errorf("reasons %v, unmatched %+v; want none", r.rep.Reasons, p.Unmatched)
				}
				if c.withJob && (len(p.Foreign) != 1 || p.Foreign[0].SubmitTime == nil) {
					t.Errorf("foreign %+v, want the job, with its submit time", p.Foreign)
				}
				return
			}
			if len(p.Foreign) != 0 || len(p.Unmatched) != 1 || p.Unmatched[0].Name != foreign {
				t.Errorf("foreign %+v, unmatched %+v; want the job unmatched", p.Foreign, p.Unmatched)
			}
			if k := r.reasons(verdictUnknown); len(k) != 1 || !strings.Contains(k[0], c.reason) || !strings.Contains(k[0], foreign) {
				t.Errorf("unknown reasons %q, want one naming %s and saying %q", k, foreign, c.reason)
			}
			if r.rep.Restore == nil {
				t.Error("the report says nothing of the restore")
			}
		})
	}
}

// A job with no submit time is taken as submitted before the restore; with no restore record nothing is.
func TestSubmittedBeforeRestore(t *testing.T) {
	rec := &launcher.RestoreRecord{RestoredAt: csNow}
	before, inMargin, after := csNow.Add(-time.Minute), csNow.Add(restoreSkew-time.Second), csNow.Add(restoreSkew+time.Second)
	for _, c := range []struct {
		name string
		j    slurm.QueueState
		rec  *launcher.RestoreRecord
		want bool
	}{
		{"before", slurm.QueueState{SubmitTime: &before}, rec, true},
		{"within the margin", slurm.QueueState{SubmitTime: &inMargin}, rec, true},
		{"after the margin", slurm.QueueState{SubmitTime: &after}, rec, false},
		{"no submit time", slurm.QueueState{}, rec, true},
		{"no restore record", slurm.QueueState{SubmitTime: &before}, nil, false},
	} {
		if got := submittedBeforeRestore(c.j, c.rec); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// The command reads the restore record from the state directory; with --kubeconfig it reads no state directory, so a
// restore cannot be ruled out.
func TestCanSubmitReadsTheRestoreRecord(t *testing.T) {
	if rec, err := restoreOf(""); rec != nil || err == nil || !strings.Contains(err.Error(), "--kubeconfig") {
		t.Errorf("--kubeconfig: %v, %v; want no record and an error naming --kubeconfig", rec, err)
	}
	dir := t.TempDir()
	if rec, err := restoreOf(dir); rec != nil || err != nil {
		t.Errorf("no record: %v, %v; want none and no error", rec, err)
	}
	when := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	if err := os.WriteFile(filepath.Join(dir, launcher.RestoreRecordName), []byte(`{"restoredAt": "`+when.Format(time.RFC3339)+`", "backup": "b"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if rec, err := restoreOf(dir); err != nil || rec == nil || !rec.RestoredAt.Equal(when) {
		t.Errorf("a record: %v, %v; want it, restored at %s", rec, err, when)
	}
	for _, bad := range []string{`{"restoredAt": `, `{"backup": "b"}`} {
		if err := os.WriteFile(filepath.Join(dir, launcher.RestoreRecordName), []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if rec, err := restoreOf(dir); rec != nil || err == nil {
			t.Errorf("%s: %v, %v; want an error", bad, rec, err)
		}
	}
}

// The Provider prefix of another stack's job is its Allocation-name part less a final "-" and 5 characters of [a-z0-9],
// when the part is shorter than 40 characters and ends so; else the part itself (HBEP-11, Can anything still submit).
func TestProviderPrefix(t *testing.T) {
	forty := strings.Repeat("q", 34) + "-ab12c"
	for n, want := range map[string]string{
		"sano-a100-a16dq": "sano-a100", // the controller's naming
		"elsewhere":       "elsewhere", // no final "-" and 5
		"abc-de.fg":       "abc-de.fg", // a "." among the 5: not the controller's suffix
		"abc-de-fg":       "abc-de-fg", // a "-" among the 5
		"abc-AB12C":       "abc-AB12C", // not [a-z0-9]
		"x-ab12c":         "x",         // the shortest that ends so
		forty:             forty,       // 40 characters: cut, so the part itself
		forty[:39]:        forty[:39],  // 39, but its final 6 are not "-" and 5
		"p-main-x2-abcde": "p-main-x2",
	} {
		if got := providerPrefix(n); got != want {
			t.Errorf("providerPrefix(%q) = %q, want %q", n, got, want)
		}
	}
}

// The operator's case of 27 Dec 2026 (HBEP-7, The recorded end; HBEP-11, Can anything still submit): a deployment
// whose end is recorded, with its endTime edited to two minutes ahead, stays shut down (ended), so the base stays SAFE;
// the shared test of the lifecycle controller reads status.ended. A reopen annotation naming the record makes it
// windowed at once, as the controller's next pass will, and flips the base. It fails a classification from the spec
// alone, and one that misses a pending reopen.
func TestCanSubmitARecordedEndStaysShutDown(t *testing.T) {
	soon := csNow.Add(2 * time.Minute)
	recorded := csNow.Add(-time.Hour)
	ended := func() *v1alpha1.ModelDeployment {
		md := csDeployment(csNs1, "md-recorded", 1, &soon)
		md.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(recorded), Reason: v1alpha1.EndRecordEndTime}
		return md
	}
	w, _ := csBase(t, jobEnded)
	w.add(ended())
	r := w.run()
	r.wantExit(t, 0, verdictSafe)
	for _, d := range r.rep.Deployments {
		if d.Name == "md-recorded" && (d.Class != classShutDown || d.Reason != "ended") {
			t.Errorf("md-recorded: class %q, reason %q; want shut down, ended", d.Class, d.Reason)
		}
	}
	reopened := ended()
	reopened.Annotations = map[string]string{v1alpha1.AnnotationReopen: recorded.UTC().Format(time.RFC3339)}
	flip(t, jobEnded, func(w *csWorld, _ string) { w.add(reopened) }, csNs1+"/md-recorded can submit until "+soon.UTC().Format(time.RFC3339))
}

// The stack's marker comes first, whatever the job's name (stable; HBEP-11, Can anything still submit, The stack's
// marker): a live job marked with this stack's id that matches none of its Allocations is a live job of the stack
// (UNSAFE), even when a site shortened its name out of the tag's shape; one marked with another id is another stack's
// (not counted), even with a tag-shaped name that would otherwise be UNKNOWN; and with this stack's id unknown, a
// marked job stays UNKNOWN, never another stack's.
func TestCanSubmitJudgesAMarkedJobByItsMarkerFirst(t *testing.T) {
	const ours, theirs = "0123456789ab", "ba9876543210"
	shortened := "hb-p-main-zz9zz" // a site's job_submit cut the tag's hex suffix: no tag shape left
	tagShaped := v1alpha1.JobTag(csNs2, csMaybeOurs, "uid-not-ours")
	for _, c := range []struct {
		name, job, comment string
		set                func(w *csWorld)
		exit               int
		verdict            string
		list               string // orphans, foreign or unmatched
	}{
		{"ours, its name shortened out of the tag's shape", shortened, v1alpha1.StackMarker(ours), func(w *csWorld) { w.stackID = ours }, 1, verdictUnsafe, "orphans"},
		{"ours, tag-shaped", tagShaped, v1alpha1.StackMarker(ours), func(w *csWorld) { w.stackID = ours }, 1, verdictUnsafe, "orphans"},
		{"another stack's, tag-shaped", tagShaped, v1alpha1.StackMarker(theirs), func(w *csWorld) { w.stackID = ours }, 0, verdictSafe, "foreign"},
		{"another stack's, before a restore whose backup recorded no id", tagShaped, v1alpha1.StackMarker(theirs), func(w *csWorld) {
			w.stackID = ours
			w.restore = &launcher.RestoreRecord{RestoredAt: csNow.Add(time.Hour), Backup: "b", StackIDRecorded: false}
		}, 3, verdictUnknown, "unmatched"},
		{"another stack's, after a restore whose backup recorded an id", tagShaped, v1alpha1.StackMarker(theirs), func(w *csWorld) {
			w.stackID = ours
			w.restore = &launcher.RestoreRecord{RestoredAt: csNow.Add(time.Hour), Backup: "b", StackIDRecorded: true}
		}, 0, verdictSafe, "foreign"},
		{"this stack's id absent", tagShaped, v1alpha1.StackMarker(theirs), func(w *csWorld) {}, 3, verdictUnknown, "unmatched"},
		{"--kubeconfig", shortened, v1alpha1.StackMarker(ours), func(w *csWorld) { w.noStateDir = true }, 3, verdictUnknown, "unmatched"},
		{"this stack's id unreadable", tagShaped, v1alpha1.StackMarker(theirs), func(w *csWorld) { w.stackIDErr = errors.New("permission denied") }, 3, verdictUnknown, "unmatched"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, _ := csBase(t, jobEnded)
			c.set(w)
			w.submitMarked(csMain, c.job, c.comment, jobRunning)
			r := w.run()
			r.wantExit(t, c.exit, c.verdict)
			p := r.provider(csMain)
			lists := map[string][]canSubmitJob{"orphans": p.Orphans, "foreign": p.Foreign, "unmatched": p.Unmatched}
			if got := lists[c.list]; len(got) != 1 || got[0].Name != c.job || got[0].Stack == "" {
				t.Errorf("%s = %+v, want the marked job %s", c.list, got, c.job)
			}
			for name, l := range lists {
				if name != c.list && len(l) != 0 {
					t.Errorf("%s also holds %+v", name, l)
				}
			}
		})
	}
	// A comment that is no marker (a site's own) leaves the job to the rules above: a tag-shaped stranger is UNKNOWN.
	w, _ := csBase(t, jobEnded)
	w.stackID = ours
	w.submitMarked(csMain, tagShaped, "project-x", jobRunning)
	r := w.run()
	r.wantExit(t, 3, verdictUnknown)
	if p := r.provider(csMain); len(p.Unmatched) != 1 || p.Unmatched[0].Stack != "" {
		t.Errorf("unmatched %+v, want the job with no stack", p.Unmatched)
	}
}

// When the ModelDeployments and the Allocations were both read and none exists, the report says the framework will
// submit nothing new (nothingWillSubmit in --json, a line in the text; the science agent's ruling on an operator's field
// report), and the verdict and exit code are what they are without it, written out here from the design: an empty
// stack whose queue cannot be read stays UNKNOWN (exit 3), since an orphan job can't be ruled out. The claim comes only
// from two reads that succeeded and two lists that hold nothing, dead objects included; a failed read, of either list or
// of the API, never makes it.
func TestCanSubmitSaysWhenNothingWillSubmit(t *testing.T) {
	const ours = "0123456789ab"
	down := func(w *csWorld) { w.plats[csMain].FailNext(1, slurm.ErrTransport) }
	for _, c := range []struct {
		name string
		// set is what the case adds to a stack that holds one cluster Provider and nothing else of the framework's.
		set     func(w *csWorld)
		exit    int
		verdict string
		unsafe  int // unsafe reasons; the unknown ones are counted too
		unknown int
		nothing bool
	}{
		{"an empty stack whose queue cannot be read", down, 3, verdictUnknown, 0, 1, true},
		{"an empty stack whose queue is read", func(*csWorld) {}, 0, verdictSafe, 0, 0, true},
		{"an empty stack with a live job marked as its own", func(w *csWorld) {
			w.stackID = ours
			w.submitMarked(csMain, "hb-p-main-zz9zz", v1alpha1.StackMarker(ours), jobRunning)
		}, 1, verdictUnsafe, 1, 0, true},
		{"a deployment that can submit", func(w *csWorld) { w.add(csDeployment(csNs1, "md-able", 1, nil)); down(w) }, 1, verdictUnsafe, 1, 1, false},
		{"a held deployment only", func(w *csWorld) { w.add(csDeployment(csNs1, "md-held", 0, nil)); down(w) }, 3, verdictUnknown, 0, 1, false},
		{"an ended Allocation only", func(w *csWorld) {
			w.alloc(csNs1, "alloc-ended", "uid-ended", csMain, "md-gone", v1alpha1.AllocationEnded, false)
			down(w)
		}, 3, verdictUnknown, 0, 1, false},
		{"the Allocations cannot be listed", func(w *csWorld) { w.listFail["AllocationList"] = errors.New("list refused"); down(w) }, 3, verdictUnknown, 0, 2, false},
		{"the ModelDeployments cannot be listed", func(w *csWorld) { w.listFail["ModelDeploymentList"] = errors.New("list refused"); down(w) }, 3, verdictUnknown, 0, 2, false},
		{"the API cannot be reached", func(w *csWorld) { w.clientErr = errors.New("read the kubeconfig: no such file") }, 3, verdictUnknown, 0, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			world := func() *csWorld {
				w := newCSWorld(t)
				w.cluster(csMain)
				c.set(w)
				return w
			}
			r := world().run()
			r.wantExit(t, c.exit, c.verdict)
			if u, k := len(r.reasons(verdictUnsafe)), len(r.reasons(verdictUnknown)); u != c.unsafe || k != c.unknown {
				t.Errorf("%d unsafe and %d unknown reasons, want %d and %d: %v", u, k, c.unsafe, c.unknown, r.rep.Reasons)
			}
			var rep map[string]json.RawMessage
			if err := json.Unmarshal([]byte(r.raw), &struct {
				CanSubmit *map[string]json.RawMessage `json:"canSubmit"`
			}{&rep}); err != nil {
				t.Fatal(err)
			}
			got, present := rep["nothingWillSubmit"]
			switch {
			case c.nothing && (!present || string(got) != "true"):
				t.Errorf("canSubmit.nothingWillSubmit = %s (present %t), want true:\n%s", got, present, r.raw)
			case !c.nothing && present:
				t.Errorf("canSubmit.nothingWillSubmit = %s, want it left out:\n%s", got, r.raw)
			}
			// The text, from a world of its own (the first run took the queue's one failure): the line, just above the
			// verdict, or no such line.
			var out bytes.Buffer
			if code := runCanSubmit(context.Background(), world().input(), false, &out); code != c.exit {
				t.Errorf("text mode: exit %d, want %d", code, c.exit)
			}
			text := out.String()
			want := "no ModelDeployment or Allocation exists, so the framework will submit nothing new\nverdict: " + strings.ToUpper(c.verdict) + "\n"
			if has := strings.Contains(text, "will submit nothing new"); has != c.nothing || (c.nothing && !strings.Contains(text, want)) {
				t.Errorf("the text says the framework will submit nothing new: %t, want %t, on the line above the verdict:\n%s", has, c.nothing, text)
			}
		})
	}
}
