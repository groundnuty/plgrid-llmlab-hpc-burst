package main

// hpcburst staging (HBEP-11, What is staged; #892's code, part 2), through the command against the fake Slurm and a
// fake staging tree, never a real one: every Provider's profile and credentials are read by the real
// slurm.ProfileReader, and each listing and removal is internal/slurm's over fakeslurm, so a removal really happens
// and the items in use are shown to survive.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/staging"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const (
	stRoot   = "/scratch/example-user/stage"
	stHexUse = "1111111111111111111111111111111111111111111111111111111111111111"
	stHexOff = "2222222222222222222222222222222222222222222222222222222222222222"
	stRevUse = "1111111111111111111111111111111111111111"
	stRevOff = "2222222222222222222222222222222222222222"
)

// stWorld is one login (one fake cluster and its file system) and a stack's API.
type stWorld struct {
	t         *testing.T
	clock     *pfake.Clock
	plat      *fakeslurm.Platform
	sess      *fakeslurm.Session
	creds     string
	objs      []client.Object
	stateDir  string
	builds    map[string]bool
	buildsErr error
}

func newSTWorld(t *testing.T) *stWorld {
	t.Helper()
	dir := t.TempDir()
	key, creds := filepath.Join(dir, "key"), filepath.Join(dir, "creds")
	if err := os.WriteFile(key, []byte("not a real key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(creds, []byte("Host example\n  HostName login.example.org\n  User example-user\n  IdentityFile "+key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	clock := pfake.NewClock(csNow)
	plat := fakeslurm.New(clock, fakeslurm.Config{Partitions: []fakeslurm.Partition{{Name: csPart}}})
	sess := plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": "/home/example-user", "SCRATCH": "/scratch/example-user"}})
	w := &stWorld{t: t, clock: clock, plat: plat, sess: sess, creds: creds, stateDir: filepath.Join(dir, "state"), builds: map[string]bool{}}
	arch := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH]
	d := func(v string) *v1alpha1.Duration { x := v1alpha1.Duration(v); return &x }
	one, two := int32(1), int32(2)
	mem := resource.MustParse("2Gi")
	w.objs = append(w.objs, &v1alpha1.PlatformProfile{ObjectMeta: metav1.ObjectMeta{Name: "prof-batch"}, Spec: v1alpha1.PlatformProfileSpec{
		ProviderKind: v1alpha1.PlatformBatch, HoldRelease: true, JSONDataParser: "v0.0.42", StagingDir: "$SCRATCH/stage", InflightWindow: d("5m"),
		Partitions: []v1alpha1.PartitionProfile{{Name: csPart, AcceleratorClass: v1alpha1.AcceleratorClass{GPUModel: "example-gpu-model", CPUArch: arch},
			MaxTime: d("30m"), GPUsPerNode: &one, CPUsPerGPU: &two, MemPerGPU: &mem}},
	}})
	w.provider("p-a", false)
	return w
}

func (w *stWorld) provider(name string, shared bool) {
	w.objs = append(w.objs, &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-batch"}, AllowedPartitions: []string{csPart},
		CredentialsRef: &v1alpha1.CredentialsReference{File: w.creds}, StagingShared: shared,
	}})
}

func (w *stWorld) put(rel string, n int, at time.Time) {
	w.t.Helper()
	if err := w.plat.WriteFile(stRoot+"/"+rel, make([]byte, n), 0o644); err != nil {
		w.t.Fatal(err)
	}
	w.plat.SetModTime(stRoot+"/"+rel, at)
}

func (w *stWorld) served(name, hex, repo, rev string) *v1alpha1.ModelDeployment {
	md := &v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}
	md.Spec.Source.Served = &v1alpha1.ServingSpec{}
	md.Spec.Source.Served.Engine.ImageDigest = "sha256:" + hex
	md.Spec.Source.Served.Checkpoint.Repository, md.Spec.Source.Served.Checkpoint.Revision = repo, rev
	return md
}

func (w *stWorld) alloc(name, uid, prov string, phase v1alpha1.AllocationPhase) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID(uid),
		Labels: map[string]string{v1alpha1.LabelProvider: prov, v1alpha1.LabelModelDeployment: "md"}}}
	a.Status.AtProvider.Phase = phase
	a.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: prov}
	return a
}

func (w *stWorld) client() client.Client {
	s := k8sruntime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		w.t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		w.t.Fatal(err)
	}
	return clientfake.NewClientBuilder().WithScheme(s).WithObjects(w.objs...).WithStatusSubresource(&v1alpha1.Allocation{}).Build()
}

type nopClose struct{}

func (nopClose) Close() error { return nil }

func (w *stWorld) input(prune bool, confirm string) stagingInput {
	c := w.client()
	return stagingInput{
		Stacks: []stagingStack{{StateDir: w.stateDir, Client: c, Builds: func() (map[string]bool, error) { return w.builds, w.buildsErr }}},
		Open: func(v slurm.Validated) (stagingBatch, io.Closer, error) {
			return slurm.NewBatch(w.sess, v.Profile, v.Settings, slurm.Options{Clock: w.clock}), nopClose{}, nil
		},
		Prune: prune, Confirm: confirm, Now: csNow,
	}
}

func (w *stWorld) run(prune bool, confirm string) (int, stagingReport) {
	w.t.Helper()
	var out, errOut bytes.Buffer
	code := runStaging(context.Background(), w.input(prune, confirm), true, &out, &errOut)
	var rep stagingReport
	if out.Len() > 0 {
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			w.t.Fatalf("the JSON report: %v\n%s", err, out.String())
		}
	}
	if errOut.Len() > 0 {
		w.t.Logf("stderr: %s", errOut.String())
	}
	return code, rep
}

func (w *stWorld) exists(rel string) bool {
	_, ok := w.plat.Files()[stRoot+"/"+rel]
	return ok
}

// stTree places an in-use image and checkpoint, staged LONG AGO, and an unused image and checkpoint staged
// RECENTLY, so an age rule prunes the wrong ones; a deployment names the in-use pair.
func stTree(w *stWorld) {
	old, recent := csNow.Add(-72*time.Hour), csNow.Add(-time.Hour)
	w.put("images/"+stHexUse+".sif", 5000, old)
	w.put("images/"+stHexUse+".sif.sha256", 100, old)
	w.put("checkpoints/org/use/"+stRevUse+"/model.safetensors", 3000, old)
	w.put("checkpoints/org/use/"+stRevUse+"/.hpcburst-stage.lock", 0, old)
	w.put("images/"+stHexOff+".sif", 5000, recent)
	w.put("images/"+stHexOff+".sif.sha256", 100, recent)
	w.put("checkpoints/org/off/"+stRevOff+"/model.safetensors", 3000, recent)
	w.put("checkpoints/org/off/"+stRevOff+"/.hpcburst-stage.lock", 0, recent)
	// The revision directories' own times, which a file written into them moved: the in-use one older.
	w.plat.SetModTime(stRoot+"/checkpoints/org/use/"+stRevUse, old)
	w.plat.SetModTime(stRoot+"/checkpoints/org/off/"+stRevOff, recent)
	w.objs = append(w.objs, w.served("md", stHexUse, "org/use", stRevUse))
}

func dirItems(rep stagingReport) map[string]stagingItemReport {
	out := map[string]stagingItemReport{}
	for _, d := range rep.Directories {
		for _, it := range d.Items {
			out[it.Key] = it
		}
	}
	return out
}

// list shows each item's state, in use naming what uses it, with exit 0; the dry run keeps a plan of the unused
// items only; --confirm removes exactly them from the staging tree, leaving the in-use items (staged earlier) and
// every lock file; the completed plan is consumed, and confirming it again is a usage error. It fails an age rule,
// a prune that deletes on the dry run, and a plan that can be replayed.
func TestStagingListPruneConfirm(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	code, rep := w.run(false, "")
	items := dirItems(rep)
	if code != exitOK || rep.SchemaVersion != 1 || items["sha256:"+stHexUse].State != "in use" || items["org/off@"+stRevOff].State != "prunable" {
		t.Fatalf("list: exit %d, %+v", code, rep)
	}
	if !strings.Contains(strings.Join(items["org/use@"+stRevUse].UsedBy, " "), "ModelDeployment ns/md") {
		t.Errorf("the in-use checkpoint names %v, want ModelDeployment ns/md", items["org/use@"+stRevUse].UsedBy)
	}
	code, rep = w.run(true, "")
	if code != exitOK || rep.PlanID == "" {
		t.Fatalf("the dry run: exit %d, plan %q", code, rep.PlanID)
	}
	if !w.exists("images/"+stHexOff+".sif") || !w.exists("checkpoints/org/off/"+stRevOff+"/model.safetensors") {
		t.Fatal("the dry run removed something")
	}
	plan := rep.PlanID
	code, rep = w.run(true, plan)
	if code != exitOK || len(rep.Removed) != 2 {
		t.Fatalf("confirm: exit %d, removed %v, skipped %v, failed %v", code, rep.Removed, rep.Skipped, rep.Failed)
	}
	for rel, want := range map[string]bool{
		"images/" + stHexOff + ".sif": false, "images/" + stHexOff + ".sif.sha256": false, "checkpoints/org/off/" + stRevOff + "/model.safetensors": false,
		"images/" + stHexUse + ".sif": true, "checkpoints/org/use/" + stRevUse + "/model.safetensors": true,
		"images/." + stHexOff + ".lock": true, "checkpoints/org/off/" + stRevOff + "/.hpcburst-stage.lock": true,
	} {
		if w.exists(rel) != want {
			t.Errorf("%s exists %v, want %v", rel, !want, want)
		}
	}
	if code, _ := w.run(true, plan); code != exitUsage {
		t.Errorf("a completed plan confirmed again: exit %d, want %d", code, exitUsage)
	}
}

// A plan made for other state directories is refused; an item that comes into use between the dry run and --confirm
// is skipped and survives. It fails a confirm that trusts the dry run's decision.
func TestStagingConfirmReReads(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	_, rep := w.run(true, "")
	in := w.input(true, rep.PlanID)
	in.Stacks[0].StateDir = w.stateDir + "-other"
	if err := os.MkdirAll(staging.PlanDir(in.Stacks[0].StateDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(staging.PlanDir(w.stateDir), rep.PlanID+".json")); err == nil {
		os.WriteFile(filepath.Join(staging.PlanDir(in.Stacks[0].StateDir), rep.PlanID+".json"), b, 0o600)
	}
	var out, errOut bytes.Buffer
	if code := runStaging(context.Background(), in, true, &out, &errOut); code != exitUsage {
		t.Errorf("a plan for other state directories: exit %d, want %d", code, exitUsage)
	}
	w.objs = append(w.objs, w.served("md2", stHexOff, "org/off", stRevOff)) // now in use
	code, rep2 := w.run(true, rep.PlanID)
	if code != exitOK || len(rep2.Removed) != 0 || len(rep2.Skipped) != 2 {
		t.Fatalf("items now in use: exit %d, removed %v, skipped %v", code, rep2.Removed, rep2.Skipped)
	}
	if !w.exists("images/" + stHexOff + ".sif") {
		t.Error("an item that came into use was removed")
	}
	if code, _ := w.run(true, rep.PlanID); code != exitUsage {
		t.Errorf("the plan whose items came into use, confirmed again: exit %d, want %d (consumed: it never removes them later)", code, exitUsage)
	}
}

// Two Providers on one login and one stagingDir are one directory: a warm Allocation on the second blocks the prune
// of the directory the first lists too (exit 3, named), and nothing is removed. stagingShared on either refuses the
// prune and lists the items as "unused here (shared)". It fails rules taken per Provider.
func TestStagingOneDirectorySeveralProviders(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	w.provider("p-b", false)
	w.objs = append(w.objs, w.alloc("a-warm", "u-1", "p-b", v1alpha1.AllocationRunning))
	code, rep := w.run(true, "")
	if code != exitStopped || rep.PlanID != "" || len(rep.Directories) != 1 {
		t.Fatalf("a warm Allocation on the other Provider: exit %d, plan %q, %d directories", code, rep.PlanID, len(rep.Directories))
	}
	d := rep.Directories[0]
	if !strings.Contains(d.Providers, "p-a") || !strings.Contains(d.Providers, "p-b") || !strings.Contains(strings.Join(d.Why, " "), "ns/a-warm") {
		t.Errorf("the directory: %+v, want both Providers and the warm Allocation named", d)
	}
	w2 := newSTWorld(t)
	stTree(w2)
	w2.provider("p-b", true)
	code, rep = w2.run(true, "")
	if code != exitStopped || rep.PlanID != "" || dirItems(rep)["org/off@"+stRevOff].State != "unused here (shared)" {
		t.Fatalf("stagingShared on the other Provider: exit %d, plan %q, %+v", code, rep.PlanID, dirItems(rep)["org/off@"+stRevOff])
	}
}

// A Provider of the stack on the same login whose credentials can't be read may share the directory: it is not read
// and nothing is pruned (exit 3). A leftover Allocation directory whose tag the stack recorded, with no live job,
// goes first; one with a live job in the queue stays.
func TestStagingUnresolvedAndLeftovers(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	w.objs = append(w.objs, &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "p-broken"}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-batch"}, AllowedPartitions: []string{csPart},
		CredentialsRef: &v1alpha1.CredentialsReference{File: filepath.Join(t.TempDir(), "missing")},
	}})
	if code, rep := w.run(true, ""); code != exitStopped || rep.PlanID != "" || len(rep.Unresolved) != 1 {
		t.Fatalf("an unresolved Provider: exit %d, plan %q, unresolved %v", code, rep.PlanID, rep.Unresolved)
	}
	w = newSTWorld(t)
	stTree(w)
	gone, busy := v1alpha1.JobTag("ns", "a-gone", "u-2"), v1alpha1.JobTag("ns", "a-busy", "u-3")
	w.put("alloc/"+gone+"/credential", 10, csNow.Add(-time.Hour))
	w.put("alloc/"+busy+"/credential", 10, csNow.Add(-time.Hour))
	for _, tag := range []string{gone, busy} {
		data, _ := json.Marshal(v1alpha1.AccountingRecordData{Provider: "p-a", Tag: tag})
		w.objs = append(w.objs, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "acct-" + tag,
			Labels: map[string]string{v1alpha1.LabelRecord: v1alpha1.RecordAccounting}}, Data: k8sruntime.RawExtension{Raw: data}})
	}
	if res, err := w.sess.Run(context.Background(), slurm.Command{Line: "sbatch --parsable --job-name=" + busy + " --partition=" + csPart + " --wrap=true"}); err != nil || res.ExitCode != 0 {
		t.Fatalf("submit the busy job: %v", err)
	}
	_, rep := w.run(true, "")
	code, rep2 := w.run(true, rep.PlanID)
	if code != exitOK || len(rep2.Removed) == 0 || rep2.Removed[0] != gone {
		t.Fatalf("leftovers: exit %d, removed %v (want %s first)", code, rep2.Removed, gone)
	}
	if w.exists("alloc/"+gone+"/credential") || !w.exists("alloc/"+busy+"/credential") {
		t.Error("the leftover with no live job should be gone and the one with a live job kept")
	}
}

// An agent that holds an item's lock when --confirm comes skips that item and names it; the prune ends exit 3 with the
// plan kept, and confirming it again after the lock is free removes the rest.
func TestStagingHeldLock(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	_, rep := w.run(true, "")
	w.plat.HoldLock(stRoot + "/checkpoints/org/off/" + stRevOff + "/" + agentapi.CheckpointLockName)
	code, rep2 := w.run(true, rep.PlanID)
	if code != exitStopped || rep2.PlanID != rep.PlanID || !strings.Contains(strings.Join(rep2.Skipped, " "), "holds its lock") {
		t.Fatalf("a held lock: exit %d, plan %q, skipped %v", code, rep2.PlanID, rep2.Skipped)
	}
	if !w.exists("checkpoints/org/off/" + stRevOff + "/model.safetensors") {
		t.Fatal("the locked checkpoint was removed")
	}
	w.plat.ReleaseLock(stRoot + "/checkpoints/org/off/" + stRevOff + "/" + agentapi.CheckpointLockName)
	if code, rep3 := w.run(true, rep.PlanID); code != exitOK || len(rep3.Removed) != 1 {
		t.Fatalf("the plan confirmed again: exit %d, removed %v", code, rep3.Removed)
	}
}

// The production client scheme reads every kind the command lists (#857's lesson: a fake with a fuller scheme
// passes anyway).
func TestStagingClientSchemeRecognizes(t *testing.T) {
	s, err := canSubmitScheme()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"ModelDeploymentList", "InstanceList", "AllocationList", "ProviderList", "PlatformProfileList"} {
		if !s.Recognizes(v1alpha1.GroupVersion.WithKind(k)) {
			t.Errorf("the scheme doesn't recognize %s", k)
		}
	}
	if !s.Recognizes(appsv1.SchemeGroupVersion.WithKind("ControllerRevisionList")) {
		t.Error("the scheme doesn't recognize ControllerRevisionList")
	}
}

// An item kept in use only by a live Instance's old deployment ID (its ModelDeployment names only the new one), read
// through the identity record, is not removed; the item of no one is. It fails a rule that reads only the
// ModelDeployments, and a command that drops the Instances or identity records from its read.
func TestStagingALiveInstancesOldID(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	const oldID = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd"
	in := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "in-old"}}
	in.Spec.DeploymentID, in.Status.Phase = v1alpha1.FullDeploymentID(oldID), v1alpha1.InstanceReady
	name, _ := v1alpha1.IdentityRecordName(oldID)
	data, _ := json.Marshal(map[string]any{"scheme": "v1", "sha256": oldID, "canonical": map[string]any{"kind": "served",
		"checkpoint": map[string]string{"repository": "org/off", "revision": stRevOff}, "engine": map[string]string{"image_digest": "sha256:" + stHexOff}}})
	w.objs = append(w.objs, in, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name,
		Labels: map[string]string{v1alpha1.LabelRecord: v1alpha1.RecordIdentity}}, Data: k8sruntime.RawExtension{Raw: data}})
	w.put("checkpoints/org/nobody/"+stRevUse+"/model.safetensors", 10, csNow.Add(-2*time.Hour))
	_, rep := w.run(true, "")
	items := dirItems(rep)
	if items["org/off@"+stRevOff].State != "in use" || items["sha256:"+stHexOff].State != "in use" || items["org/nobody@"+stRevUse].State != "prunable" {
		t.Fatalf("items: %+v", items)
	}
	code, rep2 := w.run(true, rep.PlanID)
	if code != exitOK || len(rep2.Removed) != 1 || !w.exists("checkpoints/org/off/"+stRevOff+"/model.safetensors") || w.exists("checkpoints/org/nobody/"+stRevUse+"/model.safetensors") {
		t.Fatalf("confirm: exit %d, removed %v", code, rep2.Removed)
	}
}

// A Provider on the same login whose staging directory can't be resolved makes the directory not read; one on
// another login doesn't touch it. No path outside the staging directory is printed (the state directory's path
// included). It fails a check that refuses only on an unreadable credentials file, and one that leaks paths.
func TestStagingUnresolvedSameLoginAndPaths(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	w.objs = append(w.objs, &v1alpha1.PlatformProfile{ObjectMeta: metav1.ObjectMeta{Name: "prof-bad"}, Spec: func() v1alpha1.PlatformProfileSpec {
		for _, o := range w.objs {
			if p, ok := o.(*v1alpha1.PlatformProfile); ok && p.Name == "prof-batch" {
				s := *p.Spec.DeepCopy()
				s.StagingDir = "$NOPE/stage"
				return s
			}
		}
		return v1alpha1.PlatformProfileSpec{}
	}()})
	other := filepath.Join(t.TempDir(), "creds-other")
	b, _ := os.ReadFile(w.creds)
	os.WriteFile(other, bytes.Replace(b, []byte("login.example.org"), []byte("other.example.org"), 1), 0o600)
	bad := func(name, creds string) *v1alpha1.Provider {
		return &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.ProviderSpec{
			PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-bad"}, AllowedPartitions: []string{csPart},
			CredentialsRef: &v1alpha1.CredentialsReference{File: creds}}}
	}
	w.objs = append(w.objs, bad("p-elsewhere", other))
	code, rep := w.run(true, "")
	if len(rep.Directories) != 1 || rep.Directories[0].States[0] != "read" || rep.PlanID == "" || code != exitStopped {
		t.Fatalf("an unresolved Provider on another login: exit %d, %+v; want the directory read and planned, exit 3 for the unresolved one", code, rep.Directories)
	}
	w.objs = append(w.objs, bad("p-same", w.creds))
	code, rep = w.run(true, "")
	if code != exitStopped || rep.PlanID != "" || rep.Directories[0].States[0] != "not read" {
		t.Fatalf("an unresolved Provider on the same login: exit %d, %+v", code, rep.Directories)
	}
	var out, errOut bytes.Buffer
	runStaging(context.Background(), w.input(false, ""), false, &out, &errOut)
	for _, leak := range []string{w.stateDir, w.creds, stRoot} {
		if strings.Contains(out.String(), leak) || strings.Contains(errOut.String(), leak) {
			t.Errorf("the output prints %s", leak)
		}
	}
}

// One login however its credentials file writes it: an omitted Port is ssh's 22, and a host name's case doesn't
// matter. It fails a grouping that splits one directory into two.
func TestStagingLoginOf(t *testing.T) {
	a := loginOf(slurm.SSHConfig{HostName: "Login.Example.org", User: "u"})
	b := loginOf(slurm.SSHConfig{HostName: "login.example.org", User: "u", Port: 22})
	if a != b {
		t.Errorf("%q and %q: one login, two keys", a, b)
	}
	if loginOf(slurm.SSHConfig{HostName: "login.example.org", User: "u", Port: 2222}) == b {
		t.Error("another port is the same login")
	}
}

// removalWatch is a batch that says when its first removal succeeded.
type removalWatch struct {
	stagingBatch
	removed *bool
}

func (r removalWatch) RemoveStaged(ctx context.Context, it provider.StagedItem) error {
	err := r.stagingBatch.RemoveStaged(ctx, it)
	if err == nil {
		*r.removed = true
	}
	return err
}

// lateClient is the stack's API, to which a Provider on the same directory and its warm Allocation are added once the
// first removal is done: in the middle of a confirmed prune.
type lateClient struct {
	client.Client
	late    []client.Object
	removed *bool
}

func (c lateClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if p, ok := obj.(*v1alpha1.Provider); ok && *c.removed {
		for _, o := range c.late {
			if lp, ok := o.(*v1alpha1.Provider); ok && lp.Name == key.Name {
				lp.DeepCopyInto(p)
				return nil
			}
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c lateClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if !*c.removed {
		return nil
	}
	switch l := list.(type) {
	case *v1alpha1.ProviderList:
		for _, o := range c.late {
			if p, ok := o.(*v1alpha1.Provider); ok {
				l.Items = append(l.Items, *p)
			}
		}
	case *v1alpha1.AllocationList:
		for _, o := range c.late {
			if a, ok := o.(*v1alpha1.Allocation); ok {
				l.Items = append(l.Items, *a)
			}
		}
	}
	return nil
}

// A Provider added during a confirmed prune, on the same directory, with a warm Allocation referencing it, stops the
// rest of the prune: the re-read before each item resolves the stack's Providers again. It fails a confirm that keeps
// the Providers it resolved at its start.
func TestStagingConfirmResolvesProvidersAgain(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	_, rep := w.run(true, "")
	removed := false
	in := w.input(true, rep.PlanID)
	warm := w.alloc("a-warm", "u-9", "p-b", v1alpha1.AllocationRunning)
	warm.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: "p-b"}
	pb := &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "p-b"}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-batch"}, AllowedPartitions: []string{csPart},
		CredentialsRef: &v1alpha1.CredentialsReference{File: w.creds}}}
	in.Stacks[0].Client = lateClient{Client: in.Stacks[0].Client.(client.Client), late: []client.Object{pb, warm}, removed: &removed}
	open := in.Open
	in.Open = func(v slurm.Validated) (stagingBatch, io.Closer, error) {
		b, c, err := open(v)
		return removalWatch{stagingBatch: b, removed: &removed}, c, err
	}
	var out, errOut bytes.Buffer
	code := runStaging(context.Background(), in, true, &out, &errOut)
	var rep2 stagingReport
	json.Unmarshal(out.Bytes(), &rep2)
	if code != exitStopped || len(rep2.Removed) != 1 || !strings.Contains(strings.Join(rep2.Skipped, " "), "ns/a-warm") {
		t.Fatalf("a warm Allocation on a Provider added mid-prune: exit %d, removed %v, skipped %v", code, rep2.Removed, rep2.Skipped)
	}
}

// No absolute path is printed, not even one with a space, a colon or a comma in it: a plan that can't be kept,
// because its state directory (at such a path) has a file where the plans go, is reported with the path replaced.
// It fails a scrub that stops at those characters, and none at all.
func TestStagingNoPathEvenAnOddOne(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	w.stateDir = filepath.Join(t.TempDir(), "a dir:with,odd", "state")
	if err := os.MkdirAll(w.stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staging.PlanDir(w.stateDir), []byte("x"), 0o600); err != nil {
		t.Fatal(err) // a file where the plans' directory goes: keeping the plan fails with the path in the error
	}
	for _, asJSON := range []bool{false, true} {
		var out, errOut bytes.Buffer
		code := runStaging(context.Background(), w.input(true, ""), asJSON, &out, &errOut)
		all := out.String() + errOut.String()
		if code != exitFail || !strings.Contains(all, "keep the plan") {
			t.Fatalf("json %v: exit %d, %s; want the plan's failure", asJSON, code, all)
		}
		for _, leak := range []string{"with,odd", "a dir:with", w.stateDir} {
			if strings.Contains(all, leak) {
				t.Errorf("json %v: the output prints %q:\n%s", asJSON, leak, all)
			}
		}
	}
	if got := withoutPaths("open /x/a dir:b,c/creds: no such file"); strings.Contains(got, "/x") {
		t.Errorf("withoutPaths left a path: %q", got)
	}
	if got := withoutPaths("org/model@0123 sha256:ab"); got != "org/model@0123 sha256:ab" {
		t.Errorf("withoutPaths mangled a key: %q", got)
	}
}

// A Provider added during a confirmed prune on ANOTHER login, whose staging directory can't be resolved, doesn't
// touch this directory, whose items still go, but the prune ends exit 3 and names it: a Provider of a given stack
// that isn't resolved is a part not read. It fails a confirm that ends 0 with an unresolved Provider.
func TestStagingConfirmAnUnresolvedProviderMidPrune(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	for _, o := range w.objs {
		if p, ok := o.(*v1alpha1.PlatformProfile); ok && p.Name == "prof-batch" {
			bad := p.DeepCopy()
			bad.Name, bad.Spec.StagingDir = "prof-bad", "$NOPE/stage"
			w.objs = append(w.objs, bad)
			break
		}
	}
	other := filepath.Join(t.TempDir(), "creds-other")
	b, _ := os.ReadFile(w.creds)
	os.WriteFile(other, bytes.Replace(b, []byte("login.example.org"), []byte("other.example.org"), 1), 0o600)
	_, rep := w.run(true, "")
	removed := false
	in := w.input(true, rep.PlanID)
	far := &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "p-far"}, Spec: v1alpha1.ProviderSpec{
		PlatformProfileRef: v1alpha1.ObjectReference{Name: "prof-bad"}, AllowedPartitions: []string{csPart},
		CredentialsRef: &v1alpha1.CredentialsReference{File: other}}}
	in.Stacks[0].Client = lateClient{Client: in.Stacks[0].Client.(client.Client), late: []client.Object{far}, removed: &removed}
	open := in.Open
	in.Open = func(v slurm.Validated) (stagingBatch, io.Closer, error) {
		b, c, err := open(v)
		return removalWatch{stagingBatch: b, removed: &removed}, c, err
	}
	var out, errOut bytes.Buffer
	code := runStaging(context.Background(), in, true, &out, &errOut)
	var rep2 stagingReport
	json.Unmarshal(out.Bytes(), &rep2)
	if code != exitStopped || len(rep2.Removed) != 2 || !strings.Contains(strings.Join(rep2.Unresolved, " "), "p-far") {
		t.Fatalf("an unresolved Provider on another login mid-prune: exit %d, removed %v, unresolved %v", code, rep2.Removed, rep2.Unresolved)
	}
}

// An ssh error names neither the login nor an address: a Provider whose connection fails with the user, the host
// name and an IP address in its error is reported with them replaced, in text and JSON (an operator may post the
// output). It fails a scrub that replaces paths alone.
func TestStagingNoLoginOrAddress(t *testing.T) {
	w := newSTWorld(t)
	stTree(w)
	for _, asJSON := range []bool{false, true} {
		in := w.input(false, "")
		in.Open = func(v slurm.Validated) (stagingBatch, io.Closer, error) {
			return nil, nil, errors.New("ssh: connect to host Login.Example.org port 22: example-user@login.example.org:22: dial tcp 192.0.2.17:22 [2001:db8::5]:22: connection refused")
		}
		var out, errOut bytes.Buffer
		if code := runStaging(context.Background(), in, asJSON, &out, &errOut); code != exitStopped {
			t.Fatalf("json %v: exit %d, want 3 for an unresolved Provider", asJSON, code)
		}
		all := strings.ToLower(out.String() + errOut.String())
		for _, leak := range []string{"login.example.org", "example-user", "192.0.2.17", "2001:db8"} {
			if strings.Contains(all, leak) {
				t.Errorf("json %v: the output prints %q:\n%s", asJSON, leak, all)
			}
		}
		if !strings.Contains(all, "p-a") || !strings.Contains(all, "connection refused") {
			t.Errorf("json %v: the Provider or the cause is gone:\n%s", asJSON, all)
		}
	}
	if got := withoutPaths("staged 2026-12-29T08:00:00Z, 12 KiB; sha256:ab12 v0.0.42"); got != "staged 2026-12-29T08:00:00Z, 12 KiB; sha256:ab12 v0.0.42" {
		t.Errorf("withoutPaths mangled a time, a digest or a version: %q", got)
	}
}
