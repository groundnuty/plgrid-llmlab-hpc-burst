package staging

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// HBEP-11's Test plan rows for "What is staged" that the in-use rules decide, on API snapshots: the API decides, not
// the age.

const (
	hexNew = "1111111111111111111111111111111111111111111111111111111111111111"
	hexOld = "2222222222222222222222222222222222222222222222222222222222222222"
	hexOff = "3333333333333333333333333333333333333333333333333333333333333333"
	revNew = "1111111111111111111111111111111111111111"
	revOld = "2222222222222222222222222222222222222222"
	idOld  = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd"
)

var t0 = time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)

func image(hex string, format agentapi.ImageFormat, at time.Time) provider.StagedItem {
	return provider.StagedItem{Kind: provider.StagedImage, Path: agentapi.StagedImagePath("sha256:"+hex, format), Key: "sha256:" + hex,
		Digest: "sha256:" + hex, ImageFormat: format, SizeKiB: 10, StagedAt: at}
}

func checkpoint(repo, rev string, at time.Time) provider.StagedItem {
	return provider.StagedItem{Kind: provider.StagedCheckpoint, Path: agentapi.StagedCheckpointDir(repo, rev), Key: repo + "@" + rev,
		Repository: repo, Revision: rev, SizeKiB: 10, StagedAt: at}
}

func served(ns, name, hex, repo, rev string) v1alpha1.ModelDeployment {
	md := v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	md.Spec.Source.Served = &v1alpha1.ServingSpec{}
	md.Spec.Source.Served.Engine.ImageDigest = "sha256:" + hex
	md.Spec.Source.Served.Checkpoint.Repository, md.Spec.Source.Served.Checkpoint.Revision = repo, rev
	return md
}

func identityRecord(t *testing.T, ns, id, hex, repo, rev string) appsv1.ControllerRevision {
	t.Helper()
	name, err := v1alpha1.IdentityRecordName(id)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(map[string]any{"scheme": "v1", "sha256": id, "canonical": map[string]any{"kind": "served",
		"checkpoint": map[string]string{"repository": repo, "revision": rev}, "engine": map[string]string{"image_digest": "sha256:" + hex}}})
	return appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Data: runtime.RawExtension{Raw: data}}
}

func alloc(ns, name, uid, prov string, phase v1alpha1.AllocationPhase) v1alpha1.Allocation {
	a := v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid),
		Labels: map[string]string{v1alpha1.LabelProvider: prov, v1alpha1.LabelModelDeployment: "md"}}}
	a.Status.AtProvider.Phase = phase
	return a
}

func itemState(t *testing.T, v Verdict, path string) ItemVerdict {
	t.Helper()
	for _, iv := range v.Items {
		if iv.Item.Path == path {
			return iv
		}
	}
	t.Fatalf("%s: no verdict", path)
	return ItemVerdict{}
}

// The API decides, not the age: an item in use is staged earlier than an unused one, and only the unused one is
// prunable. A deployment with instances 0 and no recorded end keeps its items; one whose end is recorded doesn't. An
// old deployment ID still serving on a live Instance after a spec change (its ModelDeployment naming only the new
// one) keeps its image in both formats and its checkpoint. It fails an age rule, a rule that reads only the
// ModelDeployments, and one that reads one image format.
func TestTheAPIDecidesNotTheAge(t *testing.T) {
	now := served("ns", "md", hexNew, "org/m", revNew)
	held := served("ns", "held", hexOff, "org/held", revOld)
	held.Spec.Instances = 0
	ended := served("ns", "ended", hexOff, "org/ended", revOld)
	ended.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(t0), Reason: v1alpha1.EndRecordEndTime}
	in := v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "in-old"}}
	in.Spec.DeploymentID = v1alpha1.FullDeploymentID(idOld)
	in.Status.Phase = v1alpha1.InstanceReady
	st := Stack{Name: "a", ModelDeployments: []v1alpha1.ModelDeployment{now, held, ended}, Instances: []v1alpha1.Instance{in},
		IdentityRecords: []appsv1.ControllerRevision{identityRecord(t, "ns", idOld, hexOld, "org/m", revOld)}, CurrentBuilds: map[string]bool{}}
	d := Directory{Name: "d", Items: []provider.StagedItem{
		image(hexOld, agentapi.ImageFormatSIF, t0.Add(-48*time.Hour)), // old ID, staged long ago: in use
		image(hexOld, agentapi.ImageFormatSandbox, t0.Add(-48*time.Hour)),
		checkpoint("org/m", revOld, t0.Add(-48*time.Hour)),
		image(hexNew, agentapi.ImageFormatSIF, t0),
		checkpoint("org/held", revOld, t0.Add(-24*time.Hour)),       // instances 0, no recorded end: in use
		checkpoint("org/ended", revOld, t0.Add(time.Hour)),          // recorded end, staged most recently: prunable
		image(hexOff, agentapi.ImageFormatSIF, t0.Add(2*time.Hour)), // named by held (in use)
		checkpoint("org/nobody", revNew, t0.Add(3*time.Hour)),       // named by nothing: prunable
	}}
	v := Classify([]Stack{st}, d)
	if !v.Prunable() {
		t.Fatalf("states %v %v, want read", v.States, v.Why)
	}
	for path, want := range map[string]ItemState{
		agentapi.StagedImagePath("sha256:"+hexOld, agentapi.ImageFormatSIF):     ItemInUse,
		agentapi.StagedImagePath("sha256:"+hexOld, agentapi.ImageFormatSandbox): ItemInUse,
		agentapi.StagedCheckpointDir("org/m", revOld):                           ItemInUse,
		agentapi.StagedImagePath("sha256:"+hexNew, agentapi.ImageFormatSIF):     ItemInUse,
		agentapi.StagedCheckpointDir("org/held", revOld):                        ItemInUse,
		agentapi.StagedCheckpointDir("org/ended", revOld):                       ItemPrunable,
		agentapi.StagedImagePath("sha256:"+hexOff, agentapi.ImageFormatSIF):     ItemInUse,
		agentapi.StagedCheckpointDir("org/nobody", revNew):                      ItemPrunable,
	} {
		if got := itemState(t, v, path); got.State != want {
			t.Errorf("%s: %s (%v), want %s", path, got.State, got.UsedBy, want)
		}
	}
	if iv := itemState(t, v, agentapi.StagedImagePath("sha256:"+hexOld, agentapi.ImageFormatSIF)); !strings.Contains(strings.Join(iv.UsedBy, " "), "Instance ns/in-old") {
		t.Errorf("the old ID's image is used by %v, want the live Instance named", iv.UsedBy)
	}
}

// Allocation directories: a given stack's Allocation's, whatever its phase, is in use; a leftover whose tag a given
// stack recorded and no live job carries is prunable, and with a live job in use; a tag no stack has or recorded is
// unknown, and blocks the directory's prune. It fails a leftover attributed by anything but its exact recorded tag.
func TestAllocationDirectories(t *testing.T) {
	live := alloc("ns", "a-live", "u-1", "p", v1alpha1.AllocationPending)
	liveTag := v1alpha1.JobTag("ns", "a-live", "u-1")
	goneTag := v1alpha1.JobTag("ns", "a-gone", "u-2")
	busyTag := v1alpha1.JobTag("ns", "a-busy", "u-3")
	rec := func(tag string) appsv1.ControllerRevision {
		data, _ := json.Marshal(v1alpha1.AccountingRecordData{Provider: "p", Tag: tag})
		return appsv1.ControllerRevision{Data: runtime.RawExtension{Raw: data}}
	}
	dir := func(tag string) provider.StagedItem {
		return provider.StagedItem{Kind: provider.StagedAllocation, Path: agentapi.AllocationDir(tag), Key: tag, Tag: tag, SizeKiB: 1}
	}
	st := Stack{Name: "a", Allocations: []v1alpha1.Allocation{live}, AccountingRecords: []appsv1.ControllerRevision{rec(goneTag), rec(busyTag)},
		CurrentBuilds: map[string]bool{}}
	d := Directory{Name: "d", Providers: []ProviderRef{{Stack: 0, Provider: "other"}}, Items: []provider.StagedItem{dir(liveTag), dir(goneTag), dir(busyTag)},
		LiveTags: map[string]bool{busyTag: true}}
	v := Classify([]Stack{st}, d)
	for tag, want := range map[string]ItemState{liveTag: ItemInUse, goneTag: ItemPrunable, busyTag: ItemInUse} {
		if got := itemState(t, v, agentapi.AllocationDir(tag)); got.State != want {
			t.Errorf("%s: %s, want %s", tag, got.State, want)
		}
	}
	foreign := v1alpha1.JobTag("ns", "a-foreign", "u-9")
	d.Items = append(d.Items, dir(foreign))
	v = Classify([]Stack{st}, d)
	if v.Prunable() || v.States[0] != StateUnknown {
		t.Fatalf("states %v, want unknown for a tag no stack has or recorded", v.States)
	}
	if got := itemState(t, v, agentapi.AllocationDir(goneTag)); got.State != ItemUnused {
		t.Errorf("a recorded leftover on an unknown directory: %s, want unused", got.State)
	}
}

// Builds: every build while a given stack has an Allocation on the directory; else a current build of a given stack
// is in use and another prunable; a stack whose current builds weren't read keeps every build. It fails a build
// judged by a pin table, and one pruned beside a pending job.
func TestBuilds(t *testing.T) {
	b := func(kind, hex string) provider.StagedItem {
		return provider.StagedItem{Kind: provider.StagedBuild, Path: kind + "/" + hex, Key: kind + "/" + hex, BuildKind: kind, Digest: hex, SizeKiB: 1}
	}
	st := Stack{Name: "a", CurrentBuilds: map[string]bool{"agent/" + hexNew: true}}
	d := Directory{Name: "d", Providers: []ProviderRef{{Stack: 0, Provider: "p"}}, Items: []provider.StagedItem{b("agent", hexNew), b("agent", hexOld), b("frpc", hexOld)}}
	v := Classify([]Stack{st}, d)
	for path, want := range map[string]ItemState{"agent/" + hexNew: ItemInUse, "agent/" + hexOld: ItemPrunable, "frpc/" + hexOld: ItemPrunable} {
		if got := itemState(t, v, path); got.State != want {
			t.Errorf("%s: %s, want %s", path, got.State, want)
		}
	}
	st.Allocations = []v1alpha1.Allocation{alloc("ns", "a-pend", "u-1", "p", v1alpha1.AllocationPending)}
	if got := itemState(t, Classify([]Stack{st}, d), "agent/"+hexOld); got.State != ItemInUse {
		t.Errorf("beside a pending job's Allocation: %s, want in use", got.State)
	}
	st.Allocations, st.CurrentBuildsError = nil, errors.New("no launcher record")
	if got := itemState(t, Classify([]Stack{st}, d), "frpc/"+hexOld); got.State != ItemInUse {
		t.Errorf("a stack's current builds unknown: %s, want in use", got.State)
	}
}

// The directory's states: stagingShared makes it shared and its items "unused here (shared)"; a given stack's
// Allocation whose job runs and hosts no live Instance makes it beside a fast path, naming the Allocation; one
// hosting a live Instance doesn't; a live Instance whose identity record wasn't read, a stack not read, or the
// directory not read, makes it not read. None of those prunes anything.
func TestDirectoryStates(t *testing.T) {
	item := checkpoint("org/nobody", revNew, t0)
	base := func() (Stack, Directory) {
		return Stack{Name: "a", Providers: []v1alpha1.Provider{{ObjectMeta: metav1.ObjectMeta{Name: "p"}}}, CurrentBuilds: map[string]bool{}},
			Directory{Name: "d", Providers: []ProviderRef{{Stack: 0, Provider: "p"}}, Items: []provider.StagedItem{item}}
	}
	st, d := base()
	st.Providers[0].Spec.StagingShared = true
	v := Classify([]Stack{st}, d)
	if v.Prunable() || v.States[0] != StateShared || v.Items[0].State != ItemUnusedShared {
		t.Errorf("stagingShared: %v, item %s; want shared and unused here (shared)", v.States, v.Items[0].State)
	}
	st, d = base()
	warm := alloc("ns", "a-warm", "u-1", "p", v1alpha1.AllocationRunning)
	st.Allocations = []v1alpha1.Allocation{warm}
	v = Classify([]Stack{st}, d)
	if v.Prunable() || v.States[0] != StateFastPath || !strings.Contains(v.Why[0], "ns/a-warm") {
		t.Errorf("a warm Allocation: %v %v, want beside a fast path naming it", v.States, v.Why)
	}
	in := v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "in"}}
	in.Spec.AllocationRef.Name, in.Spec.DeploymentID, in.Status.Phase = "a-warm", v1alpha1.FullDeploymentID(idOld), v1alpha1.InstanceReady
	st.Instances = []v1alpha1.Instance{in}
	st.IdentityRecords = []appsv1.ControllerRevision{identityRecord(t, "ns", idOld, hexOld, "org/m", revOld)}
	if v = Classify([]Stack{st}, d); !v.Prunable() {
		t.Errorf("a running Allocation hosting a live Instance: %v %v, want read", v.States, v.Why)
	}
	st.IdentityRecords = nil
	if v = Classify([]Stack{st}, d); v.Prunable() || v.States[0] != StateNotRead {
		t.Errorf("a live Instance whose identity record wasn't read: %v, want not read", v.States)
	}
	st, d = base()
	st.Err = errors.New("the API server refused")
	if v = Classify([]Stack{st}, d); v.Prunable() || v.States[0] != StateNotRead || v.Items[0].State != ItemUnused {
		t.Errorf("a stack not read: %v, item %s; want not read and unused", v.States, v.Items[0].State)
	}
	st, d = base()
	d.ReadErr = errors.New("the listing timed out")
	if v = Classify([]Stack{st}, d); v.Prunable() {
		t.Errorf("a directory not read: %v, want not read", v.States)
	}
}

// An unrecognised item is never prunable, nor one whose size wasn't read.
func TestNeverPrunable(t *testing.T) {
	un := provider.StagedItem{Kind: provider.StagedUnrecognised, Path: "images/.tmp-x", Key: "images/.tmp-x", SizeKiB: 1}
	unsized := checkpoint("org/nobody", revNew, t0)
	unsized.SizeKiB = -1
	v := Classify([]Stack{{Name: "a", CurrentBuilds: map[string]bool{}}}, Directory{Name: "d", Items: []provider.StagedItem{un, unsized}})
	if v.Items[0].State != ItemUnrecognised || v.Items[1].State != ItemUnused {
		t.Errorf("states %s, %s; want unrecognised and unused", v.Items[0].State, v.Items[1].State)
	}
}

// A plan binds its items to their copies and to the state directories and Providers named: its ID changes with any
// of them; it is kept mode 600 and read back only when its content is the plan its ID names; a non-hex ID names no
// file; a consumed plan is gone; an unsized item is refused.
func TestPlan(t *testing.T) {
	it := PlanItem{Directory: "d", Item: checkpoint("org/nobody", revNew, t0)}
	p, err := NewPlan([]string{"/s/a"}, []string{"a/p"}, []PlanItem{it})
	if err != nil {
		t.Fatal(err)
	}
	other := it
	other.Item.StagedAt = t0.Add(time.Second)
	for _, q := range []func() (Plan, error){
		func() (Plan, error) { return NewPlan([]string{"/s/a", "/s/b"}, []string{"a/p"}, []PlanItem{it}) },
		func() (Plan, error) { return NewPlan([]string{"/s/a"}, []string{"a/p", "b/p"}, []PlanItem{it}) },
		func() (Plan, error) { return NewPlan([]string{"/s/a"}, []string{"a/p"}, []PlanItem{other}) },
	} {
		if q2, err := q(); err != nil || q2.ID == p.ID {
			t.Errorf("a plan of other state directories, Providers or copies has the same ID (%v)", err)
		}
	}
	dir := t.TempDir()
	if err := Save(dir, p); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(PlanDir(dir), p.ID+".json"))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the plan file: %v, mode %v; want 0600", err, fi.Mode().Perm())
	}
	got, err := Load(dir, p.ID)
	if err != nil || len(got.Items) != 1 || got.Items[0].Item.Stamp != p.Items[0].Item.Stamp || !got.Matches([]string{"/s/a"}, []string{"a/p"}) {
		t.Fatalf("load: %+v, %v", got, err)
	}
	b, _ := os.ReadFile(filepath.Join(PlanDir(dir), p.ID+".json"))
	os.WriteFile(filepath.Join(PlanDir(dir), p.ID+".json"), []byte(strings.Replace(string(b), "org/nobody", "org/other", 1)), 0o600)
	if _, err := Load(dir, p.ID); err == nil {
		t.Error("a plan whose content isn't its ID's was read")
	}
	if _, err := Load(dir, "../../etc/passwd"); !errors.Is(err, ErrNoPlan) {
		t.Errorf("a non-hex ID: %v, want ErrNoPlan", err)
	}
	if err := Consume(dir, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir, p.ID); !errors.Is(err, ErrNoPlan) {
		t.Errorf("a consumed plan: %v, want ErrNoPlan", err)
	}
	it.Item.SizeKiB = -1
	if _, err := NewPlan([]string{"/s/a"}, nil, []PlanItem{it}); err == nil {
		t.Error("an unsized item was planned")
	}
}

// A live Instance's identity record is read whole: one whose hash isn't the Instance's ID, or a served one naming no
// image, is not read; a managed one stages nothing (no not-read); one in another namespace is found.
func TestIdentityRecordsReadWhole(t *testing.T) {
	in := v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "in"}}
	in.Spec.DeploymentID, in.Status.Phase = v1alpha1.FullDeploymentID(idOld), v1alpha1.InstanceReady
	rec := identityRecord(t, "ns", idOld, hexOld, "org/m", revOld)
	classify := func(r appsv1.ControllerRevision) Verdict {
		return Classify([]Stack{{Name: "a", Instances: []v1alpha1.Instance{in}, IdentityRecords: []appsv1.ControllerRevision{r}, CurrentBuilds: map[string]bool{}}},
			Directory{Name: "d", Items: []provider.StagedItem{checkpoint("org/m", revOld, t0)}})
	}
	if v := classify(rec); !v.Prunable() || v.Items[0].State != ItemInUse {
		t.Fatalf("a good record: %v, %s", v.States, v.Items[0].State)
	}
	other := rec.DeepCopy()
	other.Namespace = "hpcburst-system"
	if v := classify(*other); !v.Prunable() || v.Items[0].State != ItemInUse {
		t.Errorf("a record in another namespace: %v, %s; want found", v.States, v.Items[0].State)
	}
	bad := rec.DeepCopy()
	bad.Data.Raw = []byte(strings.Replace(string(bad.Data.Raw), idOld, hexOld, 1))
	if v := classify(*bad); v.Prunable() {
		t.Error("a record whose hash isn't the Instance's ID was taken")
	}
	empty := rec.DeepCopy()
	empty.Data.Raw = []byte(strings.Replace(string(empty.Data.Raw), "sha256:"+hexOld, "", 1))
	if v := classify(*empty); v.Prunable() {
		t.Error("a served record naming no image was taken")
	}
	// A managed record (its canonical object names a platform's catalog entry, no checkpoint or engine): read, and
	// it keeps nothing in use. One forged with a checkpoint keeps nothing in use either: managed stages nothing.
	for _, raw := range []string{
		`{"scheme":"v1","sha256":"` + idOld + `","canonical":{"kind":"managed","platform":"forge","catalog_name":"m"}}`,
		strings.Replace(string(rec.Data.Raw), `"served"`, `"managed"`, 1),
	} {
		managed := rec.DeepCopy()
		managed.Data.Raw = []byte(raw)
		if v := classify(*managed); !v.Prunable() || v.Items[0].State != ItemPrunable {
			t.Errorf("a managed record: %v %v, item %s; want read and the checkpoint prunable", v.States, v.Why, v.Items[0].State)
		}
	}
}

// An Allocation is on a directory by its spec.providerConfigRef, the reference the Provider's controller reconciles
// on, never by its label: a running one whose label names another Provider but whose reference names this one blocks
// the prune; one whose reference names another Provider doesn't. It fails a rule that reads the label.
func TestAllocationProviderByReference(t *testing.T) {
	ref := func(a v1alpha1.Allocation, prov string) v1alpha1.Allocation {
		a.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: prov}
		return a
	}
	d := Directory{Name: "d", Providers: []ProviderRef{{Stack: 0, Provider: "p"}}, Items: []provider.StagedItem{checkpoint("org/nobody", revNew, t0)}}
	here := ref(alloc("ns", "a-here", "u-1", "wrong-label", v1alpha1.AllocationRunning), "p")
	if v := Classify([]Stack{{Name: "a", Allocations: []v1alpha1.Allocation{here}, CurrentBuilds: map[string]bool{}}}, d); v.Prunable() {
		t.Errorf("a warm Allocation referencing this directory's Provider (label elsewhere): %v, want beside a fast path", v.States)
	}
	there := ref(alloc("ns", "a-there", "u-2", "p", v1alpha1.AllocationRunning), "other")
	provs := []v1alpha1.Provider{{ObjectMeta: metav1.ObjectMeta{Name: "p"}}, {ObjectMeta: metav1.ObjectMeta{Name: "other"}}}
	if v := Classify([]Stack{{Name: "a", Providers: provs, Allocations: []v1alpha1.Allocation{there}, CurrentBuilds: map[string]bool{}}}, d); !v.Prunable() {
		t.Errorf("a warm Allocation referencing another Provider (label here): %v, want read", v.States)
	}
}

// An Allocation whose reference names a Provider its stack no longer has (deleted while its Allocations finish) counts
// on every directory: it fails a rule that drops it with its Provider.
func TestAllocationOfADeletedProvider(t *testing.T) {
	a := alloc("ns", "a-orphan", "u-1", "gone", v1alpha1.AllocationRunning)
	a.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: v1alpha1.ProviderConfigKind, Name: "gone"}
	st := Stack{Name: "a", Providers: []v1alpha1.Provider{{ObjectMeta: metav1.ObjectMeta{Name: "p"}}}, Allocations: []v1alpha1.Allocation{a}, CurrentBuilds: map[string]bool{}}
	d := Directory{Name: "d", Providers: []ProviderRef{{Stack: 0, Provider: "p"}}, Items: []provider.StagedItem{checkpoint("org/nobody", revNew, t0)}}
	if v := Classify([]Stack{st}, d); v.Prunable() {
		t.Errorf("a warm Allocation of a deleted Provider: %v, want beside a fast path", v.States)
	}
}
