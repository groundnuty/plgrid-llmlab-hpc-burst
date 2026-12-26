package modelcheck

// The attach-mode world's Start (attach.go): which Instance it checks, and when it decides before any request that it cannot judge the deployment. The pinned name
// reaches every ready Instance of the model on its Provider and ID, so the run needs exactly one such Instance, the deployment's own, and the deployment ID recomputed from
// the deployment's current serving spec must be the Instance's. The API is the fake of internal/modelchecktest, whose deployment IDs are goldens typed by an independent
// implementation, and the Hub is its fake. Every case says what it expects by hand.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// startWorld makes the attach-mode world over a rig and runs its Start.
func startWorld(t *testing.T, o modelchecktest.Opts, tr TemplateReader) (AttachWorld, Started, error, *modelchecktest.Rig) {
	t.Helper()
	rig := modelchecktest.NewRig(t, o)
	w, err := NewAttachFromReader(AttachConfig{Front: rig.FrontURL, Key: modelchecktest.Key, Deployment: modelchecktest.Namespace + "/" + modelchecktest.DeploymentName,
		Templates: tr, Logf: t.Logf}, rig.Reader)
	if err != nil {
		t.Fatal(err)
	}
	st, err := w.Start(context.Background())
	return w, st, err, rig
}

func ready(name string, uid types.UID) *v1alpha1.Instance {
	return modelchecktest.Instance(name, uid, v1alpha1.InstanceReady)
}

// otherDeployment is another ModelDeployment of the namespace, and otherInstance a ready Instance of it with the Provider and ID labels given.
func otherDeployment(name, model string) *v1alpha1.ModelDeployment {
	md := modelchecktest.Deployment()
	md.Name, md.UID, md.Spec.Model = name, types.UID("00000000-0000-4000-8000-0000000000c0"), model
	return md
}

func otherInstance(name string, owner *v1alpha1.ModelDeployment, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	in := modelchecktest.Instance(name, types.UID("00000000-0000-4000-8000-0000000000d1"), phase)
	if owner == nil {
		in.OwnerReferences = nil
		return in
	}
	in.OwnerReferences[0].Name, in.OwnerReferences[0].UID = owner.Name, owner.UID
	in.Labels[v1alpha1.LabelModelDeployment] = owner.Name
	return in
}

func asUndecided(t *testing.T, err error) *Undecided {
	t.Helper()
	var u *Undecided
	if !errors.As(err, &u) {
		t.Fatalf("the error is %v (%T), want an *Undecided", err, err)
	}
	return u
}

// A healthy deployment starts: the pinned name, the golden ID recomputed and equal, the tool flags on, the flag read, and exactly the reads a check may make.
func TestTheWorldStartsOnADeploymentWithOneReadyInstanceAndTheIDItsSpecGives(t *testing.T) {
	w, st, err, rig := startWorld(t, modelchecktest.Opts{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st.Model != modelchecktest.Pinned || st.AskedMaxModelLen != modelchecktest.MaxModelLen || st.NoMaxModelLenFlag || st.ToolNotApplicable {
		t.Errorf("started %+v", st)
	}
	if a := w.Attached(); !a.IDRecomputed || a.Instance != "example-ns/example-deployment-aaaaa" || a.DeploymentID != modelchecktest.DeployID || a.Provider != modelchecktest.Provider {
		t.Errorf("attached %+v", a)
	}
	want := []string{"Get ModelDeployment", "List InstanceList in example-ns by ", "Get ControllerRevision"}
	if got := rig.Reads(); !slices.Equal(got, want) {
		t.Errorf("the reads were %q, want %q", got, want)
	}
}

// The Instances the pinned name reaches. Each case is a namespace with the deployment's own Instance(s) and others, and the result.
func TestTheWorldNeedsExactlyOneReadyInstanceThatThePinnedNameReaches(t *testing.T) {
	same := otherDeployment("other-deployment", modelchecktest.Model)
	diff := otherDeployment("other-deployment", "example-org/another-model")
	pending := func(in *v1alpha1.Instance) *v1alpha1.Instance { in.Status.Phase = v1alpha1.InstancePending; return in }
	elsewhere := func(in *v1alpha1.Instance) *v1alpha1.Instance {
		in.Labels[v1alpha1.LabelProvider] = "another-provider"
		return in
	}
	otherID := func(in *v1alpha1.Instance) *v1alpha1.Instance {
		in.Spec.DeploymentID = "1111111111111111111111111111111111111111111111111111111111111111"
		in.Labels[v1alpha1.LabelDeploymentID] = "111111111111"
		return in
	}
	own := ready(modelchecktest.InstanceName, modelchecktest.InstanceUID)
	cases := []struct {
		name      string
		instances []*v1alpha1.Instance
		extra     []client.Object
		getErr    func(obj client.Object, key client.ObjectKey) error
		want      string // "" starts; else a substring of the Undecided's reasons
	}{
		{"one ready Instance of its own", []*v1alpha1.Instance{own}, nil, nil, ""},
		{"no Instance at all", []*v1alpha1.Instance{}, nil, nil, "the deployment has no ready Instance (0 of its own, none ready)"},
		{"one pending", []*v1alpha1.Instance{pending(own.DeepCopy())}, nil, nil, "the deployment has no ready Instance (1 of its own, none ready)"},
		{"two ready of its own", []*v1alpha1.Instance{own, ready("example-deployment-bbbbb", "00000000-0000-4000-8000-0000000000c2")}, nil, nil,
			"the deployment has 2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/example-deployment-bbbbb)"},
		{"another deployment of the same model, with the Provider and ID, ready", []*v1alpha1.Instance{own, otherInstance("other-deployment-aaaaa", same, v1alpha1.InstanceReady)},
			[]client.Object{same}, nil, "2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/other-deployment-aaaaa) have this Provider and deployment ID"},
		{"another deployment of another model, with the Provider and ID", []*v1alpha1.Instance{own, otherInstance("other-deployment-aaaaa", diff, v1alpha1.InstanceReady)},
			[]client.Object{diff}, nil, ""},
		{"another deployment of the same model, on another Provider", []*v1alpha1.Instance{own, elsewhere(otherInstance("other-deployment-aaaaa", same, v1alpha1.InstanceReady))},
			[]client.Object{same}, nil, ""},
		{"another deployment of the same model, with another ID", []*v1alpha1.Instance{own, otherID(otherInstance("other-deployment-aaaaa", same, v1alpha1.InstanceReady))},
			[]client.Object{same}, nil, ""},
		{"another deployment of the same model, with the Provider and ID, pending", []*v1alpha1.Instance{own, otherInstance("other-deployment-aaaaa", same, v1alpha1.InstancePending)},
			[]client.Object{same}, nil, ""},
		{"a ready Instance with no owner, with the Provider and ID", []*v1alpha1.Instance{own, otherInstance("orphan-aaaaa", nil, v1alpha1.InstanceReady)}, nil, nil,
			"2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/orphan-aaaaa) have this Provider and deployment ID"},
		{"an Instance of a deployment that is not there, with the Provider and ID", []*v1alpha1.Instance{own, otherInstance("other-deployment-aaaaa", same, v1alpha1.InstanceReady)}, nil, nil,
			"2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/other-deployment-aaaaa) have this Provider and deployment ID"},
		{"an Instance of a deployment that cannot be read, with the Provider and ID", []*v1alpha1.Instance{own, otherInstance("other-deployment-aaaaa", same, v1alpha1.InstanceReady)}, []client.Object{same},
			func(obj client.Object, key client.ObjectKey) error {
				if _, ok := obj.(*v1alpha1.ModelDeployment); ok && key.Name == "other-deployment" {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "modeldeployments"}, key.Name, errors.New("denied"))
				}
				return nil
			}, "2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/other-deployment-aaaaa) have this Provider and deployment ID"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rig := modelchecktest.Opts{Instances: c.instances, Extra: c.extra, GetErr: c.getErr}
			w, _, err, r := startWorld(t, rig, nil)
			if c.want == "" {
				if err != nil {
					t.Fatalf("the run is refused: %v", err)
				}
				return
			}
			u := asUndecided(t, err)
			if got := strings.Join(u.Reasons, "; "); !strings.Contains(got, c.want) || !strings.Contains(got, "no request was sent") {
				t.Errorf("the reasons are %q, want one that holds %q and says that no request was sent", got, c.want)
			}
			if n := len(r.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests of a run that decided before any", n)
			}
			// No single Instance was found, so none is named as the one checked: not even the deployment's own, which the reason names among those the pinned name reaches.
			if a := w.Attached(); a.Instance != "" || a.InstanceUID != "" || a.DeploymentID != "" {
				t.Errorf("a run with no single Instance names %+v as the one it checked", a)
			}
			if len(r.Writes()) != 0 {
				t.Errorf("writes: %v", r.Writes())
			}
		})
	}
}

// A managed deployment is refused with its own error, and a deployment, a list or a record that cannot be read is undecided, never a pass.
func TestTheWorldRefusesAManagedDeploymentAndIsUndecidedWhenAReadFails(t *testing.T) {
	managed := modelchecktest.Deployment()
	managed.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{Platform: "example-platform", CatalogName: "example/model"}}
	if _, _, err, _ := startWorld(t, modelchecktest.Opts{Deployment: managed}, nil); !errors.Is(err, ErrManaged) {
		t.Errorf("a managed deployment: %v, want ErrManaged", err)
	}
	denied := func(what string) error {
		return apierrors.NewForbidden(schema.GroupResource{Resource: what}, "x", errors.New("denied"))
	}
	for _, c := range []struct {
		name string
		o    modelchecktest.Opts
		want string
	}{
		{"no deployment", modelchecktest.Opts{NoDeployment: true}, "the deployment could not be read"},
		{"the deployment's read is refused", modelchecktest.Opts{GetErr: func(obj client.Object, _ client.ObjectKey) error {
			if _, ok := obj.(*v1alpha1.ModelDeployment); ok {
				return denied("modeldeployments")
			}
			return nil
		}}, "the deployment could not be read"},
		{"the Instances' list is refused", modelchecktest.Opts{ListErr: func(client.ObjectList) error { return denied("instances") }}, "the Instances of the namespace could not be listed"},
		{"an Instance with a malformed deployment ID", modelchecktest.Opts{Fault: "malformed-id"}, "the Instance carries no full deployment ID, so no request could be pinned to it and none was sent"},
		{"an Instance with no Provider label", modelchecktest.Opts{Fault: "no-provider-label"}, "the Instance carries no Provider label of a shape a request can be pinned to, so no request was sent"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, _, err, r := startWorld(t, c.o, nil)
			if u := asUndecided(t, err); !strings.Contains(strings.Join(u.Reasons, "; "), c.want) {
				t.Errorf("the reasons are %q, want %q", u.Reasons, c.want)
			}
			if n := len(r.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests", n)
			}
		})
	}
}

// The deployment ID is recomputed from the deployment's CURRENT serving spec, and the record's own template hash is never reused. The Instance here started when the spec
// held StaleTemplate (its ID is the golden StaleID, and its identity record holds that template's hash); the spec has since dropped its template, so the template is the
// checkpoint's, which the fake Hub serves. A recompute that reused the record's hash would reproduce StaleID and pass: it must be undecided, naming both IDs. The control
// serves the checkpoint's template as StaleTemplate itself, and then the same Instance does pass, so the recompute can pass for an Instance whose record holds an old hash.
func TestARecomputedIDThatDiffersIsUndecidedAndTheRecordsTemplateHashIsNeverReused(t *testing.T) {
	stale := func(t *testing.T) modelchecktest.Opts {
		md := modelchecktest.Deployment()
		md.Spec.Source.Served.ChatTemplate = nil // the spec has dropped its template since the Instance started
		return modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: md}
	}
	hubWith := func(t *testing.T, template string) TemplateReader {
		hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"config.json": "{}", "chat_template.jinja": template})
		return HubTemplates{BaseURL: hub.URL}
	}
	// The checkpoint's template is not the one the Instance started with.
	_, _, err, r := startWorld(t, stale(t), hubWith(t, modelchecktest.Template))
	u := asUndecided(t, err)
	got := strings.Join(u.Reasons, "; ")
	if !strings.Contains(got, modelchecktest.StaleID) || !strings.Contains(got, modelchecktest.DeployID) || !strings.Contains(got, "no request was sent") {
		t.Errorf("the reasons are %q, want both IDs, the Instance's %s and the recomputed %s, and that no request was sent", got, modelchecktest.StaleID, modelchecktest.DeployID)
	}
	if n := len(r.Front.Requests()); n != 0 {
		t.Errorf("the front took %d requests", n)
	}
	if u.Identity == nil || u.Identity.DeploymentID != modelchecktest.StaleID {
		t.Errorf("the undecided carries the Instance's identity %+v, which the report's identity legs read", u.Identity)
	}
	// The control: the checkpoint's template is the one the Instance started with, and the recompute equals.
	w, _, err, _ := startWorld(t, stale(t), hubWith(t, modelchecktest.StaleTemplate))
	if err != nil {
		t.Fatalf("the same Instance with a checkpoint template that is the one it started with: %v", err)
	}
	if !w.Attached().IDRecomputed {
		t.Errorf("the recompute is not recorded")
	}
	// A spec that still holds its own template is not the one the stale Instance started with either.
	stillOwn := modelchecktest.Opts{Variant: &modelchecktest.Stale}
	if _, _, err, _ := startWorld(t, stillOwn, nil); err == nil || !strings.Contains(strings.Join(asUndecided(t, err).Reasons, "; "), modelchecktest.StaleID) {
		t.Errorf("a spec that holds its own template of today and an Instance of an earlier one: %v", err)
	}
}

// What cannot be recomputed is undecided too, before any request: a template the Hub cannot serve, no reader of the Hub at all, an identity record that is not there or
// cannot be read or holds no file list.
func TestAnIDThatCannotBeRecomputedIsUndecidedBeforeAnyRequest(t *testing.T) {
	noTemplate := func() modelchecktest.Opts {
		md := modelchecktest.Deployment()
		md.Spec.Source.Served.ChatTemplate = nil
		return modelchecktest.Opts{Deployment: md}
	}
	failing := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ x }}"})
	failing.Fail["chat_template.jinja"] = 500
	denyRecord := func(obj client.Object, key client.ObjectKey) error {
		if key.Name == modelchecktest.IdentityID {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "controllerrevisions"}, key.Name, errors.New("denied"))
		}
		return nil
	}
	for _, c := range []struct {
		name   string
		o      modelchecktest.Opts
		tr     TemplateReader
		want   string
		legsOK bool // the identity legs the API settles hold (so the verdict stays unknown)
	}{
		{"a template the Hub cannot serve", noTemplate(), HubTemplates{BaseURL: failing.URL}, "cannot be recomputed from the deployment's current spec (the chat template could not be read", true},
		{"no reader of the Hub and no template of the spec's own", noTemplate(), nil, "the chat template could not be read: no reader of the checkpoint's template files was given", true},
		{"an identity record that cannot be read", modelchecktest.Opts{GetErr: denyRecord}, nil, "the identity record could not be read, so the deployment ID cannot be recomputed", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, _, err, r := startWorld(t, c.o, c.tr)
			u := asUndecided(t, err)
			if got := strings.Join(u.Reasons, "; "); !strings.Contains(got, c.want) || !strings.Contains(got, "no request was sent") {
				t.Errorf("the reasons are %q, want %q", got, c.want)
			}
			if n := len(r.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests", n)
			}
			if u.Identity == nil {
				t.Fatalf("the undecided carries no identity")
			}
			if legs := IdentityIDChecks(*u.Identity); (len(legs) == 0) != c.legsOK {
				t.Errorf("the identity legs the API settles: %q, hold: %t", legs, c.legsOK)
			}
		})
	}
	// An identity record that holds no file list: the canonical object cannot give the list the ID is recomputed from.
	empty := modelchecktest.IdentityRecordOf(modelchecktest.Display, modelchecktest.IdentityID, modelchecktest.DeployID, `{"files":[]}`)
	rig := modelchecktest.Opts{Fault: "identity-record-missing", Extra: []client.Object{empty}}
	_, _, err, _ := startWorld(t, rig, nil)
	if u := asUndecided(t, err); !strings.Contains(strings.Join(u.Reasons, "; "), ErrRecord.Error()) {
		t.Errorf("a record with no files: %q", u.Reasons)
	}
	// An identity record that is not there is no undecided run: nothing can be recomputed from it, the identity check fails on it, and the run goes on.
	w, _, err, _ := startWorld(t, modelchecktest.Opts{Fault: "identity-record-missing"}, nil)
	if err != nil {
		t.Fatalf("a missing identity record ends the run before any request: %v", err)
	}
	if w.Attached().IDRecomputed {
		t.Errorf("the ID is recorded as recomputed, from a record that is not there")
	}
}

// The flags decide what is checked: the tool check applies only when the flags turn on auto tool choice (as the controller reads them: "_" is "-", the last value wins),
// and a deployment with no max-model-len flag is told apart from one whose flag is not a number.
func TestTheFlagsDecideTheToolCheckAndTheContextTheKVCacheIsHeldTo(t *testing.T) {
	flags := func(fs ...v1alpha1.EngineFlag) *v1alpha1.ServingSpec { return &v1alpha1.ServingSpec{Flags: fs} }
	f := func(n, v string) v1alpha1.EngineFlag { return v1alpha1.EngineFlag{Name: n, Value: v} }
	for _, c := range []struct {
		name string
		s    *v1alpha1.ServingSpec
		tool bool
	}{
		{"both flags", flags(f("enable-auto-tool-choice", "true"), f("tool-call-parser", "qwen3_coder")), true},
		{"the underscore spellings", flags(f("enable_auto_tool_choice", "true"), f("tool_call_parser", "qwen3_coder")), true},
		{"no parser", flags(f("enable-auto-tool-choice", "true")), false},
		{"an empty parser", flags(f("enable-auto-tool-choice", "true"), f("tool-call-parser", "  ")), false},
		{"auto tool choice off", flags(f("enable-auto-tool-choice", "false"), f("tool-call-parser", "qwen3_coder")), false},
		{"no auto tool choice flag", flags(f("tool-call-parser", "qwen3_coder")), false},
		{"turned on, then off: the last value wins", flags(f("enable-auto-tool-choice", "true"), f("enable_auto_tool_choice", "false"), f("tool-call-parser", "x")), false},
		{"turned off, then on", flags(f("enable-auto-tool-choice", "false"), f("enable-auto-tool-choice", "true"), f("tool-call-parser", "x")), true},
		{"no flags", flags(), false},
	} {
		if got := toolFlagsOn(c.s); got != c.tool {
			t.Errorf("%s: toolFlagsOn is %t, want %t", c.name, got, c.tool)
		}
	}
	for _, c := range []struct {
		name    string
		s       *v1alpha1.ServingSpec
		n       int64
		present bool
	}{
		{"a number", flags(f("max-model-len", "131072")), 131072, true},
		{"the underscore spelling", flags(f("max_model_len", "4096")), 4096, true},
		{"the last one", flags(f("max-model-len", "4096"), f("max-model-len", "8192")), 8192, true},
		{"absent", flags(f("tensor-parallel-size", "1")), 0, false},
		{"not a number", flags(f("max-model-len", "auto")), 0, true},
		{"zero", flags(f("max-model-len", "0")), 0, true},
		{"negative", flags(f("max-model-len", "-1")), 0, true},
	} {
		if n, present := maxModelLenOf(c.s); n != c.n || present != c.present {
			t.Errorf("%s: maxModelLenOf is %d, %t, want %d, %t", c.name, n, present, c.n, c.present)
		}
	}
	// End to end: a deployment with no tool flags starts with the tool check not applicable, and one with no max-model-len flag with that said.
	for _, c := range []struct {
		name   string
		v      *modelchecktest.Variant
		noTool bool
		noLen  bool
		maxLen int64
	}{
		{"no tool flags", &modelchecktest.NoTool, true, false, modelchecktest.MaxModelLen},
		{"no max-model-len flag", &modelchecktest.NoLen, false, true, 0},
	} {
		_, st, err, _ := startWorld(t, modelchecktest.Opts{Variant: c.v}, nil)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if st.ToolNotApplicable != c.noTool || st.NoMaxModelLenFlag != c.noLen || st.AskedMaxModelLen != c.maxLen {
			t.Errorf("%s: started %+v", c.name, st)
		}
	}
}
