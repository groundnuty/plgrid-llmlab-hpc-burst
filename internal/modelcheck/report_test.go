package modelcheck

// The report of the command (report.go), through Inspect over the fake API and the fake front of internal/modelchecktest: the verdict, the checks with their results, and
// what is sent. Every expected value is typed by hand; the command's own tests (internal/agentcli) run the same through the process's exit codes and its output.

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

func inspect(t *testing.T, o modelchecktest.Opts, images bool, tr TemplateReader) (Report, error, *modelchecktest.Rig) {
	t.Helper()
	rig := modelchecktest.NewRig(t, o)
	rep, err := Inspect(context.Background(), Inspection{Reader: rig.Reader, Namespace: modelchecktest.Namespace, Name: modelchecktest.DeploymentName, Front: rig.FrontURL,
		Key: modelchecktest.Key, Images: images, Templates: tr, Logf: t.Logf})
	return rep, err, rig
}

func checkOf(rep Report, name string) CheckResult {
	name = reportName(name)
	for _, c := range rep.Checks {
		if c.Name == name {
			return c
		}
	}
	return CheckResult{Name: name, Result: "absent"}
}

func TestAHealthyDeploymentPassesWithEveryCheckListed(t *testing.T) {
	rep, err, rig := inspect(t, modelchecktest.Opts{}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Verdict != VerdictPass || len(rep.Reasons) != 0 {
		t.Fatalf("verdict %s %q", rep.Verdict, rep.Reasons)
	}
	want := map[string]Result{ReportIdentity: ResultOK, NameText: ResultOK, NameTool: ResultOK, NameImage: ResultNotApplicable, NameFingerprint: ResultOK, NameKV: ResultOK,
		ReportStream: ResultOK, NameAttribution: ResultOK, "the engine's logged KV line": ResultNotRead, "the staging the agent logged": ResultNotRead}
	if len(rep.Checks) != len(want) {
		t.Errorf("%d checks, want %d: %+v", len(rep.Checks), len(want), rep.Checks)
	}
	for name, r := range want {
		if got := checkOf(rep, name); got.Result != r {
			t.Errorf("%s: %q, want %q", name, got.Result, r)
		}
	}
	if rep.Instance == nil || rep.Instance.Name != "example-ns/example-deployment-aaaaa" || rep.DeploymentID != modelchecktest.DeployID || rep.Engine.Version != "0.35.0" || rep.Deployment.Model != modelchecktest.Model {
		t.Errorf("the report names %+v, %q, %+v", rep.Instance, rep.DeploymentID, rep.Engine)
	}
	// What the facts carry: the readings, never what the model wrote.
	if f := checkOf(rep, NameKV).Facts; !strings.Contains(f, "status.kvCacheTokens: 266240; the deployment's max-model-len flag: 262144; the verification record's maxModelLen: 262144") {
		t.Errorf("the KV facts: %q", f)
	}
	if f := checkOf(rep, NameFingerprint).Facts; !strings.Contains(f, "the text reply's system_fingerprint: fp-dry-0001; the verification record's (information, not compared): fp-dry-0001") {
		t.Errorf("the fingerprint facts: %q", f)
	}
	if got := rig.Front.Requests(); len(got) != 3 {
		t.Errorf("the front took %d requests, want the text, the tool call and the stream", len(got))
	}
	if b, err := json.Marshal(rep); err != nil || !strings.Contains(string(b), `"failures":[]`) {
		t.Errorf("the failures of a check are an array, never null: %s (%v)", b, err)
	}
}

func TestAnImageRunListsTheImageCheck(t *testing.T) {
	rep, err, _ := inspect(t, modelchecktest.Opts{}, true, nil)
	if err != nil || rep.Verdict != VerdictPass || checkOf(rep, NameImage).Result != ResultOK {
		t.Fatalf("%v %s %+v", err, rep.Verdict, checkOf(rep, NameImage))
	}
}

func TestAManagedDeploymentIsRefused(t *testing.T) {
	managed := modelchecktest.Deployment()
	managed.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{Platform: "example-platform", CatalogName: "example/model"}}
	if _, err, rig := inspect(t, modelchecktest.Opts{Deployment: managed}, false, nil); !errors.Is(err, ErrManaged) || len(rig.Front.Requests()) != 0 {
		t.Errorf("a managed deployment: %v, %d requests", err, len(rig.Front.Requests()))
	}
}

func TestASettingTheRunRefusesIsAUsageErrorBeforeAnythingIsRead(t *testing.T) {
	rig := modelchecktest.NewRig(t, modelchecktest.Opts{})
	_, err := Inspect(context.Background(), Inspection{Reader: rig.Reader, Namespace: modelchecktest.Namespace, Name: modelchecktest.DeploymentName, Front: "ftp://front.example:21", Key: modelchecktest.Key})
	if !errors.Is(err, ErrUsage) || len(rig.Reads()) != 0 {
		t.Errorf("err %v, reads %v", err, rig.Reads())
	}
}

// A condition decided before any request is UNKNOWN, lists every check that applies as unknown with "not run", sends nothing, and still names what was read; and a leg of
// the identity check that fails on the API's own word wins over it.
func TestAConditionDecidedBeforeAnyRequestIsUnknownAndNothingIsSent(t *testing.T) {
	for _, c := range []struct {
		name string
		o    modelchecktest.Opts
		want string
		inst bool
	}{
		{"no ready Instance", modelchecktest.Opts{Instances: []*v1alpha1.Instance{}}, "the deployment has no ready Instance", false},
		{"no deployment", modelchecktest.Opts{NoDeployment: true}, "the deployment could not be read", false},
		{"a stale Instance", modelchecktest.Opts{Variant: &modelchecktest.Stale}, modelchecktest.StaleID, true},
		{"another deployment's ready Instance on the same pinned name", func() modelchecktest.Opts {
			md := modelchecktest.Deployment()
			md.Name, md.UID = "other-deployment", "00000000-0000-4000-8000-0000000000c0"
			other := modelchecktest.Instance("other-deployment-aaaaa", "00000000-0000-4000-8000-0000000000d1", v1alpha1.InstanceReady)
			other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = md.Name, md.UID
			return modelchecktest.Opts{Instances: []*v1alpha1.Instance{modelchecktest.Instance(modelchecktest.InstanceName, modelchecktest.InstanceUID, v1alpha1.InstanceReady), other},
				Extra: []client.Object{md}}
		}(), "2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/other-deployment-aaaaa)", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			rep, err, rig := inspect(t, c.o, true, nil)
			if err != nil {
				t.Fatal(err)
			}
			if rep.Verdict != VerdictUnknown || !strings.Contains(strings.Join(rep.Reasons, "; "), c.want) {
				t.Fatalf("verdict %s %q, want unknown with %q", rep.Verdict, rep.Reasons, c.want)
			}
			if n := len(rig.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests", n)
			}
			for _, name := range []string{NameIdentity, NameText, NameTool, NameImage, NameFingerprint, NameKV, NameStream, NameAttribution} {
				r := checkOf(rep, name)
				if r.Result != ResultUnknown || !strings.HasPrefix(r.Facts, "unknown: not run: ") || len(r.Failures) != 0 {
					t.Errorf("%s: %+v, want unknown, not run, no failure", name, r)
				}
			}
			if (rep.Instance != nil) != c.inst {
				t.Errorf("the Instance is named: %t, want %t", rep.Instance != nil, c.inst)
			}
		})
	}
	// A leg that fails on the API's own word wins over the unknown: the Instance's label is another's, and the recompute cannot be made.
	rep, err, _ := inspect(t, modelchecktest.Opts{Fault: "label-disagrees", Deployment: func() *v1alpha1.ModelDeployment {
		md := modelchecktest.Deployment()
		md.Spec.Source.Served.ChatTemplate = nil
		return md
	}()}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Verdict != VerdictFail || !slices.Contains(rep.Reasons, "the Instance's deployment-ID label or identity record is not its ID's display form") {
		t.Errorf("verdict %s %q, want a failure that wins over the unknown", rep.Verdict, rep.Reasons)
	}
	if r := checkOf(rep, NameIdentity); r.Result != ResultFail {
		t.Errorf("the identity check is %q", r.Result)
	}
}

// An unknown check carries its reasons in its facts, and the failures stay for what was judged: a 401 on the text request is unknown, and the verdict is unknown, not fail.
func TestARefusedKeyIsUnknownNeverFail(t *testing.T) {
	rep, err, _ := inspect(t, modelchecktest.Opts{Fault: "all-401"}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Verdict != VerdictUnknown {
		t.Fatalf("verdict %s %q, want unknown", rep.Verdict, rep.Reasons)
	}
	for _, name := range []string{NameText, NameTool, NameFingerprint, NameStream, NameIdentity, NameAttribution} {
		r := checkOf(rep, name)
		if r.Result != ResultUnknown || len(r.Failures) != 0 || !strings.HasPrefix(r.Facts, "unknown: ") {
			t.Errorf("%s: %+v", name, r)
		}
	}
	if r := checkOf(rep, NameKV); r.Result != ResultOK {
		t.Errorf("the KV check reads the API, and is %q", r.Result)
	}
}
