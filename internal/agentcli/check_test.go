package agentcli

// hpcburst check through the command (check.go), against the fake API and the fake front, engine and Hub of internal/modelchecktest: each check fails on its own, the
// verdicts of every UNKNOWN case, the exit codes, the text and the JSON, and the key never printed. A fake that always answers correctly proves nothing, so every case here
// names the fault that makes a check fail (or a request unanswered) and says, typed by hand, which checks must fail and which not.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// checkWorld is a command line of hpcburst check over a rig: its API is the rig's Reader (a fake behind an interceptor that records every call and refuses every write),
// its front the rig's, and its Hub the test's.
type checkWorld struct {
	t       *testing.T
	rig     *modelchecktest.Rig
	cli     *cli
	keyFile string
	out     bytes.Buffer
	errs    bytes.Buffer
}

func newCheckWorld(t *testing.T, o modelchecktest.Opts) *checkWorld {
	t.Helper()
	rig := modelchecktest.NewRig(t, o)
	w := &checkWorld{t: t, rig: rig, keyFile: filepath.Join(t.TempDir(), "front.key")}
	if err := os.WriteFile(w.keyFile, []byte(modelchecktest.Key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	w.cli = &cli{
		env: Env{},
		connectNoProgram: func(context.Context, string, io.Writer) (*caller, error) {
			return &caller{c: rig.Reader, user: userA, groups: groupsOfAgent, namespace: modelchecktest.Namespace}, nil
		},
	}
	return w
}

// run is hpcburst check for the deployment, with the rig's front and the key file, and the extra arguments.
func (w *checkWorld) run(extra ...string) int {
	w.t.Helper()
	return w.runArgs(append([]string{"check", modelchecktest.DeploymentName, "--front", w.rig.FrontURL, "--key-file", w.keyFile}, extra...)...)
}

// runArgs runs exactly the arguments, and checks what no run may do: print the key, or write to the API.
func (w *checkWorld) runArgs(args ...string) int {
	w.t.Helper()
	w.out.Reset()
	w.errs.Reset()
	code := w.cli.run(context.Background(), args, strings.NewReader(""), &w.out, &w.errs)
	for _, s := range []string{w.out.String(), w.errs.String()} {
		if strings.Contains(s, modelchecktest.Key) {
			w.t.Errorf("the key is in the output:\n%s", s)
		}
	}
	if got := w.rig.Writes(); len(got) != 0 {
		w.t.Errorf("the command wrote to the API: %v", got)
	}
	return code
}

// report is the JSON of a run, read back.
type report struct {
	SchemaVersion int `json:"schemaVersion"`
	Check         struct {
		Deployment struct{ Namespace, Name, Model string }
		Instance   *struct{ Name, UID, Provider string }
		ID         string `json:"deploymentID"`
		Engine     struct{ Name, Version, ImageDigest string }
		Checks     []struct {
			Name     string   `json:"name"`
			Result   string   `json:"result"`
			Failures []string `json:"failures"`
			Facts    string   `json:"facts"`
		} `json:"checks"`
		Verdict string   `json:"verdict"`
		Reasons []string `json:"reasons"`
	} `json:"check"`
}

func (w *checkWorld) json(extra ...string) (int, report) {
	w.t.Helper()
	code := w.run(append([]string{"--json"}, extra...)...)
	var r report
	if err := json.Unmarshal(w.out.Bytes(), &r); err != nil {
		w.t.Fatalf("the output is not JSON: %v\n%s\nstderr: %s", err, w.out.String(), w.errs.String())
	}
	return code, r
}

// results are the result of each check by name.
func (r report) results() map[string]string {
	out := map[string]string{}
	for _, c := range r.Check.Checks {
		out[c.Name] = c.Result
	}
	return out
}

// The check's names, typed by hand: the spec's words (HBEP-10, Operator checks), which docs/agent-cli.md's table names too.
const (
	nIdentity    = "the deployment ID"
	nText        = "the text check"
	nTool        = "the tool check"
	nImage       = "the image check"
	nFingerprint = "the fingerprint check"
	nKV          = "the KV check"
	nStream      = "the stream"
	nAttribution = "attribution"
)

var allChecks = []string{nIdentity, nText, nTool, nImage, nFingerprint, nKV, nStream, nAttribution}

func TestCheckPassesAHealthyDeploymentAndPrintsWhatItChecked(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{})
	if code := w.run(); code != exitOK {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, w.out.String(), w.errs.String())
	}
	out := w.out.String()
	contains(t, "the text output", out,
		"ok            the deployment ID: the Instance's deployment ID, its label, its identity record and the deployment ID of 3 replies agree: true; the deployment ID recomputed from the deployment's current serving spec equals the Instance's: true; not read: the job's name in the cluster's queue and the Allocation's tag, which need the cluster\n",
		"ok            the text check: HTTP 200; finish_reason \"stop\"; the answer 391 as a whole number is in message.content: true\n",
		"ok            the tool check: HTTP 200; finish_reason \"tool_calls\"; 1 tool call(s); a get_weather call with a city: true; raw tool-call markup in message.content: false\n",
		"notApplicable the image check: the image check is made only with --images\n",
		"ok            the fingerprint check: the text reply's system_fingerprint: fp-dry-0001; the verification record's (information, not compared): fp-dry-0001\n",
		"ok            the KV check: status.kvCacheTokens: 266240; the deployment's max-model-len flag: 262144; the verification record's maxModelLen: 262144\n",
		"ok            the stream: 1024 completion tokens of the 1024 asked, cut: false;",
		"ok            attribution: 3 of 3 responses carried it\n",
		"notRead       the engine's logged KV line: the engine's log is on the cluster, which this command does not reach\n",
		"notRead       the staging the agent logged: the agent's log is on the cluster, which this command does not reach\n",
		"verdict: PASS\n",
		"deployment: example-ns/example-deployment (model example-org/example-model-mini)\n",
		"instance: example-ns/example-deployment-aaaaa (uid 00000000-0000-4000-8000-0000000000a1) on provider example-provider\n",
		"deployment ID: "+modelchecktest.DeployID+"\n",
		"engine: vllm 0.35.0, image digest "+modelchecktest.EngineDigest+"\n")
	if w.errs.Len() != 0 {
		t.Errorf("stderr: %s", w.errs.String())
	}
	// Nothing the model wrote is echoed.
	lacks(t, "the text output", out, "thinking, and thinking", "17 times 20", "Krakow", "It is probably fine")
	// The requests: the text, the tool call and the stream, as POSTs to the chat path with the key, each naming the pinned deployment; the API: the three reads.
	reqs := w.rig.Front.Requests()
	if len(reqs) != 3 {
		t.Fatalf("the front took %d requests, want 3", len(reqs))
	}
	for _, r := range reqs {
		var named struct {
			Model string `json:"model"`
		}
		if r.Method != "POST" || r.Path != "/v1/chat/completions" || r.Auth != "Bearer "+modelchecktest.Key || json.Unmarshal([]byte(r.Body), &named) != nil || named.Model != modelchecktest.Pinned {
			t.Errorf("a request: %s %s, model %q", r.Method, r.Path, named.Model)
		}
	}
	if want := []string{"Get ModelDeployment", "List InstanceList in example-ns by ", "Get ControllerRevision", "Get Instance", "Get ControllerRevision", "Get Instance", "Get Instance"}; !slices.Equal(w.rig.Reads(), want) {
		t.Errorf("the API reads were %q, want %q", w.rig.Reads(), want)
	}
}

// brokenOutput is a stdout that takes nothing: a closed pipe, a full disk.
type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) { return 0, errors.New("the output is closed") }

// An output that cannot be written leaves the caller with no verdict, so the command exits 3, UNKNOWN: never 1, which here says a check failed, and never 0,
// though every check passed.
func TestCheckAnUnwritableOutputIsUnknown(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{})
	for _, asJSON := range []bool{false, true} {
		args := []string{"check", modelchecktest.DeploymentName, "--front", w.rig.FrontURL, "--key-file", w.keyFile}
		if asJSON {
			args = append(args, "--json")
		}
		w.errs.Reset()
		if code := w.cli.run(context.Background(), args, strings.NewReader(""), brokenOutput{}, &w.errs); code != exitUnknown {
			t.Errorf("json %t: exit %d, want %d (UNKNOWN)\nstderr %s", asJSON, code, exitUnknown, w.errs.String())
		}
	}
}

func TestCheckJSONIsTheEnvelopeOfItsReport(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{})
	code, r := w.json("--images")
	if code != exitOK || r.SchemaVersion != 1 || r.Check.Verdict != "pass" || len(r.Check.Reasons) != 0 {
		t.Fatalf("exit %d, %+v", code, r)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(w.out.Bytes(), &top); err != nil || len(top) != 2 || top["schemaVersion"] == nil || top["check"] == nil {
		t.Errorf("the top level is %v: want schemaVersion and check alone", top)
	}
	want := map[string]string{nIdentity: "ok", nText: "ok", nTool: "ok", nImage: "ok", nFingerprint: "ok", nKV: "ok", nStream: "ok", nAttribution: "ok",
		"the engine's logged KV line": "notRead", "the staging the agent logged": "notRead"}
	if got := r.results(); !mapsEqual(got, want) {
		t.Errorf("the results are %v, want %v", got, want)
	}
	if r.Check.ID != modelchecktest.DeployID || r.Check.Instance == nil || r.Check.Instance.Name != "example-ns/example-deployment-aaaaa" || r.Check.Instance.Provider != modelchecktest.Provider ||
		r.Check.Engine.Version != "0.35.0" || r.Check.Engine.ImageDigest != modelchecktest.EngineDigest || r.Check.Deployment.Model != modelchecktest.Model {
		t.Errorf("the report names %+v", r.Check)
	}
	for _, c := range r.Check.Checks {
		if c.Failures == nil {
			t.Errorf("%s: failures is null, want an array", c.Name)
		}
	}
	if len(w.rig.Front.Requests()) != 5 {
		t.Errorf("the front took %d requests with --images, want 5", len(w.rig.Front.Requests()))
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// Each check can fail on its own: the fault names what the fake gets wrong, and exactly the checks typed for it fail (a check that is not named stays ok, or notApplicable
// where it is not made). A fake that answered every request correctly would pass all of this and prove nothing.
func TestCheckEachCheckFailsOnItsOwn(t *testing.T) {
	cases := []struct {
		fault  string
		images bool
		fails  []string
	}{
		{"text-wrong-answer", false, []string{nText}},
		{"text-answer-in-longer-number", false, []string{nText}},
		{"text-reasoning-cut", false, []string{nText}},
		{"text-503", false, []string{nText, nFingerprint}},
		{"text-body-cut", false, []string{nText, nFingerprint}},
		{"tool-http-only", false, []string{nTool}},
		{"tool-args-not-json", false, []string{nTool}},
		{"tool-markup-tool-call", false, []string{nTool}},
		{"tool-bare-json", false, []string{nTool}},
		{"tool-503", false, []string{nTool}},
		{"image-wrong-colour", true, []string{nImage}},
		{"image-fixed-answer", true, []string{nImage}},
		{"fingerprint-empty", false, []string{nFingerprint}},
		{"kv-below-max-model-len", false, []string{nKV}},
		{"kv-unset", false, []string{nKV}},
		{"record-max-model-len-low", false, []string{nKV}},
		{"record-unread", false, []string{nKV}},
		{"stream-short", false, []string{nStream}},
		{"stream-cut", false, []string{nStream}},
		{"stream-incomplete", false, []string{nStream}},
		{"unattributed", false, []string{nAttribution}},
		{"reply-from-front", false, []string{nAttribution}},
		{"reply-provider-emitter", false, []string{nAttribution}},
		{"reply-other-instance", false, []string{nAttribution}},
		{"reply-other-deployment", false, []string{nAttribution, nIdentity}},
		{"reply-no-deployment-id", false, []string{nAttribution, nIdentity}},
		{"label-disagrees", false, []string{nIdentity}},
		{"record-id-differs", false, []string{nIdentity}},
		{"record-kind-wrong", false, []string{nIdentity}},
		{"identity-record-missing", false, []string{nIdentity}},
		{"record-name-differs", false, []string{nIdentity}},
	}
	for _, c := range cases {
		t.Run(c.fault, func(t *testing.T) {
			w := newCheckWorld(t, modelchecktest.Opts{Fault: c.fault})
			var args []string
			if c.images {
				args = append(args, "--images")
			}
			code, r := w.json(args...)
			if code != exitFail || r.Check.Verdict != "fail" {
				t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
			}
			var failed []string
			for _, ch := range r.Check.Checks {
				switch ch.Result {
				case "fail":
					failed = append(failed, ch.Name)
					if len(ch.Failures) == 0 {
						t.Errorf("%s fails with no failure said", ch.Name)
					}
				case "ok", "notApplicable", "notRead":
				default:
					t.Errorf("%s is %s", ch.Name, ch.Result)
				}
			}
			slices.Sort(failed)
			want := slices.Clone(c.fails)
			slices.Sort(want)
			if !slices.Equal(failed, want) {
				t.Errorf("the checks that failed are %q, want exactly %q", failed, want)
			}
			if len(r.Check.Reasons) == 0 {
				t.Errorf("a failing verdict has no reason")
			}
			// The same run in text, on a rig of its own (a fault may count requests): the verdict word and the same exit.
			tw := newCheckWorld(t, modelchecktest.Opts{Fault: c.fault})
			if code := tw.run(args...); code != exitFail || !strings.Contains(tw.out.String(), "verdict: FAIL\n") {
				t.Errorf("the text run: exit %d\n%s", code, tw.out.String())
			}
		})
	}
}

// Exit 3, UNKNOWN: no check failed, and a check is unknown or a condition decided before any request holds. Never a pass, and never a failure.
// With no ready Instance, the UNKNOWN reason names why (HBEP-10, Operator checks, "None"): the deployment's Degraded reason and message
// when it is True, and each of its own Instances with its phase and the conditions in its way, judged by each one's polarity. Nothing
// is sent, and the exit is 3. A reason that listed every condition whatever its polarity, or none, fails here.
func TestCheckWithNoReadyInstanceNamesWhy(t *testing.T) {
	cond := func(typ string, st metav1.ConditionStatus, reason, msg string) metav1.Condition {
		return metav1.Condition{Type: typ, Status: st, Reason: reason, Message: msg, LastTransitionTime: metav1.Now()}
	}
	degraded := func(st metav1.ConditionStatus, reason, msg string) *v1alpha1.ModelDeployment {
		md := modelchecktest.Deployment()
		md.Status.Conditions = []metav1.Condition{cond(v1alpha1.ConditionDegraded, st, reason, msg)}
		return md
	}
	const shortMsg = "partition gpu of Provider example-provider: its time limit 1h46m0s, set by leaseLimit, is not longer than the lead 3h40m0s an Instance needs"
	verifying := func(agentUnreachable metav1.ConditionStatus) *v1alpha1.Instance {
		in := modelchecktest.Instance("example-deployment-v", "00000000-0000-4000-8000-0000000000e1", v1alpha1.InstanceVerifying)
		in.Status.Conditions = []metav1.Condition{
			cond(v1alpha1.ConditionVerified, metav1.ConditionTrue, "Passed", "verified"),
			cond(v1alpha1.ConditionQualified, metav1.ConditionTrue, "Passed", "qualified"),
			cond(v1alpha1.ConditionWarmedUp, metav1.ConditionTrue, "Passed", "warmed up"),
			cond(v1alpha1.ConditionAgentUnreachable, agentUnreachable, "Reporting", "the agent's reports"),
			cond(v1alpha1.ConditionTunnelConnected, metav1.ConditionUnknown, "ProxyListUnreadable", "frps's proxy list could not be read"),
		}
		return in
	}
	none := []*v1alpha1.Instance{}
	// A positive condition at False is in the way too, not only at Unknown.
	tunnelFalse := verifying(metav1.ConditionFalse)
	tunnelFalse.Status.Conditions[4] = cond(v1alpha1.ConditionTunnelConnected, metav1.ConditionFalse, "ProxyOffline", "frps lists the proxy as offline")
	unhealthy := modelchecktest.Instance("example-deployment-h", "00000000-0000-4000-8000-0000000000e2", v1alpha1.InstanceStarting)
	unhealthy.Status.Conditions = []metav1.Condition{
		cond(v1alpha1.ConditionVerified, metav1.ConditionTrue, "Passed", "verified"),
		cond(v1alpha1.ConditionHealthy, metav1.ConditionFalse, "EngineExited", "the engine exited"),
	}
	// Instances that are not the deployment's own: another ModelDeployment's, and an earlier deployment's of the same name.
	foreign := modelchecktest.Instance("other-deployment-x", "00000000-0000-4000-8000-0000000000e3", v1alpha1.InstanceVerifying)
	foreign.OwnerReferences[0].Name, foreign.OwnerReferences[0].UID = "other-deployment", "00000000-0000-4000-8000-0000000000c9"
	foreign.Status.Conditions = []metav1.Condition{cond(v1alpha1.ConditionTunnelConnected, metav1.ConditionFalse, "ForeignReason", "not this deployment's")}
	earlier := modelchecktest.Instance("example-deployment-old", "00000000-0000-4000-8000-0000000000e4", v1alpha1.InstanceStarting)
	earlier.OwnerReferences[0].UID = "00000000-0000-4000-8000-0000000000ca"
	earlier.Status.Conditions = []metav1.Condition{cond(v1alpha1.ConditionVerified, metav1.ConditionUnknown, "EarlierReason", "an earlier deployment's")}
	cases := []struct {
		name      string
		o         modelchecktest.Opts
		want, not []string
	}{
		{"a deployment that never provisions: Degraded PartitionTooShort, no Instance",
			modelchecktest.Opts{Deployment: degraded(metav1.ConditionTrue, "PartitionTooShort", shortMsg), Instances: none},
			[]string{"the deployment has no ready Instance (0 of its own, none ready)", "the deployment is degraded: PartitionTooShort: " + shortMsg},
			[]string{"Instance example-ns/"}},
		{"an Instance stuck verifying on its tunnel, its agent reporting",
			modelchecktest.Opts{Instances: []*v1alpha1.Instance{verifying(metav1.ConditionFalse)}},
			[]string{"the deployment has no ready Instance (1 of its own, none ready)",
				"Instance example-ns/example-deployment-v is verifying; in its way: TunnelConnected=Unknown ProxyListUnreadable: frps's proxy list could not be read"},
			[]string{"AgentUnreachable", "Verified=", "Qualified=", "WarmedUp=", "the deployment is degraded"}},
		{"the same Instance with its agent unreachable",
			modelchecktest.Opts{Instances: []*v1alpha1.Instance{verifying(metav1.ConditionTrue)}},
			[]string{"in its way: AgentUnreachable=True Reporting: the agent's reports; TunnelConnected=Unknown ProxyListUnreadable"},
			[]string{"Verified="}},
		{"a positive condition at False is in the way: TunnelConnected",
			modelchecktest.Opts{Instances: []*v1alpha1.Instance{tunnelFalse}},
			[]string{"in its way: TunnelConnected=False ProxyOffline: frps lists the proxy as offline"},
			[]string{"Verified=", "AgentUnreachable"}},
		{"a positive condition at False is in the way: Healthy, which is never Unknown",
			modelchecktest.Opts{Instances: []*v1alpha1.Instance{unhealthy}},
			[]string{"Instance example-ns/example-deployment-h is starting; in its way: Healthy=False EngineExited: the engine exited"},
			[]string{"Verified="}},
		{"Instances that are not the deployment's own are not named",
			modelchecktest.Opts{Instances: []*v1alpha1.Instance{verifying(metav1.ConditionFalse), foreign, earlier}},
			[]string{"the deployment has no ready Instance (1 of its own, none ready)", "Instance example-ns/example-deployment-v is verifying"},
			[]string{"other-deployment-x", "ForeignReason", "example-deployment-old", "EarlierReason"}},
		{"a deployment that is not degraded names no Degraded reason",
			modelchecktest.Opts{Deployment: degraded(metav1.ConditionFalse, "AsDesired", "no degradation"), Instances: none},
			[]string{"the deployment has no ready Instance (0 of its own, none ready)"},
			[]string{"degraded", "AsDesired"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, asJSON := range []bool{false, true} {
				w := newCheckWorld(t, c.o)
				var code int
				if asJSON {
					code = w.run("--json")
				} else {
					code = w.run()
				}
				if code != exitUnknown {
					t.Fatalf("json %t: exit %d, want %d\nstdout %s\nstderr %s", asJSON, code, exitUnknown, w.out.String(), w.errs.String())
				}
				out := w.out.String()
				if asJSON {
					var env struct {
						Check struct {
							Verdict string   `json:"verdict"`
							Reasons []string `json:"reasons"`
						} `json:"check"`
					}
					if err := json.Unmarshal([]byte(out), &env); err != nil {
						t.Fatalf("the JSON: %v\n%s", err, out)
					}
					if env.Check.Verdict != "unknown" {
						t.Errorf("verdict %q, want unknown", env.Check.Verdict)
					}
					out = strings.Join(env.Check.Reasons, "\n")
				}
				for _, s := range c.want {
					if !strings.Contains(out, s) {
						t.Errorf("json %t: the reasons lack %q:\n%s", asJSON, s, out)
					}
				}
				for _, s := range c.not {
					if strings.Contains(out, s) {
						t.Errorf("json %t: the reasons hold %q, which is not in the way:\n%s", asJSON, s, out)
					}
				}
				if n := len(w.rig.Front.Requests()); n != 0 {
					t.Errorf("json %t: the front took %d request(s), want none", asJSON, n)
				}
			}
		})
	}
}

func TestCheckUnknownCases(t *testing.T) {
	readyAs := func(name string, uid types.UID) *v1alpha1.Instance {
		return modelchecktest.Instance(name, uid, v1alpha1.InstanceReady)
	}
	// Two ready Instances of its own are judged both since 29 Dec 2026 (check_spread_test.go); on two Providers no one pinned name reaches them, and it stays UNKNOWN.
	elsewhere := readyAs("example-deployment-r2", "00000000-0000-4000-8000-0000000000c3")
	elsewhere.Labels[v1alpha1.LabelProvider] = "another-provider"
	otherMD := modelchecktest.Deployment()
	otherMD.Name, otherMD.UID = "other-deployment", types.UID("00000000-0000-4000-8000-0000000000c0")
	other := modelchecktest.Instance("other-deployment-aaaaa", "00000000-0000-4000-8000-0000000000d1", v1alpha1.InstanceReady)
	other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = otherMD.Name, otherMD.UID
	pending := modelchecktest.Instance("example-deployment-p", "00000000-0000-4000-8000-0000000000c1", v1alpha1.InstancePending)
	stale := func() *v1alpha1.ModelDeployment { // the spec has since dropped its template
		md := modelchecktest.Deployment()
		md.Spec.Source.Served.ChatTemplate = nil
		return md
	}
	hubFile := func(t *testing.T, text string, fail int) *modelchecktest.Hub {
		h := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"config.json": "{}", "chat_template.jinja": text})
		if fail != 0 {
			h.Fail["chat_template.jinja"] = fail
		}
		return h
	}
	cases := []struct {
		name string
		o    modelchecktest.Opts
		hub  func(t *testing.T) *modelchecktest.Hub
		want string // a substring of a reason
		sent bool   // requests were sent (the unknown is a reply's)
	}{
		{"no ready Instance", modelchecktest.Opts{Instances: []*v1alpha1.Instance{pending}}, nil, "the deployment has no ready Instance (1 of its own, none ready)", false},
		{"two ready Instances on two Providers", modelchecktest.Opts{Instances: []*v1alpha1.Instance{readyAs("example-deployment-r1", "00000000-0000-4000-8000-0000000000c2"), elsewhere}},
			nil, "the deployment's 2 ready Instances (example-ns/example-deployment-r1 on example-provider with deployment ID 00fd653a1154, example-ns/example-deployment-r2 on another-provider with deployment ID 00fd653a1154) are on more than one Provider or deployment ID", false},
		{"another deployment's ready Instance on the same pinned name", modelchecktest.Opts{Instances: []*v1alpha1.Instance{readyAs(modelchecktest.InstanceName, modelchecktest.InstanceUID), other},
			Extra: []client.Object{otherMD}}, nil, "2 ready Instances (example-ns/example-deployment-aaaaa, example-ns/other-deployment-aaaaa) have this Provider and deployment ID", false},
		{"a recomputed ID that differs", modelchecktest.Opts{Variant: &modelchecktest.Stale}, nil, modelchecktest.StaleID, false},
		{"a spec template removed since the Instance started", modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: stale()},
			func(t *testing.T) *modelchecktest.Hub { return hubFile(t, modelchecktest.Template, 0) }, modelchecktest.DeployID, false},
		{"a template the Hub cannot serve", modelchecktest.Opts{Deployment: stale()}, func(t *testing.T) *modelchecktest.Hub { return hubFile(t, "{{ x }}", 500) },
			"the chat template could not be read", false},
		{"the deployment's read failed", modelchecktest.Opts{GetErr: func(obj client.Object, _ client.ObjectKey) error {
			if _, ok := obj.(*v1alpha1.ModelDeployment); ok {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "modeldeployments"}, "x", nil)
			}
			return nil
		}}, nil, "the deployment could not be read", false},
		{"the identity record's read failed", modelchecktest.Opts{GetErr: func(obj client.Object, key client.ObjectKey) error {
			if key.Name == modelchecktest.IdentityID {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "controllerrevisions"}, key.Name, nil)
			}
			return nil
		}}, nil, "the identity record could not be read", false},
		{"the key is refused (401) on every request", modelchecktest.Opts{Fault: "all-401"}, nil, "the text check: HTTP status 401, want 200", true},
		{"the key is refused (403) on every request", modelchecktest.Opts{Fault: "all-403"}, nil, "the text check: HTTP status 403, want 200", true},
		{"no response to any request", modelchecktest.Opts{Fault: "all-no-response"}, nil, "the text check: the front gave no answer", true},
		{"the text request alone is refused", modelchecktest.Opts{Fault: "text-401"}, nil, "the text check: HTTP status 401, want 200", true},
		{"the stream alone gets no response", modelchecktest.Opts{Fault: "stream-no-response"}, nil, "the throughput stream: the front gave no answer", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := newCheckWorld(t, c.o)
			if c.hub != nil {
				w.cli.hubBase = c.hub(t).URL
			}
			code, r := w.json("--images")
			if code != exitUnknown || r.Check.Verdict != "unknown" {
				t.Fatalf("exit %d, verdict %s, reasons %q (want exit 3, unknown)\n%s", code, r.Check.Verdict, r.Check.Reasons, w.errs.String())
			}
			if !strings.Contains(strings.Join(r.Check.Reasons, "; "), c.want) {
				t.Errorf("the reasons are %q, want one that holds %q", r.Check.Reasons, c.want)
			}
			for _, ch := range r.Check.Checks {
				if ch.Result == "fail" || len(ch.Failures) != 0 {
					t.Errorf("%s is %s with failures %q: an UNKNOWN is never a failure", ch.Name, ch.Result, ch.Failures)
				}
				if ch.Result == "unknown" && !strings.HasPrefix(ch.Facts, "unknown: ") {
					t.Errorf("%s is unknown with facts %q: the reasons are in the facts", ch.Name, ch.Facts)
				}
			}
			if !c.sent {
				if n := len(w.rig.Front.Requests()); n != 0 {
					t.Errorf("the front took %d requests of a run decided before any", n)
				}
				for _, name := range []string{nText, nTool, nImage, nFingerprint, nKV, nStream, nAttribution} {
					if got := r.results()[name]; got != "unknown" {
						t.Errorf("%s is %s, want unknown (not run)", name, got)
					}
				}
			}
			// The text, on a rig of its own: the verdict word, and the same exit.
			tw := newCheckWorld(t, c.o)
			if c.hub != nil {
				tw.cli.hubBase = c.hub(t).URL
			}
			if code := tw.run("--images"); code != exitUnknown || !strings.Contains(tw.out.String(), "verdict: UNKNOWN\n") {
				t.Errorf("the text run: exit %d\n%s", code, tw.out.String())
			}
		})
	}
}

// The control of the recompute: the Instance of the case above, with a checkpoint whose template is the one it started with, passes through the command, so the recompute
// from the Hub's template is not a check that no Instance can pass.
func TestCheckRecomputesFromTheCheckpointsTemplateWhenTheSpecHasNone(t *testing.T) {
	md := modelchecktest.Deployment()
	md.Spec.Source.Served.ChatTemplate = nil
	w := newCheckWorld(t, modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: md})
	hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"config.json": "{}", "model.safetensors": "w", "chat_template.jinja": modelchecktest.StaleTemplate})
	w.cli.hubBase = hub.URL
	if code := w.run(); code != exitOK {
		t.Fatalf("exit %d\n%s\n%s", code, w.out.String(), w.errs.String())
	}
	tree, downloads := hub.Requests()
	if len(tree) == 0 || !slices.Equal(downloads, []string{"chat_template.jinja"}) {
		t.Errorf("the Hub saw %d listings and downloads %v: only the template file may be downloaded", len(tree), downloads)
	}
}

// A failure judged on a real reply wins over an UNKNOWN: the KV cache is below the context, and the text request is refused.
func TestCheckAFailureWinsOverAnUnknown(t *testing.T) {
	in := modelchecktest.Instance(modelchecktest.InstanceName, modelchecktest.InstanceUID, v1alpha1.InstanceReady)
	low := int64(100000)
	in.Status.KVCacheTokens = &low
	w := newCheckWorld(t, modelchecktest.Opts{Fault: "text-401", Instances: []*v1alpha1.Instance{in}})
	code, r := w.json()
	if code != exitFail || r.Check.Verdict != "fail" {
		t.Fatalf("exit %d, verdict %s", code, r.Check.Verdict)
	}
	if got := r.results(); got[nKV] != "fail" || got[nText] != "unknown" {
		t.Errorf("the results are %v", got)
	}
}

// The tool check is not applicable without the flags that turn on auto tool choice, and then no tool request is sent; and a deployment with no max-model-len flag is judged
// against the verification record, and says so.
func TestCheckToolAndKVFlags(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{Variant: &modelchecktest.NoTool})
	code, r := w.json()
	if code != exitOK || r.results()[nTool] != "notApplicable" {
		t.Fatalf("exit %d, results %v", code, r.results())
	}
	for _, q := range w.rig.Front.Requests() {
		if strings.Contains(q.Body, `"tools"`) {
			t.Errorf("a tool request was sent")
		}
	}
	w = newCheckWorld(t, modelchecktest.Opts{Variant: &modelchecktest.NoLen})
	code, r = w.json()
	if code != exitOK {
		t.Fatalf("exit %d", code)
	}
	for _, c := range r.Check.Checks {
		if c.Name == nKV && !strings.Contains(c.Facts, "the deployment's max-model-len flag: absent") {
			t.Errorf("the KV facts do not say the flag is absent: %q", c.Facts)
		}
	}
	w = newCheckWorld(t, modelchecktest.Opts{Variant: &modelchecktest.NoLen, Fault: "kv-below-max-model-len"})
	if code, r := w.json(); code != exitFail || r.results()[nKV] != "fail" {
		t.Errorf("a KV cache below the engine's own context, with no flag: exit %d, %v", code, r.results())
	}
}

// The front is unreachable: every request has no HTTP response, so every check that needs a reply is unknown, none fails, and the API's own checks still judge.
func TestCheckAnUnreachableFrontIsUnknown(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{})
	w.rig.FrontURL = refusedURL(t) // a front that is not there, on a port no other server in the test can be handed
	code, r := w.json()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	want := map[string]string{nIdentity: "unknown", nText: "unknown", nTool: "unknown", nImage: "notApplicable", nFingerprint: "unknown", nKV: "ok", nStream: "unknown", nAttribution: "unknown",
		"the engine's logged KV line": "notRead", "the staging the agent logged": "notRead"}
	if got := r.results(); !mapsEqual(got, want) {
		t.Errorf("the results are %v, want %v", got, want)
	}
}

// A managed deployment is refused with exit 2, and a usage mistake is exit 2 before anything is read; every message names the part and never the key.
func TestCheckUsageErrorsAndAManagedDeploymentAreExit2(t *testing.T) {
	managed := modelchecktest.Deployment()
	managed.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{Platform: "example-platform", CatalogName: "example/model"}}
	w := newCheckWorld(t, modelchecktest.Opts{Deployment: managed})
	if code := w.run(); code != exitUsage || !strings.Contains(w.errs.String(), "ModelDeployment example-ns/example-deployment is a managed one (HBEP-5): it has no Instance to check") || len(w.rig.Front.Requests()) != 0 {
		t.Errorf("a managed deployment: exit %d, %q", code, w.errs.String())
	}
	w = newCheckWorld(t, modelchecktest.Opts{})
	good := []string{"check", modelchecktest.DeploymentName, "--front", w.rig.FrontURL, "--key-file", w.keyFile}
	without := func(flag string) []string {
		var out []string
		for i := 0; i < len(good); i++ {
			if good[i] == flag {
				i++
				continue
			}
			out = append(out, good[i])
		}
		return out
	}
	if err := os.Chmod(w.keyFile, 0o644); err != nil {
		t.Fatal(err)
	}
	open := filepath.Join(t.TempDir(), "open.key")
	_ = os.WriteFile(open, []byte(modelchecktest.Key), 0o644)
	empty := filepath.Join(t.TempDir(), "empty.key")
	_ = os.WriteFile(empty, nil, 0o600)
	twolines := filepath.Join(t.TempDir(), "two.key")
	_ = os.WriteFile(twolines, []byte("one\ntwo\n"), 0o600)
	dir := t.TempDir()
	hubOpen := filepath.Join(t.TempDir(), "hub.token")
	_ = os.WriteFile(hubOpen, []byte("token"), 0o644)
	if err := os.Chmod(w.keyFile, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"no deployment", []string{"check", "--front", w.rig.FrontURL, "--key-file", w.keyFile}, "exactly one ModelDeployment name is required"},
		{"two deployments", append(cloneArgs(good), "another"), "exactly one ModelDeployment name is required"},
		{"no --front", without("--front"), "--front and --key-file are required"},
		{"no --key-file", without("--key-file"), "--front and --key-file are required"},
		{"a key file with mode 644", replaceArg(good, "--key-file", open), "the key file " + open + " has mode 0644; it must be 0600 or 0400 (owner only)"},
		{"a key file that is not there", replaceArg(good, "--key-file", filepath.Join(dir, "none")), "cannot be opened"},
		{"a key file that is a directory", replaceArg(good, "--key-file", dir), "is not a regular file"},
		{"an empty key file", replaceArg(good, "--key-file", empty), "is empty"},
		{"a key file of two lines", replaceArg(good, "--key-file", twolines), "holds more than one line"},
		{"a front that is ftp", replaceArg(good, "--front", "ftp://front.example:21"), "the front's URL is neither http nor https"},
		{"a front with a path", replaceArg(good, "--front", "https://front.example:8443/v1"), "the front's URL holds more than a scheme, a host and a port"},
		{"a front with credentials", replaceArg(good, "--front", "https://user:pw@front.example:8443"), "the front's URL holds credentials"},
		{"a Hub token file with mode 644", append(cloneArgs(good), "--hub-token-file", hubOpen), "hubfiles: unusable token file: " + hubOpen + " has mode 0644; it must be 0600 or 0400 (owner only)"},
		{"an unknown flag", append(cloneArgs(good), "--instance", "x"), "flag provided but not defined: -instance"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if code := w.runArgs(c.args...); code != exitUsage || !strings.Contains(w.errs.String(), c.want) {
				t.Errorf("exit %d, stderr %q, want exit 2 and %q", code, w.errs.String(), c.want)
			}
			if len(w.rig.Reads()) != 0 || len(w.rig.Front.Requests()) != 0 {
				t.Errorf("a usage error read %v and sent %d requests", w.rig.Reads(), len(w.rig.Front.Requests()))
			}
			for _, v := range []string{"user:pw"} {
				if strings.Contains(w.errs.String(), v) {
					t.Errorf("the message carries %q", v)
				}
			}
		})
	}
	// -h lists the flags, and exits 0.
	if code := w.runArgs("check", "-h"); code != exitOK || !strings.Contains(w.errs.String(), "-key-file") {
		t.Errorf("-h: exit %d, %q", code, w.errs.String())
	}
}

func cloneArgs(a []string) []string { return append([]string(nil), a...) }

func replaceArg(args []string, flag, value string) []string {
	out := append([]string(nil), args...)
	for i := range out {
		if out[i] == flag {
			out[i+1] = value
		}
	}
	return out
}

// docs/agent-cli.md's table of the checks names them as the command emits them, in order: the first column is read from the file, so a name changed in one place only fails.
func TestCheckTheDocsTableNamesTheChecksAsTheCommandEmitsThem(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "agent-cli.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, table, ok := strings.Cut(string(b), "### The checks\n")
	if !ok {
		t.Fatal("docs/agent-cli.md has no section 'The checks'")
	}
	var documented []string
	for _, l := range strings.Split(table, "\n") {
		if strings.HasPrefix(l, "## ") || strings.HasPrefix(l, "### ") {
			break
		}
		if cells := strings.Split(l, "|"); len(cells) > 2 && strings.HasPrefix(l, "| ") && !strings.HasPrefix(l, "| Check ") && !strings.HasPrefix(l, "|---") {
			documented = append(documented, strings.TrimSpace(cells[1]))
		}
	}
	w := newCheckWorld(t, modelchecktest.Opts{})
	_, r := w.json("--images")
	var emitted []string
	for _, c := range r.Check.Checks {
		if c.Result != "notRead" {
			emitted = append(emitted, c.Name)
		}
	}
	if !slices.Equal(documented, emitted) || !slices.Equal(emitted, allChecks) {
		t.Errorf("the docs table names %q, the command emits %q, the test types %q", documented, emitted, allChecks)
	}
}

// refusedURL is the URL of an API server that is not there: a loopback port bound for the test's lifetime and never listened on, so a
// connection to it is refused, as one to a server that has gone. A closed server's port does not do: the kernel hands a port it has just freed
// to the next listener asking for one, so a "gone" URL reached the next server the test started: in TestCheckExitCodesOfTheCredential the
// stand-in for a controller's credential, and in TestCheckAnUnreachableFrontIsUnknown the rig's own front, which then passed. A port that
// stays bound is handed to no one.
func refusedURL(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	in4, ok := sa.(*syscall.SockaddrInet4)
	if !ok || in4.Port == 0 {
		t.Fatalf("the reserved address is %v, want a loopback port", sa)
	}
	return fmt.Sprintf("http://127.0.0.1:%d", in4.Port)
}

// Connecting is the command's own: a SelfSubjectReview that failed is an API read that failed (exit 3), and everything else about the credential is a usage error (exit 2),
// because exit 1 means a check failed here. The real credential path (loadCaller) is run against a stand-in API server for each.
func TestCheckExitCodesOfTheCredential(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "front.key")
	if err := os.WriteFile(key, []byte(modelchecktest.Key), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(env Env, args ...string) (int, string) {
		rt := &cli{env: env}
		rt.connectNoProgram = func(ctx context.Context, kubeconfig string, stderr io.Writer) (*caller, error) {
			return loadCallerWith(ctx, kubeconfig, env, stderr, callerOptions{noProgram: true})
		}
		var out, errs bytes.Buffer
		code := rt.run(context.Background(), append([]string{"check", modelchecktest.DeploymentName, "--front", "http://127.0.0.1:1", "--key-file", key}, args...), strings.NewReader(""), &out, &errs)
		return code, errs.String()
	}
	goneURL := refusedURL(t)
	controller := newAPIServer(t, "system:serviceaccount:hpcburst-system:controller", []string{"system:serviceaccounts:hpcburst-system"})
	empty := newAPIServer(t, "", nil)
	for _, c := range []struct {
		name string
		env  Env
		args []string
		want int
		in   string
	}{
		{"the API is not there: the SelfSubjectReview fails", Env{}, []string{"--kubeconfig", kubeconfigFor(t, dir, "gone", goneURL, "ns")}, exitUnknown, "an API read failed"},
		{"the API reports no user name", Env{}, []string{"--kubeconfig", kubeconfigFor(t, dir, "empty", empty.URL, "ns")}, exitUnknown, "no user name"},
		{"a controller's credential", Env{}, []string{"--kubeconfig", kubeconfigFor(t, dir, "controller", controller.URL, "ns")}, exitUsage, "outside the capacity guard"},
		{"a kubeconfig that is not there", Env{}, []string{"--kubeconfig", filepath.Join(dir, "none")}, exitUsage, "does not exist"},
		{"no kubeconfig at all", Env{}, nil, exitUsage, "no kubeconfig"},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, errs := run(c.env, c.args...)
			if code != c.want || !strings.Contains(errs, c.in) {
				t.Errorf("exit %d, stderr %q, want exit %d and %q", code, errs, c.want, c.in)
			}
		})
	}
}

// A usage mistake in a flag or the name is exit 2 before the credential is even looked at: the connection is never made.
func TestCheckUsageErrorsAreFoundBeforeAnythingIsConnected(t *testing.T) {
	w := newCheckWorld(t, modelchecktest.Opts{})
	connected := 0
	w.cli.connectNoProgram = func(context.Context, string, io.Writer) (*caller, error) {
		connected++
		return nil, apiReadError{errors.New("the API is not there")}
	}
	for _, args := range [][]string{
		{"check", modelchecktest.DeploymentName, "--front", "ftp://front.example:21", "--key-file", w.keyFile},
		{"check", modelchecktest.DeploymentName, "--front", "https://front.example:8443/v1", "--key-file", w.keyFile},
		{"check", "Not_A_Name", "--front", w.rig.FrontURL, "--key-file", w.keyFile},
		{"check", modelchecktest.DeploymentName, "--front", w.rig.FrontURL, "--key-file", filepath.Join(t.TempDir(), "none")},
	} {
		if code := w.runArgs(args...); code != exitUsage {
			t.Errorf("%v: exit %d, want 2 (stderr %q)", args, code, w.errs.String())
		}
	}
	if connected != 0 {
		t.Errorf("the credential was loaded %d times for runs that were usage errors", connected)
	}
	// And a connection that fails for the API's sake is UNKNOWN, through the fake connect too.
	if code := w.run(); code != exitUnknown || connected != 1 {
		t.Errorf("a failed SelfSubjectReview: exit %d after %d connections, want 3 after 1", code, connected)
	}
}

// When no single Instance was found (none ready, two of its own on two Providers, another deployment's ready Instance on the same pinned name), none is named as the one checked: the JSON
// leaves `instance` and `deploymentID` out, the text says "instance: none checked", and the reason names EVERY ready Instance the pinned name reaches, the deployment's own
// included.
func TestCheckWhenNoSingleInstanceIsFoundNoneIsNamedAsTheOneChecked(t *testing.T) {
	otherMD := modelchecktest.Deployment()
	otherMD.Name, otherMD.UID = "other-deployment", types.UID("00000000-0000-4000-8000-0000000000c0")
	other := modelchecktest.Instance("other-deployment-aaaaa", "00000000-0000-4000-8000-0000000000d1", v1alpha1.InstanceReady)
	other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = otherMD.Name, otherMD.UID
	own := modelchecktest.Instance(modelchecktest.InstanceName, modelchecktest.InstanceUID, v1alpha1.InstanceReady)
	second := modelchecktest.Instance("example-deployment-bbbbb", "00000000-0000-4000-8000-0000000000c2", v1alpha1.InstanceReady)
	second.Labels[v1alpha1.LabelProvider] = "another-provider"
	pending := modelchecktest.Instance("example-deployment-p", "00000000-0000-4000-8000-0000000000c1", v1alpha1.InstancePending)
	for _, c := range []struct {
		name  string
		o     modelchecktest.Opts
		names []string // every ready Instance the reason must name
	}{
		{"no ready Instance", modelchecktest.Opts{Instances: []*v1alpha1.Instance{pending}}, nil},
		{"two ready Instances of its own on two Providers", modelchecktest.Opts{Instances: []*v1alpha1.Instance{own, second}}, []string{"example-ns/example-deployment-aaaaa", "example-ns/example-deployment-bbbbb"}},
		{"another deployment's ready Instance on the pinned name", modelchecktest.Opts{Instances: []*v1alpha1.Instance{own, other}, Extra: []client.Object{otherMD}},
			[]string{"example-ns/example-deployment-aaaaa", "example-ns/other-deployment-aaaaa"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newCheckWorld(t, c.o)
			if code := w.run("--json"); code != exitUnknown {
				t.Fatalf("exit %d\n%s", code, w.errs.String())
			}
			var raw struct {
				Check map[string]json.RawMessage `json:"check"`
			}
			if err := json.Unmarshal(w.out.Bytes(), &raw); err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{"instance", "deploymentID"} {
				if _, there := raw.Check[k]; there {
					t.Errorf("the JSON has %q, which a run with no single Instance leaves out: %s", k, raw.Check[k])
				}
			}
			var r report
			_ = json.Unmarshal(w.out.Bytes(), &r)
			reasons := strings.Join(r.Check.Reasons, "; ")
			for _, n := range c.names {
				if !strings.Contains(reasons, n) {
					t.Errorf("the reasons %q do not name the ready Instance %s", reasons, n)
				}
			}
			tw := newCheckWorld(t, c.o)
			if code := tw.run(); code != exitUnknown {
				t.Fatalf("text: exit %d", code)
			}
			contains(t, "the text output", tw.out.String(), "verdict: UNKNOWN\n", "instance: none checked\n")
			lacks(t, "the text output", tw.out.String(), "\ndeployment ID: ", "(uid ")
		})
	}
}

// A later Instance read that fails does not hide what the KV read showed: the KV status the KV read saw is below the context (or unset), the throughput read then fails, and
// the verdict is FAIL (exit 1), not UNKNOWN. Instance reads go Record, KV, throughput; the third is the one that fails. And the KV read's own failure is UNKNOWN.
func TestCheckALaterFailedReadDoesNotTurnAKVFailureIntoAnUnknown(t *testing.T) {
	failNth := func(n int) func(obj client.Object, key client.ObjectKey) error {
		calls := 0
		return func(obj client.Object, _ client.ObjectKey) error {
			if _, ok := obj.(*v1alpha1.Instance); ok {
				calls++
				if calls == n {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "instances"}, "x", nil)
				}
			}
			return nil
		}
	}
	for _, c := range []struct {
		name  string
		fault string
		nth   int
		code  int
		kv    string
	}{
		{"kvCacheTokens below the flag, then the throughput read fails", "kv-below-max-model-len", 3, exitFail, "fail"},
		{"kvCacheTokens unset, then the throughput read fails", "kv-unset", 3, exitFail, "fail"},
		{"a healthy KV cache, then the throughput read fails", "", 3, exitOK, "ok"},
		{"the KV read itself fails", "", 2, exitUnknown, "unknown"},
		{"the KV read fails beside a record that is below the context", "record-max-model-len-low", 2, exitFail, "fail"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newCheckWorld(t, modelchecktest.Opts{Fault: c.fault, GetErr: failNth(c.nth)})
			code, r := w.json()
			if code != c.code || r.results()[nKV] != c.kv {
				t.Errorf("exit %d, the KV check %q, want exit %d and %q (reasons %q)", code, r.results()[nKV], c.code, c.kv, r.Check.Reasons)
			}
		})
	}
}

// The Hub token file is validated as pkg/hubfiles reads a token (hubfiles.CheckTokenFile, the same code): a file that a read of the Hub would refuse is exit 2 before anything is
// read, whether or not the spec has a template of its own (the Hub is not read then, and the file would never be looked at). The message names the file and what is wrong and
// holds no content.
func TestCheckAMalformedHubTokenFileIsAUsageErrorBeforeAnythingIsRead(t *testing.T) {
	const secret = "SEEDHUBTOKENCONTENT"
	dir := t.TempDir()
	write := func(name, content string, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(p, mode)
		return p
	}
	cases := []struct{ name, path, want string }{
		{"empty", write("empty", "", 0o600), "is empty"},
		{"only whitespace", write("blank", "\n  \n", 0o600), "is empty"},
		{"two lines", write("two", secret+"\nsecond\n", 0o600), "holds more than one line or characters a token cannot have"},
		{"a space inside", write("space", "to ken "+secret, 0o600), "holds more than one line or characters a token cannot have"},
		{"larger than the limit", write("big", strings.Repeat("a", 4097), 0o600), "is larger than 4096 bytes"},
		{"mode 644", write("open", secret, 0o644), "has mode 0644"},
		{"not a regular file", dir, "is not a regular file"},
		{"not there", filepath.Join(dir, "none"), "no such file or directory"},
	}
	stale := modelchecktest.Deployment()
	stale.Spec.Source.Served.ChatTemplate = nil
	for _, o := range []struct {
		name string
		opts modelchecktest.Opts
	}{{"a spec with a template of its own", modelchecktest.Opts{}}, {"a spec with none", modelchecktest.Opts{Deployment: stale}}} {
		for _, c := range cases {
			t.Run(o.name+"/"+c.name, func(t *testing.T) {
				w := newCheckWorld(t, o.opts)
				connected := 0
				w.cli.connectNoProgram = func(context.Context, string, io.Writer) (*caller, error) { connected++; return nil, io.EOF }
				if code := w.run("--hub-token-file", c.path); code != exitUsage || !strings.Contains(w.errs.String(), c.want) {
					t.Errorf("exit %d, stderr %q, want exit 2 and %q", code, w.errs.String(), c.want)
				}
				if connected != 0 || len(w.rig.Reads()) != 0 || len(w.rig.Front.Requests()) != 0 {
					t.Errorf("a usage error connected %d times, read %v and sent %d requests", connected, w.rig.Reads(), len(w.rig.Front.Requests()))
				}
				if strings.Contains(w.errs.String(), secret) || strings.Contains(w.out.String(), secret) {
					t.Errorf("the token's content is in the output")
				}
			})
		}
	}
	// The control: a good token file is no usage error.
	w := newCheckWorld(t, modelchecktest.Opts{})
	if code := w.run("--hub-token-file", write("good", "example-hub-token\n", 0o600)); code != exitOK {
		t.Errorf("a good token file: exit %d, stderr %q", code, w.errs.String())
	}
}

// hpcburst check starts no process: a kubeconfig whose credentials come from a program (a users[].user.exec plugin, or an auth provider) is refused, before the
// SelfSubjectReview, which is where client-go would run it. The plugin here writes a marker file if it is run. The control runs the very same kubeconfig through the
// credential path every other command has (callerOptions{}), where the plugin IS run: so the marker is something the test can see.
func TestCheckRefusesAKubeconfigThatRunsAProgramForItsCredentials(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "plugin-ran")
	// A TLS stand-in: client-go reads a kubeconfig's credentials, a plugin's included, only for a server it can send them to securely.
	var mu sync.Mutex
	var seen []string
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview",
			"status": map[string]any{"userInfo": map[string]any{"username": userA, "groups": groupsOfAgent}}})
	}))
	t.Cleanup(api.Close)
	requests := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
	exec := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: %q, insecure-skip-tls-verify: true}}]
users: [{name: u, user: {exec: {apiVersion: client.authentication.k8s.io/v1, command: /bin/sh, interactiveMode: Never, args: ["-c", "touch %s; echo '{\"apiVersion\":\"client.authentication.k8s.io/v1\",\"kind\":\"ExecCredential\",\"status\":{\"token\":\"t\"}}'"]}}}]
contexts: [{name: x, context: {cluster: c, user: u, namespace: ns}}]
current-context: x
`, api.URL, marker)
	provider := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: %q, insecure-skip-tls-verify: true}}]
users: [{name: u, user: {auth-provider: {name: oidc, config: {idp-issuer-url: "https://issuer.example", client-id: x}}}}]
contexts: [{name: x, context: {cluster: c, user: u, namespace: ns}}]
current-context: x
`, api.URL)
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	key := filepath.Join(dir, "front.key")
	if err := os.WriteFile(key, []byte(modelchecktest.Key), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, kubeconfig string }{{"an exec plugin", write("exec.kubeconfig", exec)}, {"an auth provider", write("provider.kubeconfig", provider)}} {
		t.Run(c.name, func(t *testing.T) {
			env := Env{}
			rt := &cli{env: env}
			rt.connectNoProgram = func(ctx context.Context, kubeconfig string, stderr io.Writer) (*caller, error) {
				return loadCallerWith(ctx, kubeconfig, env, stderr, callerOptions{noProgram: true})
			}
			var out, errs bytes.Buffer
			code := rt.run(context.Background(), []string{"check", modelchecktest.DeploymentName, "--kubeconfig", c.kubeconfig, "--front", "http://127.0.0.1:1", "--key-file", key},
				strings.NewReader(""), &out, &errs)
			if code != exitUsage || !strings.Contains(errs.String(), "the kubeconfig runs a program for its credentials") {
				t.Errorf("exit %d, stderr %q, want exit 2 naming why", code, errs.String())
			}
			if _, err := os.Stat(marker); err == nil {
				t.Errorf("the plugin ran: its marker file is there")
			}
			if got := requests(); len(got) != 0 {
				t.Errorf("the API server saw %q: not even the SelfSubjectReview may be made", got)
			}
		})
	}
	// The control: the credential path of the other commands runs the plugin on its SelfSubjectReview.
	if _, err := loadCaller(context.Background(), filepath.Join(dir, "exec.kubeconfig"), Env{}, io.Discard); err != nil {
		t.Logf("the other commands' credential path: %v", err)
	}
	if got := requests(); len(got) == 0 {
		t.Errorf("the control reached no API server, so the check above shows nothing")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Errorf("the control did not run the plugin (no marker), so the test cannot see a plugin that runs: %v", err)
	}
}
