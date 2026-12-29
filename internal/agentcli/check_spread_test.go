package agentcli

// hpcburst check across a handover (HBEP-10, Operator checks, "Which Instances it checks", amended 2026-12-29), through the command, against the fake API and a fake
// front that serves several Instances. The front picks the Instance of each request from the request alone (modelchecktest's Front.pick: a session id it has not seen
// takes the next Instance in turn), so the spread is the run's own doing; and every count of requests here is the FRONT's record of what it took, never the command's.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// The requests of a run with one ready Instance, as the command sent them before a run could judge more than one (main at ac72d553), typed here: the bodies' SHA-256,
// in order, and the headers each request carried. With one Instance the command sends exactly these: no session header, no attempt beyond the one of each check,
// whatever the front answers (HBEP-10: "with one, as before"; HBEP-5, Conversation key: the session header is sent while a deployment has more than one ready Instance).
var (
	oneInstanceText   = "d08ec8c7a50a5aa466286624cdf1d5c45eac5c8a5a3ce18291e681adbec9c271"
	oneInstanceTool   = "e38647bd2bfdcd70460290b456b95f7acb779bc6507b9f02b05c84fa6609490c"
	oneInstanceRed    = "5d7e891cd692f5ff2dd89397ac2193987202ba6b97fa2d156b463ef6f5814fd6"
	oneInstanceBlue   = "59d1fd9d5d516e864e75b346f40e72e3f2d7645d883761037c01b77b41f833e7"
	oneInstanceStream = "555fea8d81aa79e61a20d2948212602a9b9161d3ffbcf0d3a5c943e441fb8b57"
	oneInstanceHeader = []string{"Accept-Encoding", "Authorization", "Content-Length", "Content-Type", "User-Agent"}
)

// bodySums are the SHA-256 of each request's body, in order, and fails the test on a request whose headers are not oneInstanceHeader.
func bodySums(t *testing.T, reqs []modelchecktest.Seen) []string {
	t.Helper()
	var out []string
	for _, r := range reqs {
		var names []string
		for k := range r.Header {
			names = append(names, k)
		}
		sort.Strings(names)
		if !slices.Equal(names, oneInstanceHeader) || r.Method != "POST" || r.Path != "/v1/chat/completions" {
			t.Errorf("a request %s %s carried the headers %q, want %q", r.Method, r.Path, names, oneInstanceHeader)
		}
		sum := sha256.Sum256([]byte(r.Body))
		out = append(out, hex.EncodeToString(sum[:]))
	}
	return out
}

// With one ready Instance the command sends the requests it always sent, the same bodies with the same headers and no session header, and makes no second attempt
// of a check whatever the front answers: a refused key, no answer, a reply the front emitted, a reply naming another Instance. The verdicts are the existing tests'.
func TestCheckWithOneInstanceSendsTheRequestsItAlwaysSent(t *testing.T) {
	plain := []string{oneInstanceText, oneInstanceTool, oneInstanceStream}
	five := []string{oneInstanceText, oneInstanceTool, oneInstanceRed, oneInstanceBlue, oneInstanceStream}
	for _, c := range []struct {
		fault  string
		images bool
		want   []string
	}{
		{"", false, plain},
		{"", true, five},
		// With --images, main (526e78c2, captured 29 Dec 2026) sends all five whatever the front answers: a refused or unanswered red image still sends the blue one.
		{"all-401", true, five},
		{"all-403", true, five},
		{"all-no-response", true, five},
		{"all-401", false, plain},
		{"all-no-response", false, plain},
		{"reply-from-front", false, plain},
		{"reply-other-instance", false, plain},
		{"text-503", false, plain},
	} {
		t.Run(fmt.Sprintf("%s images %t", c.fault, c.images), func(t *testing.T) {
			w := newCheckWorld(t, modelchecktest.Opts{Fault: c.fault})
			var args []string
			if c.images {
				args = append(args, "--images")
			}
			w.run(args...)
			if got := bodySums(t, w.rig.Front.Requests()); !slices.Equal(got, c.want) {
				t.Errorf("the front took the bodies %q, want %q", got, c.want)
			}
		})
	}
}

// The Instances of a handover, typed here: the deployment's own A and B, ready when the run starts, with the same Provider and deployment ID (the fixtures'); C, of the
// deployment's own too, not ready at the start; and X, another deployment's.
const (
	instA = modelchecktest.InstanceName
	instB = "example-deployment-bbbbb"
	instC = "example-deployment-ccccc"
	instX = "other-deployment-xxxxx"
	uidA  = string(modelchecktest.InstanceUID)
	uidB  = "00000000-0000-4000-8000-0000000000b2"
	uidC  = "00000000-0000-4000-8000-0000000000c3"
	uidX  = "00000000-0000-4000-8000-0000000000d4"
	nameA = modelchecktest.Namespace + "/" + instA
	nameB = modelchecktest.Namespace + "/" + instB
	nameC = modelchecktest.Namespace + "/" + instC
)

// handover is the API of a handover: A and B ready, and the Instances more given.
func handover(more ...*v1alpha1.Instance) []*v1alpha1.Instance {
	return append([]*v1alpha1.Instance{
		modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady),
		modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady),
	}, more...)
}

// laterC is C: the deployment's own, still pending when the run starts.
func laterC() *v1alpha1.Instance {
	return modelchecktest.Instance(instC, types.UID(uidC), v1alpha1.InstancePending)
}

// The backends of the front: an Instance, for the kinds given (every kind when none).
func backend(name, uid string, kinds ...string) modelchecktest.Backend {
	return modelchecktest.Backend{Name: name, UID: uid, Kinds: kinds}
}

// spreadCheck is a command line of hpcburst check over a rig with the Instances given and a front that routes to the backends given.
func spreadCheck(t *testing.T, o modelchecktest.Opts, backends ...modelchecktest.Backend) *checkWorld {
	t.Helper()
	w := newCheckWorld(t, o)
	w.rig.Front.Backends = backends
	return w
}

// spreadReport is the JSON of a run that judged more than one Instance, read back.
type spreadReport struct {
	Check struct {
		Instance  *json.RawMessage `json:"instance"`
		ID        string           `json:"deploymentID"`
		Checks    []checkJSON      `json:"checks"`
		Verdict   string           `json:"verdict"`
		Reasons   []string         `json:"reasons"`
		Instances []struct {
			Name         string      `json:"name"`
			UID          string      `json:"uid"`
			Provider     string      `json:"provider"`
			DeploymentID string      `json:"deploymentID"`
			Checks       []checkJSON `json:"checks"`
			Verdict      string      `json:"verdict"`
			Reasons      []string    `json:"reasons"`
		} `json:"instances"`
		Later []struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"laterInstances"`
	} `json:"check"`
}

type checkJSON struct {
	Name     string   `json:"name"`
	Result   string   `json:"result"`
	Failures []string `json:"failures"`
	Facts    string   `json:"facts"`
}

func (w *checkWorld) spreadJSON(extra ...string) (int, spreadReport) {
	w.t.Helper()
	code := w.run(append([]string{"--json"}, extra...)...)
	var r spreadReport
	if err := json.Unmarshal(w.out.Bytes(), &r); err != nil {
		w.t.Fatalf("the output is not JSON: %v\n%s\nstderr: %s", err, w.out.String(), w.errs.String())
	}
	return code, r
}

// results are the results of a list of checks, by name.
func results(cs []checkJSON) map[string]string {
	out := map[string]string{}
	for _, c := range cs {
		out[c.Name] = c.Result
	}
	return out
}

// facts are the facts of the check named.
func factsOf(cs []checkJSON, name string) string {
	for _, c := range cs {
		if c.Name == name {
			return c.Facts
		}
	}
	return ""
}

// instanceResults are each judged Instance's results, by its <namespace>/<name>.
func (r spreadReport) instanceResults() map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, in := range r.Check.Instances {
		out[in.Name] = results(in.Checks)
	}
	return out
}

// kinds counts the requests the FRONT took, by kind (its own record, never the command's).
func kinds(w *checkWorld) map[string]int {
	out := map[string]int{}
	for _, r := range w.rig.Front.Requests() {
		out[modelchecktest.KindOf([]byte(r.Body))]++
	}
	return out
}

// mapsOfMapsEqual compares two results by Instance.
func mapsOfMapsEqual(a, b map[string]map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if !mapsEqual(v, b[k]) {
			return false
		}
	}
	return true
}

// healthyInstance is the results of a judged Instance that answered every check, with the stream judged on it (stream "ok") or on the other ("notApplicable").
func healthyInstance(stream string, images string) map[string]string {
	return map[string]string{nIdentity: "ok", nText: "ok", nTool: "ok", nImage: images, nFingerprint: "ok", nKV: "ok", nStream: stream, nAttribution: "ok"}
}

// A handover's two ready Instances are both judged, each by the replies that named it: the front spreads the attempts by the session ids the run sends, the text and the
// tool call each reach both in two attempts, the image pair (one attempt, one session id) reaches both in two, and the stream, judged once, reaches one. Each
// Instance's own checks are in the output, and the stream is not applicable for the one it did not reach.
func TestCheckJudgesBothReadyInstancesOfAHandover(t *testing.T) {
	for _, images := range []bool{false, true} {
		w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), backend(instB, uidB))
		var args []string
		img := "notApplicable"
		if images {
			args, img = append(args, "--images"), "ok"
		}
		code, r := w.spreadJSON(args...)
		if code != exitOK || r.Check.Verdict != "pass" {
			t.Fatalf("images %t: exit %d, verdict %s, reasons %q", images, code, r.Check.Verdict, r.Check.Reasons)
		}
		want := map[string]map[string]string{nameA: healthyInstance("ok", img), nameB: healthyInstance("notApplicable", img)}
		if got := r.instanceResults(); !mapsOfMapsEqual(got, want) {
			t.Errorf("images %t: each Instance's results are %v, want %v", images, got, want)
		}
		for _, in := range r.Check.Instances {
			if in.Verdict != "pass" || in.Provider != modelchecktest.Provider || in.DeploymentID != modelchecktest.DeployID {
				t.Errorf("images %t: %s: verdict %s, provider %s, ID %s", images, in.Name, in.Verdict, in.Provider, in.DeploymentID)
			}
		}
		// Each Instance's own count of the replies that named it: A took the text, the tool call, the stream (and the first pair), B the text and the tool call (and the
		// second pair), in the order the front hands out new session ids.
		wantAttr := map[string]string{nameA: "3 of 3 responses that named it carried it", nameB: "2 of 2 responses that named it carried it"}
		if images {
			wantAttr = map[string]string{nameA: "5 of 5 responses that named it carried it", nameB: "4 of 4 responses that named it carried it"}
		}
		for _, in := range r.Check.Instances {
			if f := factsOf(in.Checks, nAttribution); f != wantAttr[in.Name] {
				t.Errorf("images %t: %s's attribution facts are %q, want %q", images, in.Name, f, wantAttr[in.Name])
			}
		}
		wantKinds := map[string]int{"text": 2, "tool": 2, "stream": 1}
		if images {
			wantKinds["image"] = 4
		}
		if got := kinds(w); !mapsEqual(intsToStrings(got), intsToStrings(wantKinds)) {
			t.Errorf("images %t: the front took %v, want %v", images, got, wantKinds)
		}
	}
}

func intsToStrings(m map[string]int) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = fmt.Sprint(v)
	}
	return out
}

// Every attempt carries a fresh x-session-id, a prefix of the run and a counter: the text, the tool call and the stream one each, the image pair one for both its
// requests; and another run has another prefix. The front's own record of the headers is read.
func TestCheckEachAttemptCarriesAFreshSessionID(t *testing.T) {
	prefixes := map[string]bool{}
	for run := 0; run < 2; run++ {
		w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), backend(instB, uidB))
		if code := w.run("--images"); code != exitOK {
			t.Fatalf("exit %d\n%s", code, w.out.String())
		}
		seen := map[string]int{}
		var order []string
		for _, r := range w.rig.Front.Requests() {
			id := r.Header.Get("X-Session-Id")
			if id == "" {
				t.Fatalf("a request of kind %s carried no x-session-id", modelchecktest.KindOf([]byte(r.Body)))
			}
			if seen[id] == 0 {
				order = append(order, id)
			}
			seen[id]++
		}
		// 2 text, 2 tool, 2 pairs, 1 stream: 7 attempts, each its own id; a pair's two requests share theirs.
		if len(order) != 7 {
			t.Errorf("run %d: %d distinct session ids, want 7 (one per attempt): %v", run, len(order), seen)
		}
		for i, id := range order {
			prefix, n, ok := cutLast(id, "-")
			if !ok || !strings.HasPrefix(prefix, "hpcburst-check-") || n != fmt.Sprint(i+1) {
				t.Errorf("run %d: the session id %q is not the run's prefix and the attempt's number %d", run, id, i+1)
			}
			prefixes[prefix] = true
			want := 1
			if i == 4 || i == 5 { // the two image pairs
				want = 2
			}
			if seen[id] != want {
				t.Errorf("run %d: the session id of attempt %d was sent %d times, want %d", run, i+1, seen[id], want)
			}
		}
	}
	if len(prefixes) != 2 {
		t.Errorf("two runs used the prefixes %v, want one each", prefixes)
	}
}

// cutLast cuts s at its last sep.
func cutLast(s, sep string) (before, after string, ok bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}

// An Instance that a check never reaches is unknown for that check, "not reached in 6 attempts", never a pass: here the front never sends B the text request, so B's
// text check and its fingerprint (read from the text reply) are unknown, B's other checks are judged, A is judged whole, and the verdict is UNKNOWN (exit 3). The text
// check made its 6 attempts, as the front counted them.
func TestCheckAnInstanceACheckNeverReachesIsUnknownForThatCheck(t *testing.T) {
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), backend(instB, uidB, "tool", "image", "stream"))
	code, r := w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	got := r.instanceResults()
	if got[nameA][nText] != "ok" || got[nameB][nText] != "unknown" || got[nameB][nFingerprint] != "unknown" || got[nameB][nTool] != "ok" || got[nameB][nKV] != "ok" {
		t.Errorf("the results are %v", got)
	}
	for _, in := range r.Check.Instances {
		if in.Name == nameB && !strings.HasPrefix(factsOf(in.Checks, nText), "unknown: the text check: not reached in 6 attempts") {
			t.Errorf("B's text facts: %q", factsOf(in.Checks, nText))
		}
	}
	if results(r.Check.Checks)[nText] != "unknown" || !slices.Contains(r.Check.Reasons, nameB+": the text check: not reached in 6 attempts") {
		t.Errorf("the top-level text check is %s, the reasons %q", results(r.Check.Checks)[nText], r.Check.Reasons)
	}
	if n := kinds(w)["text"]; n != 6 {
		t.Errorf("the front took %d text requests, want 6", n)
	}
}

// An Instance that no reply named at all, of any check, is unknown for every check of replies, and so are its attribution and the deployment ID its replies name: never
// a pass, and never the "no response" failure of a run that recorded none. Its own objects are still judged (its KV check is ok).
func TestCheckAnInstanceNoReplyNamedIsUnknownForAttributionAndItsReplyIDs(t *testing.T) {
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA))
	code, r := w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	want := map[string]string{nIdentity: "unknown", nText: "unknown", nTool: "unknown", nImage: "notApplicable", nFingerprint: "unknown", nKV: "ok", nStream: "notApplicable", nAttribution: "unknown"}
	if got := r.instanceResults()[nameB]; !mapsEqual(got, want) {
		t.Errorf("B's results are %v, want %v", got, want)
	}
	for _, want := range []string{nameB + ": no reply named the Instance in 6 attempts of each check, so its attribution is unknown",
		nameB + ": no reply named the Instance in 6 attempts of each check, so the deployment ID its replies name is unknown"} {
		if !slices.Contains(r.Check.Reasons, want) {
			t.Errorf("the reasons %q lack %q", r.Check.Reasons, want)
		}
	}
}

// A failure judged for one Instance wins over an unknown of another check, or of another Instance: FAIL, exit 1.
func TestCheckAFailureWinsOverAnUnknownAcrossInstances(t *testing.T) {
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), modelchecktest.Backend{Name: instB, UID: uidB, Fault: "text-wrong-answer", Kinds: []string{"text"}})
	code, r := w.spreadJSON()
	if code != exitFail || r.Check.Verdict != "fail" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	if got := r.instanceResults()[nameB]; got[nText] != "fail" || got[nTool] != "unknown" {
		t.Errorf("B's results are %v", got)
	}
	if top := results(r.Check.Checks); top[nText] != "fail" || top[nTool] != "unknown" {
		t.Errorf("over them: %v", top)
	}
	for _, reason := range r.Check.Reasons {
		if strings.Contains(reason, "not reached") {
			t.Errorf("a FAIL's reasons hold an unknown's: %q", reason)
		}
	}
}

// One Instance failing a check fails the run: a failure judged on B's real reply, or on B's own status or record, is FAIL (exit 1) and names B, while A's same check
// is ok.
func TestCheckOneInstanceFailingACheckFailsTheRun(t *testing.T) {
	lowKV := modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	lowKV.Status.KVCacheTokens = new(int64)
	*lowKV.Status.KVCacheTokens = 100000
	badLabel := modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	badLabel.Spec.IdentityRecord = "id-" + modelchecktest.OtherDisplay
	for _, c := range []struct {
		name      string
		instances []*v1alpha1.Instance
		b         modelchecktest.Backend
		check     string
		failure   string
	}{
		{"a wrong answer in B's reply", handover(), modelchecktest.Backend{Name: instB, UID: uidB, Fault: "text-wrong-answer"}, nText,
			nameB + ": the text check: message.content does not hold the answer 391 as a whole number (the reasoning text does not count)"},
		{"a short stream from B", handover(), modelchecktest.Backend{Name: instB, UID: uidB, Fault: "stream-short"}, nStream,
			nameB + ": the throughput stream's usage counts 1000 completion tokens, want exactly 1024"},
		{"B's own KV cache below the context", []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), lowKV}, backend(instB, uidB), nKV,
			nameB + ": the KV check: status.kvCacheTokens is 100000, below the example's max-model-len of 262144"},
		{"B's own identity record name", []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), badLabel}, backend(instB, uidB), nIdentity,
			nameB + ": the Instance's deployment-ID label or identity record is not its ID's display form"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := backend(instA, uidA)
			if c.check == nStream {
				a.Kinds = []string{"text", "tool"} // the stream goes to B
			}
			w := spreadCheck(t, modelchecktest.Opts{Instances: c.instances}, a, c.b)
			code, r := w.spreadJSON()
			if code != exitFail || r.Check.Verdict != "fail" {
				t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
			}
			got := r.instanceResults()
			wantA := "ok"
			if c.check == nStream {
				wantA = "notApplicable" // the stream is judged once, on B
			}
			if got[nameB][c.check] != "fail" || got[nameA][c.check] != wantA || results(r.Check.Checks)[c.check] != "fail" {
				t.Errorf("%s: B %s, A %s, over them %s", c.check, got[nameB][c.check], got[nameA][c.check], results(r.Check.Checks)[c.check])
			}
			if !slices.Contains(r.Check.Reasons, c.failure) {
				t.Errorf("the reasons %q lack %q", r.Check.Reasons, c.failure)
			}
		})
	}
}

// A reply the front emitted is judged as with one Instance, for the run, whatever Instance it names: a 503 fails the check it answered (never UNKNOWN) and attribution,
// for the run, while the Instance it names keeps its own result, and it counts toward the check's 6 attempts (the front's record: a front that answers every other text
// request with a 503 and never sends B one takes 6); a 401 (the key refused) is UNKNOWN, for the run, fails nothing, and ends the check's attempts (the rider of
// 29 Dec 2026), so A and B are not reached for it.
func TestCheckAFrontEmittedReplyIsJudgedForTheRun(t *testing.T) {
	front503 := modelchecktest.Backend{Name: instA, UID: uidA, Status: 503, Kinds: []string{"text"}}
	front401 := modelchecktest.Backend{Name: instA, UID: uidA, Status: 401, Kinds: []string{"text"}}

	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, front503, backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitFail || r.Check.Verdict != "fail" {
		t.Fatalf("a front 503: exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	top := results(r.Check.Checks)
	if top[nText] != "fail" || top[nAttribution] != "fail" {
		t.Errorf("a front 503: over the Instances and the run %v", top)
	}
	for _, want := range []string{"the run: the text check: HTTP status 503, want 200", "the run: a response lacked its attribution headers"} {
		if !slices.Contains(r.Check.Reasons, want) {
			t.Errorf("a front 503: the reasons %q lack %q", r.Check.Reasons, want)
		}
	}
	if got := r.instanceResults(); got[nameA][nText] != "ok" || got[nameA][nAttribution] != "ok" || got[nameB][nText] != "ok" {
		t.Errorf("a front 503 naming A is A's: %v", got)
	}
	// Counted toward the 6: the front's 503s and A's replies take turns, B is never sent the text request, and the front takes 6, not more.
	w = spreadCheck(t, modelchecktest.Opts{Instances: handover()}, front503, backend(instA, uidA), backend(instB, uidB, "tool", "stream"))
	if code, r := w.spreadJSON(); code != exitFail || r.instanceResults()[nameB][nText] != "unknown" {
		t.Errorf("a front 503 beside A alone: exit %d, B's text %s", code, r.instanceResults()[nameB][nText])
	}
	if n := kinds(w)["text"]; n != 6 {
		t.Errorf("a front 503 beside A alone: the front took %d text requests, want 6", n)
	}

	w = spreadCheck(t, modelchecktest.Opts{Instances: handover()}, front401, backend(instA, uidA), backend(instB, uidB))
	code, r = w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("a front 401: exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	for _, c := range r.Check.Checks {
		if len(c.Failures) != 0 {
			t.Errorf("a front 401: %s fails %q", c.Name, c.Failures)
		}
	}
	if !slices.Contains(r.Check.Reasons, "the run: the text check: HTTP status 401, want 200") {
		t.Errorf("a front 401: the reasons %q", r.Check.Reasons)
	}
	if got := r.instanceResults(); got[nameA][nText] != "unknown" || got[nameB][nText] != "unknown" || got[nameA][nTool] != "ok" {
		t.Errorf("a front 401 ends the text check's attempts: %v", got)
	}
	if n := kinds(w)["text"]; n != 1 {
		t.Errorf("a front 401: the front took %d text requests, want 1", n)
	}
}

// A reply from an Instance of the deployment's own that was not ready when the run started (it became ready during it; the command reads the Instances again to tell) is
// listed as a later Instance's: not judged (its wrong answer fails nothing), no attribution failure, and it counts toward the check's 6 attempts, as the front's record shows.
func TestCheckALaterInstancesReplyIsListedCountedAndNotJudged(t *testing.T) {
	wrongC := modelchecktest.Backend{Name: instC, UID: uidC, Fault: "text-wrong-answer", Kinds: []string{"text"}}
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover(laterC())}, wrongC, backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitOK || r.Check.Verdict != "pass" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	if len(r.Check.Later) != 1 || r.Check.Later[0].Name != nameC || r.Check.Later[0].UID != uidC {
		t.Errorf("the later Instances are %+v, want C alone", r.Check.Later)
	}
	if len(r.Check.Instances) != 2 {
		t.Errorf("%d Instances judged, want A and B", len(r.Check.Instances))
	}
	if n := kinds(w)["text"]; n != 3 {
		t.Errorf("the front took %d text requests, want 3 (C, A, B)", n)
	}
	// Counted toward the 6: a front that sends every other attempt to C and never reaches B makes 6 text attempts, not more.
	w = spreadCheck(t, modelchecktest.Opts{Instances: handover(laterC())}, backend(instC, uidC, "text"), backend(instA, uidA), backend(instB, uidB, "tool", "stream"))
	code, r = w.spreadJSON()
	if code != exitUnknown || r.instanceResults()[nameB][nText] != "unknown" {
		t.Errorf("C and A alone for the text: exit %d, B's text %s", code, r.instanceResults()[nameB][nText])
	}
	if n := kinds(w)["text"]; n != 6 {
		t.Errorf("the front took %d text requests, want 6", n)
	}
}

// A stream that reaches only a later Instance is UNKNOWN for the run: its 6 attempts all went to C, the stream is not applicable for A and B, and C is listed.
func TestCheckAStreamThatReachesOnlyALaterInstanceIsUnknown(t *testing.T) {
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover(laterC())},
		backend(instA, uidA, "text", "tool"), backend(instB, uidB, "text", "tool"), backend(instC, uidC, "stream"))
	code, r := w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	if got := r.instanceResults(); got[nameA][nStream] != "notApplicable" || got[nameB][nStream] != "notApplicable" {
		t.Errorf("the stream per Instance: %v", got)
	}
	if results(r.Check.Checks)[nStream] != "unknown" || !slices.Contains(r.Check.Reasons, "the run: the throughput stream reached no judged Instance in 6 attempts") {
		t.Errorf("the stream over them: %s, reasons %q", results(r.Check.Checks)[nStream], r.Check.Reasons)
	}
	if len(r.Check.Later) != 1 || r.Check.Later[0].Name != nameC {
		t.Errorf("the later Instances are %+v", r.Check.Later)
	}
	if n := kinds(w)["stream"]; n != 6 {
		t.Errorf("the front took %d streams, want 6", n)
	}
}

// A reply that names another deployment's Instance fails attribution, for the run; and when the Instances cannot be read again to tell whose a reply is, its attribution is
// UNKNOWN, never a pass and never a failure.
func TestCheckAReplyNamingAnotherDeploymentsInstanceFailsAttribution(t *testing.T) {
	otherMD := modelchecktest.Deployment()
	otherMD.Name, otherMD.UID = "other-deployment", types.UID("00000000-0000-4000-8000-0000000000c0")
	x := modelchecktest.Instance(instX, types.UID(uidX), v1alpha1.InstancePending) // not ready at the start, so the pinned name did not reach it then
	x.OwnerReferences[0].Name, x.OwnerReferences[0].UID = otherMD.Name, otherMD.UID
	o := modelchecktest.Opts{Instances: handover(x), Extra: []client.Object{otherMD}}
	w := spreadCheck(t, o, backend(instX, uidX, "text"), backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitFail || results(r.Check.Checks)[nAttribution] != "fail" || !slices.Contains(r.Check.Reasons, "the run: a response lacked its attribution headers") {
		t.Errorf("exit %d, attribution %s, reasons %q", code, results(r.Check.Checks)[nAttribution], r.Check.Reasons)
	}
	if len(r.Check.Later) != 0 {
		t.Errorf("another deployment's Instance is listed as a later one: %+v", r.Check.Later)
	}
	// The second List is the read again; it fails.
	lists := 0
	o.ListErr = func(client.ObjectList) error {
		lists++
		if lists > 1 {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "instances"}, "", nil)
		}
		return nil
	}
	w = spreadCheck(t, o, backend(instX, uidX, "text"), backend(instA, uidA), backend(instB, uidB))
	code, r = w.spreadJSON()
	if code != exitUnknown || results(r.Check.Checks)[nAttribution] != "unknown" {
		t.Errorf("the read again failed: exit %d, attribution %s, reasons %q", code, results(r.Check.Checks)[nAttribution], r.Check.Reasons)
	}
}

// Ready Instances on more than one Provider or deployment ID are UNKNOWN naming them, and no request is sent: one pinned name cannot reach them all. Another deployment's
// ready Instance on the same pinned name stays UNKNOWN with no request, and so does an ID recomputed from the spec that is not the Instances'.
func TestCheckWhatIsDecidedBeforeAnyRequestWithMoreThanOneInstance(t *testing.T) {
	elsewhere := modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	elsewhere.Labels[v1alpha1.LabelProvider] = "another-provider"
	otherID := modelchecktest.NoTool.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	otherMD := modelchecktest.Deployment()
	otherMD.Name, otherMD.UID = "other-deployment", types.UID("00000000-0000-4000-8000-0000000000c0")
	x := modelchecktest.Instance(instX, types.UID(uidX), v1alpha1.InstanceReady)
	x.OwnerReferences[0].Name, x.OwnerReferences[0].UID = otherMD.Name, otherMD.UID
	a := modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady)
	for _, c := range []struct {
		name string
		o    modelchecktest.Opts
		want []string
	}{
		{"two Providers", modelchecktest.Opts{Instances: []*v1alpha1.Instance{a, elsewhere}},
			[]string{"are on more than one Provider or deployment ID", nameA + " on example-provider", nameB + " on another-provider"}},
		{"two deployment IDs", modelchecktest.Opts{Instances: []*v1alpha1.Instance{a, otherID}, Extra: []client.Object{modelchecktest.NoTool.IdentityRecord()}},
			[]string{"are on more than one Provider or deployment ID", "with deployment ID " + modelchecktest.Display, "with deployment ID " + modelchecktest.NoTool.Display()}},
		{"another deployment's ready Instance on the pinned name", modelchecktest.Opts{Instances: handover(x), Extra: []client.Object{otherMD}},
			[]string{"3 ready Instances (" + nameA + ", " + nameB + ", example-ns/" + instX + ") have this Provider and deployment ID"}},
		{"both Instances serve a spec the deployment no longer holds", modelchecktest.Opts{Variant: &modelchecktest.Stale, Instances: []*v1alpha1.Instance{
			modelchecktest.Stale.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), modelchecktest.Stale.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)}},
			[]string{"Instance " + nameA + ": the Instance's deployment ID " + modelchecktest.StaleID, "Instance " + nameB + ": the Instance's deployment ID " + modelchecktest.StaleID}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := spreadCheck(t, c.o, backend(instA, uidA), backend(instB, uidB))
			code, r := w.spreadJSON()
			if code != exitUnknown || r.Check.Verdict != "unknown" {
				t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
			}
			reasons := strings.Join(r.Check.Reasons, "; ")
			for _, s := range c.want {
				if !strings.Contains(reasons, s) {
					t.Errorf("the reasons %q lack %q", reasons, s)
				}
			}
			if n := len(w.rig.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests", n)
			}
			if len(r.Check.Instances) != 0 || r.Check.Instance != nil {
				t.Errorf("a run decided before any request names Instances as judged")
			}
		})
	}
}

// Each check makes at most 6 attempts, whatever answers them: a front that answers every text, tool and image request from A alone, and every stream from a later
// Instance, takes exactly 6 of each (12 images, a pair being one attempt), 30 in all, which is modelcheck.CheckMostRequests, and never more.
func TestCheckMakesAtMostSixAttemptsOfEachCheck(t *testing.T) {
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover(laterC())}, backend(instA, uidA, "text", "tool", "image"), backend(instC, uidC, "stream"))
	code, r := w.spreadJSON("--images")
	if code != exitUnknown {
		t.Fatalf("exit %d, reasons %q", code, r.Check.Reasons)
	}
	want := map[string]int{"text": 6, "tool": 6, "image": 12, "stream": 6}
	if got := kinds(w); !mapsEqual(intsToStrings(got), intsToStrings(want)) {
		t.Errorf("the front took %v, want %v", got, want)
	}
	if n := len(w.rig.Front.Requests()); n != 30 || modelcheck.CheckMostRequests != 30 {
		t.Errorf("the front took %d requests, CheckMostRequests is %d, want 30 of each", n, modelcheck.CheckMostRequests)
	}
}

// The output of a run that judged more than one Instance (HBEP-10, Output): the JSON holds `instances`, each {name, uid, provider, deploymentID, checks, verdict, reasons},
// and `laterInstances`, each {name, uid}; no `instance`; `deploymentID` the one recomputed from the spec; the top-level checks the worst over the Instances and the run.
// The text gives each Instance's lines in turn, then the lines over them all.
func TestCheckTheOutputOfAHandover(t *testing.T) {
	o := modelchecktest.Opts{Instances: handover(laterC())}
	bs := []modelchecktest.Backend{backend(instC, uidC, "text"), backend(instA, uidA), {Name: instB, UID: uidB, Fault: "text-wrong-answer"}}
	w := spreadCheck(t, o, bs...)
	if code := w.run("--json"); code != exitFail {
		t.Fatalf("exit %d\n%s", code, w.out.String())
	}
	var raw struct {
		Check map[string]json.RawMessage `json:"check"`
	}
	if err := json.Unmarshal(w.out.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if _, there := raw.Check["instance"]; there {
		t.Errorf("the JSON names one Instance as the one checked")
	}
	var id string
	_ = json.Unmarshal(raw.Check["deploymentID"], &id)
	if id != modelchecktest.DeployID {
		t.Errorf("deploymentID is %q, want the recomputed %s", id, modelchecktest.DeployID)
	}
	var ins []map[string]json.RawMessage
	if err := json.Unmarshal(raw.Check["instances"], &ins); err != nil || len(ins) != 2 {
		t.Fatalf("instances: %v, %s", err, raw.Check["instances"])
	}
	for _, in := range ins {
		var keys []string
		for k := range in {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if want := []string{"checks", "deploymentID", "name", "provider", "reasons", "uid", "verdict"}; !slices.Equal(keys, want) {
			t.Errorf("an Instance's keys are %q, want %q", keys, want)
		}
		// A's verdict is a pass: its reasons are an empty list, never null and never left out.
		if string(in["name"]) == `"`+nameA+`"` && string(in["reasons"]) != "[]" {
			t.Errorf("A's reasons are %s, want []", in["reasons"])
		}
	}
	var later []map[string]string
	if err := json.Unmarshal(raw.Check["laterInstances"], &later); err != nil || len(later) != 1 || later[0]["name"] != nameC || later[0]["uid"] != uidC || len(later[0]) != 2 {
		t.Errorf("laterInstances: %v, %s", err, raw.Check["laterInstances"])
	}
	var top []checkJSON
	_ = json.Unmarshal(raw.Check["checks"], &top)
	if results(top)[nText] != "fail" || !slices.Contains(top[1].Failures, nameB+": the text check: message.content does not hold the answer 391 as a whole number (the reasoning text does not count)") {
		t.Errorf("the top-level text check: %+v", top[1])
	}

	tw := spreadCheck(t, o, bs...)
	if code := tw.run(); code != exitFail {
		t.Fatalf("text: exit %d", code)
	}
	out := tw.out.String()
	contains(t, "the text output", out,
		"instance "+nameA+" (uid "+uidA+") on provider example-provider, deployment ID "+modelchecktest.DeployID+":\nok            the deployment ID: ",
		"instance "+nameB+" (uid "+uidB+") on provider example-provider, deployment ID "+modelchecktest.DeployID+":\nok            the deployment ID: ",
		"fail          the text check: HTTP 200; finish_reason \"stop\"; the answer 391 as a whole number is in message.content: false\n              - the text check: message.content does not hold",
		"  its verdict: FAIL\n",
		"over the 2 Instances and the run:\n",
		"verdict: FAIL\n",
		"instance: "+nameA+" (uid "+uidA+") on provider example-provider\ninstance: "+nameB+" (uid "+uidB+") on provider example-provider\n",
		"later instance, listed and not judged: "+nameC+" (uid "+uidC+")\n",
		"deployment ID: "+modelchecktest.DeployID+"\n")
	if strings.Index(out, "instance "+nameA) > strings.Index(out, "instance "+nameB) || strings.Index(out, "instance "+nameB) > strings.Index(out, "over the 2 Instances") {
		t.Errorf("the text does not give A's lines, then B's, then the lines over them:\n%s", out)
	}
}

// Decided before any request with more than one Instance, a leg of the deployment ID check that the API settles as failed is still a failure, naming its Instance, and wins
// over the UNKNOWN: A serves a spec the deployment no longer holds (UNKNOWN before any request), and B names an identity record that is not its ID's.
func TestCheckALegThatFailsBeforeAnyRequestWinsWithMoreThanOneInstance(t *testing.T) {
	a := modelchecktest.Stale.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady)
	b := modelchecktest.Stale.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	b.Spec.IdentityRecord = "id-" + modelchecktest.OtherDisplay
	w := spreadCheck(t, modelchecktest.Opts{Variant: &modelchecktest.Stale, Instances: []*v1alpha1.Instance{a, b}}, backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitFail || r.Check.Verdict != "fail" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	if !slices.Contains(r.Check.Reasons, nameB+": the Instance's deployment-ID label or identity record is not its ID's display form") {
		t.Errorf("the reasons %q do not name B's failed leg", r.Check.Reasons)
	}
	if n := len(w.rig.Front.Requests()); n != 0 {
		t.Errorf("the front took %d requests", n)
	}
}

// Each Instance's KV check reads its OWN verification record, by the name its own status holds: B's record says its engine serves a lower context, so B's KV check fails
// and A's, whose record is the fixtures', is ok.
func TestCheckEachInstancesKVCheckReadsItsOwnVerificationRecord(t *testing.T) {
	b := modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	b.Status.VerificationRecord = "ver-" + uidB + "-1"
	recB := modelchecktest.VerificationRecord(32768)
	recB.Name = b.Status.VerificationRecord
	o := modelchecktest.Opts{Instances: []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), b}, Extra: []client.Object{recB}}
	w := spreadCheck(t, o, backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitFail {
		t.Fatalf("exit %d, reasons %q", code, r.Check.Reasons)
	}
	if got := r.instanceResults(); got[nameA][nKV] != "ok" || got[nameB][nKV] != "fail" {
		t.Errorf("the KV checks: A %s, B %s", got[nameA][nKV], got[nameB][nKV])
	}
	if !slices.Contains(r.Check.Reasons, nameB+": the KV check: the engine serves max-model-len 32768, the example asks 262144") {
		t.Errorf("the reasons %q", r.Check.Reasons)
	}
}

// With more than one Instance, a request that gets no HTTP response is UNKNOWN for the run, never a failure, and ends its check's attempts (the rider of 29 Dec 2026):
// each check of replies sends one request, as the front counted them, while each Instance's own objects are still judged (KV ok).
func TestCheckNoAnswerWithMoreThanOneInstanceIsUnknown(t *testing.T) {
	gone := func(name, uid string) modelchecktest.Backend {
		return modelchecktest.Backend{Name: name, UID: uid, Fault: "all-no-response"}
	}
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, gone(instA, uidA), gone(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	for _, c := range r.Check.Checks {
		if len(c.Failures) != 0 {
			t.Errorf("%s fails %q", c.Name, c.Failures)
		}
	}
	top := results(r.Check.Checks)
	if top[nText] != "unknown" || top[nStream] != "unknown" || top[nAttribution] != "unknown" || top[nKV] != "ok" {
		t.Errorf("over them: %v", top)
	}
	if !slices.Contains(r.Check.Reasons, "the run: the text check: the front gave no answer") {
		t.Errorf("the reasons %q", r.Check.Reasons)
	}
	want := map[string]int{"text": 1, "tool": 1, "stream": 1}
	if got := kinds(w); !mapsEqual(intsToStrings(got), intsToStrings(want)) {
		t.Errorf("the front took %v, want %v", got, want)
	}
}

// With ONE ready Instance (the rider of 29 Dec 2026), a reply that names an Instance of the deployment's own that was not ready at the start is a later Instance's: listed,
// not judged, no attribution failure, and counted toward the check's 6 attempts. The first request is today's, with no session header; once the later Instance has
// answered, the deployment has more than one ready Instance, so the check's next attempts, and every later check's, carry fresh x-session-ids, and the front's ring reaches
// the one Instance. The report is the one-Instance report: `instance` names it.
func TestCheckWithOneInstanceALaterInstancesReplyIsListedAndNotJudged(t *testing.T) {
	one := []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), laterC()}
	wrongC := modelchecktest.Backend{Name: instC, UID: uidC, Fault: "text-wrong-answer"}
	w := spreadCheck(t, modelchecktest.Opts{Instances: one}, wrongC, backend(instA, uidA))
	code, r := w.spreadJSON()
	if code != exitOK || r.Check.Verdict != "pass" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	if r.Check.Instance == nil || !strings.Contains(string(*r.Check.Instance), nameA) || len(r.Check.Instances) != 0 {
		t.Errorf("the report of one Instance judged names %v and lists %d Instances", r.Check.Instance, len(r.Check.Instances))
	}
	if len(r.Check.Later) != 1 || r.Check.Later[0].Name != nameC || r.Check.Later[0].UID != uidC {
		t.Errorf("the later Instances are %+v, want C", r.Check.Later)
	}
	if got := results(r.Check.Checks); got[nAttribution] != "ok" || got[nText] != "ok" {
		t.Errorf("the results are %v", got)
	}
	reqs := w.rig.Front.Requests()
	if want := map[string]int{"text": 2, "tool": 2, "stream": 2}; !mapsEqual(intsToStrings(kinds(w)), intsToStrings(want)) {
		t.Fatalf("the front took %v, want %v", kinds(w), want)
	}
	seen := map[string]bool{}
	for i, q := range reqs {
		id := q.Header.Get("X-Session-Id")
		switch {
		case i == 0 && id != "":
			t.Errorf("the first request carried the session id %q, want none (the one-Instance run's own request)", id)
		case i > 0 && (id == "" || seen[id] || !strings.HasPrefix(id, "hpcburst-check-")):
			t.Errorf("request %d carried the session id %q, want a fresh one", i+1, id)
		}
		seen[id] = true
	}
	// Counted toward the 6: a front that sends every text request to C makes 6 text attempts, and A's text check is unknown, not reached.
	w = spreadCheck(t, modelchecktest.Opts{Instances: one}, backend(instC, uidC, "text"), backend(instA, uidA, "tool", "stream"))
	code, r = w.spreadJSON()
	if code != exitUnknown || results(r.Check.Checks)[nText] != "unknown" || !slices.Contains(r.Check.Reasons, "the text check: not reached in 6 attempts") {
		t.Errorf("C alone for the text: exit %d, text %s, reasons %q", code, results(r.Check.Checks)[nText], r.Check.Reasons)
	}
	if n := kinds(w)["text"]; n != 6 {
		t.Errorf("C alone for the text: the front took %d text requests, want 6", n)
	}
}

// `laterInstances` is always in the JSON, an empty list when no later Instance answered, with one Instance judged or more (HBEP-10, Output).
func TestCheckLaterInstancesIsAlwaysPresent(t *testing.T) {
	for _, c := range []struct {
		name string
		w    func() *checkWorld
	}{
		{"one Instance", func() *checkWorld { return newCheckWorld(t, modelchecktest.Opts{}) }},
		{"two Instances", func() *checkWorld {
			return spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), backend(instB, uidB))
		}},
		{"none ready", func() *checkWorld { return newCheckWorld(t, modelchecktest.Opts{Instances: []*v1alpha1.Instance{}}) }},
	} {
		w := c.w()
		w.run("--json")
		var raw struct {
			Check map[string]json.RawMessage `json:"check"`
		}
		if err := json.Unmarshal(w.out.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		if got := string(raw.Check["laterInstances"]); got != "[]" {
			t.Errorf("%s: laterInstances is %q, want []", c.name, got)
		}
	}
}

// Attribution in a run of more than one Instance checks every leg, not only the UID a reply is judged by: a reply with B's UID that names another Instance, another
// Provider or another deployment ID fails B's attribution (and the last, B's deployment ID too), while A's stays ok.
func TestCheckAttributionChecksEveryLegOfAJudgedInstancesReply(t *testing.T) {
	for _, c := range []struct {
		name  string
		b     modelchecktest.Backend
		alsoB string
	}{
		{"another Instance's name", modelchecktest.Backend{Name: "another-instance", UID: uidB}, ""},
		{"another Provider", modelchecktest.Backend{Name: instB, UID: uidB, Provider: "another-provider"}, ""},
		{"another deployment ID", modelchecktest.Backend{Name: instB, UID: uidB, Display: modelchecktest.OtherDisplay}, nIdentity},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA), c.b)
			code, r := w.spreadJSON()
			got := r.instanceResults()
			if code != exitFail || got[nameB][nAttribution] != "fail" || got[nameA][nAttribution] != "ok" {
				t.Errorf("exit %d, B's attribution %s, A's %s", code, got[nameB][nAttribution], got[nameA][nAttribution])
			}
			if c.alsoB != "" && got[nameB][c.alsoB] != "fail" {
				t.Errorf("B's %s is %s, want fail", c.alsoB, got[nameB][c.alsoB])
			}
			if !slices.Contains(r.Check.Reasons, nameB+": a response lacked its attribution headers") {
				t.Errorf("the reasons %q", r.Check.Reasons)
			}
		})
	}
}

// A stream reply the front emitted is judged for the run, as with one Instance: a 503 fails the stream (never UNKNOWN), and the stream's next attempt reaches A, whose
// result it is.
func TestCheckAFrontEmittedStreamFailsTheStream(t *testing.T) {
	front503 := modelchecktest.Backend{Name: instA, UID: uidA, Status: 503, Kinds: []string{"stream"}}
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA, "text", "tool"), backend(instB, uidB, "text", "tool"), front503,
		backend(instA, uidA, "stream"))
	code, r := w.spreadJSON()
	if code != exitFail || results(r.Check.Checks)[nStream] != "fail" {
		t.Fatalf("exit %d, the stream %s, reasons %q", code, results(r.Check.Checks)[nStream], r.Check.Reasons)
	}
	if !slices.Contains(r.Check.Reasons, "the run: the throughput stream did not finish by its completion rule") {
		t.Errorf("the reasons %q", r.Check.Reasons)
	}
	if got := r.instanceResults(); got[nameA][nStream] != "ok" || got[nameB][nStream] != "notApplicable" {
		t.Errorf("the stream per Instance: %v", got)
	}
	if n := kinds(w)["stream"]; n != 2 {
		t.Errorf("the front took %d streams, want 2", n)
	}
}

// Each Instance's ID is recomputed with ITS OWN identity record. Two Instances on one display ID name the same record when well formed, so this can only be seen with an
// Instance whose record name is not its ID's display form: B names a record whose accelerator class (H100) is not the one its ID was computed with, so B's recompute
// differs and the run is decided before any request (UNKNOWN naming B's recompute, B's failed legs winning: FAIL), where A's record would have recomputed equal.
func TestCheckEachInstancesIDIsRecomputedWithItsOwnRecord(t *testing.T) {
	b := modelchecktest.Instance(instB, types.UID(uidB), v1alpha1.InstanceReady)
	b.Spec.IdentityRecord = "id-" + modelchecktest.OtherDisplay
	h100 := modelchecktest.IdentityRecordOf(modelchecktest.OtherDisplay, b.Spec.IdentityRecord, modelchecktest.DeployID,
		strings.Replace(modelchecktest.CanonicalJSON, `"gpu_model":"A100"`, `"gpu_model":"H100"`, 1))
	o := modelchecktest.Opts{Instances: []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), b}, Extra: []client.Object{h100}}
	w := spreadCheck(t, o, backend(instA, uidA), backend(instB, uidB))
	code, r := w.spreadJSON()
	if code != exitFail {
		t.Fatalf("exit %d, reasons %q", code, r.Check.Reasons)
	}
	reasons := strings.Join(r.Check.Reasons, "; ")
	if !strings.Contains(reasons, nameB+": the Instance's deployment-ID label or identity record is not its ID's display form") {
		t.Errorf("the reasons %q lack B's failed leg", reasons)
	}
	// The recompute that differs is B's alone, in the deployment ID check's facts (a FAIL's reasons are its failures).
	if f := factsOf(r.Check.Checks, nIdentity); !strings.Contains(f, "not run: Instance "+nameB+": the Instance's deployment ID "+modelchecktest.DeployID+" is not the ") ||
		strings.Contains(f, "Instance "+nameA+": ") {
		t.Errorf("the deployment ID check's facts %q do not name B's recompute alone", f)
	}
	if n := len(w.rig.Front.Requests()); n != 0 {
		t.Errorf("the front took %d requests: B's recompute did not differ", n)
	}
}

// The image pair is ONE attempt in a run of more than one Instance too: both its requests are sent, then the stop rule applies. A front that refuses the image requests
// (its own 401) takes the red and the blue one, and the check stops there.
func TestCheckTheImagePairIsSentWholeBeforeTheStopRule(t *testing.T) {
	front401 := modelchecktest.Backend{Status: 401, Kinds: []string{"image"}}
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, backend(instA, uidA, "text", "tool", "stream"), backend(instB, uidB, "text", "tool", "stream"), front401)
	code, r := w.spreadJSON("--images")
	if code != exitUnknown {
		t.Fatalf("exit %d, reasons %q", code, r.Check.Reasons)
	}
	if n := kinds(w)["image"]; n != 2 {
		t.Errorf("the front took %d image requests, want the pair's 2", n)
	}
	for _, want := range []string{"the run: the image check, the red image: HTTP status 401, want 200", "the run: the image check, the blue image: HTTP status 401, want 200"} {
		if !slices.Contains(r.Check.Reasons, want) {
			t.Errorf("the reasons %q lack %q", r.Check.Reasons, want)
		}
	}
}

// An Instance's OWN 401 or 403 (Hpcburst-Emitter: instance: it refused the Instance key) is unknown for that Instance and does not end the check: only the front's
// refusal of the client key does. B answers every request 401 itself; the text, the tool call and the stream go on to A, whose checks are judged, and B's stream is
// unknown, not "not applicable": the stream was not judged on B.
func TestCheckAnInstancesOwn401IsUnknownForItAndTheAttemptsGoOn(t *testing.T) {
	refusing := modelchecktest.Backend{Name: instB, UID: uidB, OwnStatus: 401}
	w := spreadCheck(t, modelchecktest.Opts{Instances: handover()}, refusing, backend(instA, uidA))
	code, r := w.spreadJSON()
	if code != exitUnknown || r.Check.Verdict != "unknown" {
		t.Fatalf("exit %d, verdict %s, reasons %q", code, r.Check.Verdict, r.Check.Reasons)
	}
	got := r.instanceResults()
	for _, c := range []string{nText, nTool, nStream} {
		if got[nameA][c] != "ok" || got[nameB][c] != "unknown" {
			t.Errorf("%s: A %s, B %s; want ok and unknown", c, got[nameA][c], got[nameB][c])
		}
	}
	if want := map[string]int{"text": 2, "tool": 2, "stream": 2}; !mapsEqual(intsToStrings(kinds(w)), intsToStrings(want)) {
		t.Errorf("the front took %v, want %v", kinds(w), want)
	}
	for _, c := range r.Check.Checks {
		if len(c.Failures) != 0 {
			t.Errorf("%s fails %q: an Instance's 401 is never a failure", c.Name, c.Failures)
		}
	}
}

// With one Instance judged and a later Instance answering, the TEXT output names the later Instance too, as the JSON does.
func TestCheckTheTextNamesALaterInstanceWithOneJudged(t *testing.T) {
	one := []*v1alpha1.Instance{modelchecktest.Instance(instA, types.UID(uidA), v1alpha1.InstanceReady), laterC()}
	w := spreadCheck(t, modelchecktest.Opts{Instances: one}, backend(instC, uidC), backend(instA, uidA))
	if code := w.run(); code != exitOK {
		t.Fatalf("exit %d\n%s", code, w.out.String())
	}
	contains(t, "the text output", w.out.String(),
		"instance: "+nameA+" (uid "+uidA+") on provider example-provider\nlater instance, listed and not judged: "+nameC+" (uid "+uidC+")\ndeployment ID: "+modelchecktest.DeployID+"\n")
}

// The run's deadline (--timeout; a rider of 29 Dec 2026): past it the checks not yet made are unknown, exit 3, and the output names the deadline, in the text and in the
// JSON; a request in flight at it is cut by it, never judged. Here the front answers the text at once and holds the tool call (until the request is cut, else 30 s and a
// 503): the text check is judged, the tool call is cut at the deadline, and the KV check and the stream after it are not run. The front takes no stream.
func TestCheckTheRunsDeadlineCutsTheChecksPastIt(t *testing.T) {
	for _, asJSON := range []bool{true, false} {
		w := newCheckWorld(t, modelchecktest.Opts{})
		w.rig.Front.Hold = []string{"tool"}
		args := []string{"--timeout", "2s"}
		if asJSON {
			args = append(args, "--json")
		}
		start := time.Now()
		code := w.run(args...)
		if code != exitUnknown {
			t.Fatalf("json %t: exit %d, want 3\n%s\n%s", asJSON, code, w.out.String(), w.errs.String())
		}
		if d := time.Since(start); d > 25*time.Second {
			t.Errorf("json %t: the run took %s, past its 2 s deadline by far", asJSON, d)
		}
		if n := kinds(w)["stream"]; n != 0 {
			t.Errorf("json %t: the front took %d streams after the deadline", asJSON, n)
		}
		const named = "the run's deadline of 2s (--timeout) passed"
		if !asJSON {
			contains(t, "the text output", w.out.String(), "verdict: UNKNOWN\n", "  "+named+", so the checks it cut are unknown\n",
				"ok            the text check: ", "unknown       the tool check: unknown: the tool check: not run: "+named)
			continue
		}
		var r report
		if err := json.Unmarshal(w.out.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		got := r.results()
		if got[nText] != "ok" || got[nTool] != "unknown" || got[nKV] != "unknown" || got[nStream] != "unknown" || r.Check.Verdict != "unknown" {
			t.Errorf("the results are %v, verdict %s", got, r.Check.Verdict)
		}
		for _, want := range []string{named + ", so the checks it cut are unknown", "the tool check: not run: " + named, "the KV check: not run: " + named,
			"the throughput stream: not run: " + named} {
			if !slices.Contains(r.Check.Reasons, want) {
				t.Errorf("the reasons %q lack %q", r.Check.Reasons, want)
			}
		}
	}
}

// --timeout must be a positive duration: anything else is a usage error, before anything is read.
func TestCheckTimeoutMustBePositive(t *testing.T) {
	for _, v := range []string{"0s", "-1m", "soon"} {
		w := newCheckWorld(t, modelchecktest.Opts{})
		if code := w.run("--timeout", v); code != exitUsage || len(w.rig.Reads()) != 0 {
			t.Errorf("--timeout %s: exit %d after %d reads, want 2 before any", v, code, len(w.rig.Reads()))
		}
	}
}
