package alpha

// The attach-mode world (internal/modelcheck's attach.go) over a fake API and a front of its own: RunModelAttach, the real sequencer, against a controller-runtime FAKE
// client seeded with a ModelDeployment, a ready Instance and its verification record, and an httptest front that answers as the dry engine does (a real tool
// call, a colour by the pixels, a usage chunk), with the dry faults of the model rows. What the run did to the API is read from the SAME fake client before and
// after, and from the calls its Reader saw; what it did to the front is read from the requests the front took.
//
// Every expected message here is typed by hand, in the words of the checks. Nothing in this file reads the environment: the world is built from an
// AttachConfig, so no test here is a live test.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// The names of the fixtures are internal/modelchecktest's, typed there by hand (the deployment ID is a golden an independent implementation computed). The commits the
// dry runs name are typed here.
const (
	attachDryServiceCommit = "0123abc"
	attachDryCheckCommit   = "89abcdef0123"
)

// attachDryIDs are the commits of a dry run.
var attachDryIDs = modelcheck.AttachIDs{ServiceCommit: attachDryServiceCommit, CheckCommit: attachDryCheckCommit}

// attachDry is one dry run's rig: the fake API and what it saw, the front (internal/modelchecktest's), and the world made over them.
type attachDry struct {
	t *testing.T
	*modelchecktest.Rig
	world modelcheck.AttachWorld
}

// newAttachDry makes a rig and the attach-mode world over it. The deployment holds its own chat template, so the recompute of its ID reads no Hub.
func newAttachDry(t *testing.T, o modelchecktest.Opts) *attachDry {
	t.Helper()
	rig := modelchecktest.NewRig(t, o)
	w, err := modelcheck.NewAttachFromReader(modelcheck.AttachConfig{Front: rig.FrontURL, Key: modelchecktest.Key,
		Deployment: modelchecktest.Namespace + "/" + modelchecktest.DeploymentName, Logf: t.Logf}, rig.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &attachDry{t: t, Rig: rig, world: w}
}

// run runs RunModelAttach over the rig's world and judges it, as the live test does.
func (d *attachDry) run(images bool) (o ModelServeObs, failures []string, err error) {
	d.t.Helper()
	row := SanoModelAttachRow(images)
	o, err = RunModelAttach(context.Background(), d.world, modelcheck.Settings{Images: images, Logf: d.t.Logf}, attachDryIDs)
	if err != nil {
		return o, nil, err
	}
	return o, VerifyModelAttach(row, o), nil
}

// The words of the identity check's legs, typed by hand: the rows' two (the ID's display form in the label and the record's name, and the record's own labels)
// and the two an attach-mode run adds for the replies' deployment-ID header.
const (
	wantIdentityLabel  = "the Instance's deployment-ID label or identity record is not its ID's display form"
	wantIdentityRecord = "the identity record the Instance names is missing or not for its deployment ID"
	wantReplyOtherID   = "a reply's Hpcburst-Deployment-Id header names another deployment ID than the Instance's"
	wantReplyNoID      = "a reply's Hpcburst-Deployment-Id header is missing or is not a deployment ID's display form"
	// What a request that got no HTTP response, or was answered 401 or 403, leaves unknown (HBEP-10, Operator checks): the checks that read its reply. The attach row
	// is the live row of a service, and counts an unknown as a failure, so these are among its failures.
	wantIdentityUnjudged    = "a request got no HTTP response, or was answered 401 or 403, so the deployment ID its reply names is unknown"
	wantAttributionUnjudged = "a request got no HTTP response, or was answered 401 or 403, so its attribution is unknown"
	wantStreamNoAnswer      = "the throughput stream: the front gave no answer"
)

// The failed checks the dry cases end with, typed by hand: the words of the checks, and the ones the rows' own cases type.
type attachCase struct {
	fault  string
	images bool
	want   []string
}

func attachCases() []attachCase {
	return []attachCase{
		{"", false, nil},
		{"", true, nil},
		// The same checks as the rows': a tool call that never came, a wrong answer, a reply that is no answer.
		{"tool-http-only", false, []string{wantToolStop, wantToolNoCalls}},
		{"text-wrong-answer", false, []string{wantAnswerMissing}},
		{"text-503", false, []string{"the text check: HTTP status 503, want 200", wantFpUnknown}},
		{"text-no-answer", false, []string{"the text check: the front gave no answer", wantFpUnknown, wantIdentityUnjudged, wantAttributionUnjudged}},
		// The KV check and the verification record.
		{"kv-below-max-model-len", false, []string{"the KV check: status.kvCacheTokens is 100000, below the example's max-model-len of 262144"}},
		{"kv-unset", false, []string{wantKVUnset}},
		{"record-max-model-len-low", false, []string{"the KV check: the engine serves max-model-len 32768, the example asks 262144"}},
		{"record-unread", false, []string{wantRecordUnread}},
		// The throughput stream, read from the stream itself.
		{"stream-cut", false, []string{wantStreamCut, "the throughput stream's usage counts 0 completion tokens, want exactly 1024"}},
		{"stream-short", false, []string{"the throughput stream's usage counts 1000 completion tokens, want exactly 1024"}},
		{"stream-incomplete", false, []string{"the throughput stream did not finish by its completion rule"}},
		// Attribution of every reply to the Instance the run read; and the Instance seen ready.
		{"unattributed", false, []string{wantUnattributed}},
		{"not-ready", false, []string{"the Instance was not seen ready"}},
		// The image check is made only with the flag: with it the wrong colour fails, without it the front is never asked.
		{"image-wrong-colour", true, []string{"the image check, the red image: the answer does not name red", "the image check, the red image: the answer names blue as well"}},
		{"image-wrong-colour", false, nil},
		{"redirect", false, []string{"the text check: HTTP status 307, want 200", wantFpUnknown, "the tool check: HTTP status 307, want 200", "the throughput stream's usage counts 0 completion tokens, want exactly 1024", "the throughput stream did not finish by its completion rule", wantUnattributed, wantReplyNoID}},
		// A reply is attributed only if it names THE deployment attached to, on its Provider, and the Instance read, and was emitted by that Instance: another
		// deployment's, another Provider's, the front's, a Provider's, another Instance's (by UID or by name) each fails attribution, and a reply with no or a
		// malformed deployment ID, or another's, fails the identity check as well.
		{"reply-other-deployment", false, []string{wantUnattributed, wantReplyOtherID}},
		{"reply-other-provider", false, []string{wantUnattributed}},
		{"reply-from-front", false, []string{wantUnattributed}},
		{"reply-provider-emitter", false, []string{wantUnattributed}},
		{"reply-other-instance", false, []string{wantUnattributed}},
		{"reply-other-instance-name", false, []string{wantUnattributed}},
		{"reply-no-deployment-id", false, []string{wantUnattributed, wantReplyNoID}},
		{"reply-malformed-deployment-id", false, []string{wantUnattributed, wantReplyNoID}},
		// The identity check's legs the API shows: the Instance's label, the identity record's ID and kind, the record's name, the record there at all.
		{"label-disagrees", false, []string{wantIdentityLabel}},
		{"record-id-differs", false, []string{wantIdentityRecord}},
		{"record-kind-wrong", false, []string{wantIdentityRecord}},
		{"identity-record-missing", false, []string{wantIdentityRecord}},
		{"record-name-differs", false, []string{wantIdentityLabel, wantIdentityRecord}},
		// A request that got no HTTP response, or was answered 401 or 403, is not judged: the checks that read its reply are unknown (here, failures of a row that made
		// the deployment itself), and the checks that read the other replies still judge them. A reply that came and was cut is judged.
		{"all-401", false, []string{"the text check: HTTP status 401, want 200", wantFpUnknown, "the tool check: HTTP status 401, want 200", wantStreamNoAnswer, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"all-403", false, []string{"the text check: HTTP status 403, want 200", wantFpUnknown, "the tool check: HTTP status 403, want 200", wantStreamNoAnswer, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"all-no-response", false, []string{"the text check: the front gave no answer", wantFpUnknown, "the tool check: the front gave no answer", wantStreamNoAnswer, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"text-401", false, []string{"the text check: HTTP status 401, want 200", wantFpUnknown, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"tool-403", false, []string{"the tool check: HTTP status 403, want 200", wantIdentityUnjudged, wantAttributionUnjudged}},
		{"stream-401", false, []string{wantStreamNoAnswer, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"stream-no-response", false, []string{wantStreamNoAnswer, wantIdentityUnjudged, wantAttributionUnjudged}},
		{"image-401", true, []string{"the image check, the red image: HTTP status 401, want 200", "the image check, the blue image: HTTP status 401, want 200", wantIdentityUnjudged, wantAttributionUnjudged}},
		{"text-body-cut", false, []string{"the text check: the reply is not a chat completion with a choice", wantFpUnknown}},
		{"tool-body-cut", false, []string{"the tool check: the reply is not a chat completion with a choice"}},
	}
}

// Every attach case ends with exactly the failures typed for it, over the real flow and the same checks as the rows': no more, which would be a check that
// fails what it should not, and no fewer, which is a check that is not there. After each, the API holds what it held, byte for byte, and the front was asked
// by POST and to /v1/chat/completions alone.
func TestAnAttachRunFailsExactlyTheChecksOfItsFault(t *testing.T) {
	for _, c := range attachCases() {
		label := c.fault
		if label == "" {
			label = "healthy"
		}
		if c.images {
			label += "-with-images"
		}
		t.Run(label, func(t *testing.T) {
			d := newAttachDry(t, modelchecktest.Opts{Fault: c.fault})
			before := d.Snapshot()
			o, got, err := d.run(c.images)
			if err != nil {
				t.Fatalf("the run broke: %v", err)
			}
			want := slices.Clone(c.want)
			got = slices.Clone(got)
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("fault %q: failed checks\n  %q\nwant exactly\n  %q", c.fault, got, want)
			}
			if o.Attach == nil || o.Attach.Target != modelchecktest.Namespace+"/"+modelchecktest.DeploymentName || o.Attach.Model != modelchecktest.Model {
				t.Errorf("the observation does not name what it attached to: %+v", o.Attach)
			}
			// The API: the same client's objects, byte for byte; no write call; and only the reads the service's account may make.
			if after := d.Snapshot(); !bytes.Equal(before, after) {
				t.Errorf("the fake API's objects changed over the run:\nbefore %s\nafter  %s", before, after)
			}
			if len(d.Writes()) != 0 {
				t.Errorf("the run wrote to the API: %v", d.Writes())
			}
			// The front: POST to /v1/chat/completions, with the client key as the bearer, and nothing else.
			reqs := d.Front.Requests()
			asked := 3 // the text, the tool call and the stream
			if c.images {
				asked += 2
			}
			if len(reqs) != asked {
				t.Errorf("the front took %d requests, want %d", len(reqs), asked)
			}
			for _, r := range reqs {
				if r.Method != http.MethodPost || r.Path != "/v1/chat/completions" || r.Auth != "Bearer "+modelchecktest.Key {
					t.Errorf("the front took %s %s with the wrong or no key, which no attach-mode run sends", r.Method, r.Path)
				}
				// Every request names the deployment pinned to its Provider and ID, as HBEP-3's pinned form has it, typed by hand: never the plain model name.
				var named struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal([]byte(r.Body), &named); err != nil || named.Model != modelchecktest.Pinned {
					t.Errorf("a request asked for the model %q, want %q", named.Model, modelchecktest.Pinned)
				}
			}
			// The image requests are the ones whose body holds an image.
			images := 0
			for _, r := range reqs {
				if strings.Contains(r.Body, "image_url") {
					images++
				}
			}
			if wantImages := map[bool]int{false: 0, true: 2}[c.images]; images != wantImages {
				t.Errorf("the front took %d image requests, want %d", images, wantImages)
			}
		})
	}
}

// The API reads of a healthy run are exactly the three kinds the service's account may read, in the order of the flow: the ModelDeployment, the Instances of
// the namespace (one list, no selector: the pinned name reaches the Instances of every deployment of the model), and, from the Instance and its verification
// record, the Instance three times and the record once. The deployment holds its own chat template, so the recompute of its ID reads no Hub. Nothing else is read, and no Reader call is a write.
func TestAnAttachRunReadsOnlyTheKindsItMayRead(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	if _, got, err := d.run(false); err != nil || len(got) != 0 {
		t.Fatalf("the healthy run: failures %q, err %v", got, err)
	}
	want := []string{
		"Get ModelDeployment",
		"List InstanceList in example-ns by ",
		"Get ControllerRevision",                 // the identity record, in Start
		"Get Instance", "Get ControllerRevision", // Record
		"Get Instance", // KVCacheTokens
		"Get Instance", // InstanceThroughput
	}
	if !slices.Equal(d.Reads(), want) {
		t.Errorf("the API calls were\n  %q\nwant exactly\n  %q", d.Reads(), want)
	}
	if len(d.Writes()) != 0 {
		t.Errorf("writes: %v", d.Writes())
	}
}

// The rig's controls: a write through the Reader's own client IS refused and written down, a snapshot DOES change when an object does, and the front DOES
// write down a request of another kind. Without them the checks above would pass on a rig that sees nothing.
func TestTheAttachRigsControlsSeeWhatTheyAreMeantTo(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	// A write through the interceptor's client is seen and refused. The world holds a Reader, so the control takes the client the world was given.
	ic := d.Reader
	in := modelchecktest.Instance("example-deployment-zzzzz", "00000000-0000-4000-8000-0000000000ff", v1alpha1.InstanceReady)
	before := d.Snapshot()
	if err := ic.Create(context.Background(), in); err == nil || len(d.Writes()) != 1 || d.Writes()[0] != "Create" {
		t.Errorf("a Create through the Reader's client: err %v, writes %v, want it refused and written down", err, d.Writes())
	}
	if err := ic.Delete(context.Background(), modelchecktest.Deployment()); err == nil || !slices.Equal(d.Writes(), []string{"Create", "Delete"}) {
		t.Errorf("a Delete through the Reader's client: err %v, writes %v", err, d.Writes())
	}
	if !bytes.Equal(before, d.Snapshot()) {
		t.Errorf("a refused write changed the API")
	}
	// An update made behind the interceptor's back changes the snapshot.
	cur := &v1alpha1.Instance{}
	if err := d.Base.Get(context.Background(), client.ObjectKey{Namespace: modelchecktest.Namespace, Name: "example-deployment-aaaaa"}, cur); err != nil {
		t.Fatal(err)
	}
	cur.Labels["touched"] = "yes"
	if err := d.Base.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before, d.Snapshot()) {
		t.Errorf("the snapshot did not change when an Instance did, so it proves nothing")
	}
	// A create and a delete of the same object leave the snapshot as it was, which is why the calls are read as well as the objects: the control above
	// shows the calls are written down.
	// The front writes down a request of another kind.
	resp, err := http.Get(d.FrontURL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if r := d.Front.Requests(); len(r) != 1 || r[0].Method != http.MethodGet || r[0].Path != "/healthz" {
		t.Errorf("the front did not write down a GET of another path: %+v", r)
	}
}

// A deployment whose flags do not turn on auto tool choice has no tool check: the request is not sent and the post says it is not applicable, where a row's post
// always had the check; and one with no max-model-len flag is held to the engine's own context, which the post says. Each is a deployment of its own golden ID.
func TestAnAttachRunOfADeploymentWithoutToolFlagsOrWithoutAMaxModelLenFlag(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{Variant: &modelchecktest.NoTool})
	o, failures, err := d.run(false)
	if err != nil || len(failures) != 0 {
		t.Fatalf("a deployment with no tool flags: failures %q, err %v", failures, err)
	}
	for _, r := range d.Front.Requests() {
		if strings.Contains(r.Body, `"tools"`) {
			t.Errorf("a tool request was sent to a deployment whose flags do not turn on auto tool choice")
		}
	}
	if n := len(d.Front.Requests()); n != 2 {
		t.Errorf("the front took %d requests, want the text and the stream", n)
	}
	post := modelAttachPost(SanoModelAttachRow(false), o, failures)
	if want := "- the tool check: not applicable; the deployment's flags do not turn on auto tool choice (enable-auto-tool-choice true with a tool-call-parser), so no tool request was sent\n"; !strings.Contains(post, want) {
		t.Errorf("the post lacks %q:\n%s", want, post)
	}
	if !strings.Contains(post, "- attribution: ok; 2 of 2 responses carried it\n") {
		t.Errorf("attribution counts the replies that were sent:\n%s", post)
	}
	// No flag: the KV cache is held to the record's maxModelLen, and the post says the flag is absent.
	d = newAttachDry(t, modelchecktest.Opts{Variant: &modelchecktest.NoLen})
	o, failures, err = d.run(false)
	if err != nil || len(failures) != 0 {
		t.Fatalf("a deployment with no max-model-len flag: failures %q, err %v", failures, err)
	}
	post = modelAttachPost(SanoModelAttachRow(false), o, failures)
	if want := "the deployment's max-model-len flag: absent, so the engine's own context, the verification record's maxModelLen, is the bound; the verification record's maxModelLen: 262144;"; !strings.Contains(post, want) {
		t.Errorf("the post lacks %q:\n%s", want, post)
	}
	d = newAttachDry(t, modelchecktest.Opts{Variant: &modelchecktest.NoLen, Fault: "kv-below-max-model-len"})
	if _, failures, err = d.run(false); err != nil || !slices.Equal(failures, []string{"the KV check: status.kvCacheTokens is 100000, below the verification record's maxModelLen of 262144 (the deployment has no max-model-len flag)"}) {
		t.Errorf("a KV cache below the engine's context, with no flag: failures %q, err %v", failures, err)
	}
}

// A redirect is not followed: the front's answer is the 307 itself, and the server it points at takes nothing (it fails the test on any request), so the key
// goes to no other host.
func TestAnAttachRunFollowsNoRedirect(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{Fault: "redirect"})
	rep := d.world.Chat(context.Background(), modelcheck.TextBody("m"))
	if rep.Status != http.StatusTemporaryRedirect || rep.NoAnswer {
		t.Errorf("the reply is %+v, want the 307 itself", rep)
	}
	if r := d.Front.Requests(); len(r) != 1 {
		t.Errorf("the front took %d requests, want 1", len(r))
	}
}

// A deployment with no ready Instance, or with two, ends the run before any request: the refusal is an error with its words, the front is never asked, and
// the API is as it was.
func TestAnAttachRunRefusesADeploymentWithoutExactlyOneReadyInstance(t *testing.T) {
	ready := func(name string, uid types.UID) *v1alpha1.Instance {
		return modelchecktest.Instance(name, uid, v1alpha1.InstanceReady)
	}
	pending := func(name string, uid types.UID) *v1alpha1.Instance {
		return modelchecktest.Instance(name, uid, v1alpha1.InstancePending)
	}
	foreign := ready("example-deployment-foreign", "00000000-0000-4000-8000-0000000000f1")
	foreign.OwnerReferences[0].UID = "00000000-0000-4000-8000-0000000000f2" // an earlier deployment of the same name owned it
	foreign.Labels[v1alpha1.LabelProvider] = "another-provider"             // on another Provider, so the pinned name does not reach it
	unowned := ready("example-deployment-unowned", "00000000-0000-4000-8000-0000000000f3")
	unowned.OwnerReferences = nil
	unowned.Labels[v1alpha1.LabelProvider] = "another-provider"
	cases := []struct {
		name string
		o    modelchecktest.Opts
		want string // a substring of the error
	}{
		{"no Instance at all", modelchecktest.Opts{Instances: []*v1alpha1.Instance{}}, "attach refused: the deployment has no ready Instance (0 of its own, none ready), so no request was sent"},
		{"one pending", modelchecktest.Opts{Instances: []*v1alpha1.Instance{pending("example-deployment-p", "00000000-0000-4000-8000-0000000000c1")}},
			"attach refused: the deployment has no ready Instance (1 of its own, none ready), so no request was sent"},
		{"two ready", modelchecktest.Opts{Instances: []*v1alpha1.Instance{ready("example-deployment-r1", "00000000-0000-4000-8000-0000000000c2"), ready("example-deployment-r2", "00000000-0000-4000-8000-0000000000c3")}},
			"attach refused: the deployment has 2 ready Instances (example-ns/example-deployment-r1, example-ns/example-deployment-r2), and the pinned name reaches them all, so the status the run reads and the replies it counts cannot be tied to one: no request was sent"},
		{"a ready Instance an earlier deployment of the name owned, and one nobody owns", modelchecktest.Opts{Instances: []*v1alpha1.Instance{foreign, unowned}},
			"attach refused: the deployment has no ready Instance (0 of its own, none ready), so no request was sent"},
		{"no deployment", modelchecktest.Opts{NoDeployment: true}, "attach refused: the deployment could not be read"},
		{"an Instance with a malformed deployment ID", modelchecktest.Opts{Fault: "malformed-id"}, "attach refused: the Instance carries no full deployment ID, so no request could be pinned to it and none was sent"},
		{"an Instance with no Provider label", modelchecktest.Opts{Fault: "no-provider-label"}, "attach refused: the Instance carries no Provider label of a shape a request can be pinned to, so no request was sent"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := newAttachDry(t, c.o)
			before := d.Snapshot()
			_, _, err := d.run(false)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the run's error is %v, want it to hold %q", err, c.want)
			}
			if n := len(d.Front.Requests()); n != 0 {
				t.Errorf("the front took %d requests of a refused run", n)
			}
			if !bytes.Equal(before, d.Snapshot()) || len(d.Writes()) != 0 {
				t.Errorf("a refused run changed the API: writes %v", d.Writes())
			}
		})
	}
	// Two ready Instances where one of them is another deployment's, or an earlier one's, on another Provider: the pinned name does not reach them, they are not
	// counted, and the run goes on. (On the same Provider and ID they are reached, and the run is refused: internal/modelcheck's world tests.)
	d := newAttachDry(t, modelchecktest.Opts{Instances: []*v1alpha1.Instance{modelchecktest.Instance(modelchecktest.InstanceName, modelchecktest.InstanceUID, v1alpha1.InstanceReady), foreign, unowned}})
	if _, got, err := d.run(false); err != nil || len(got) != 0 {
		t.Errorf("one owned ready Instance beside two that are not the deployment's: failures %q, err %v", got, err)
	}
}

// An attach-mode run judges the model checks and the Instance seen ready, and none of what a row's own job leaves in the cluster: the same observation, whose
// deployment shape and tags a row would fail, passes here. The identity check is not read in an attach-mode run, which is no failure, and a row's own run
// still fails on it, with the words it always had.
func TestAnAttachRunHasNoCheckOfAJobOfItsOwnAndTheRowsStillHaveTheIdentityCheck(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	o, got, err := d.run(false)
	if err != nil || len(got) != 0 {
		t.Fatalf("the healthy run: failures %q, err %v", got, err)
	}
	row := SanoModelAttachRow(false)
	own := SanoModelNanbeigeRow() // a model row's own shape: the standalone attach row has none, so it could not fail them
	if len(deploymentChecks(own, o.Deployment)) == 0 || len(tagCountChecks(own, o.Tags, "the row makes exactly one Allocation")) == 0 {
		t.Fatalf("the observation would pass a row's own-job checks, so their absence from the attach verdict shows nothing: deployment %+v, tags %v", o.Deployment, o.Tags)
	}
	// Both directions of the identity check.
	var identity modelcheck.Check
	for _, c := range modelChecks(row, o) {
		if c.Name == "the deployment ID under its tag" {
			identity = c
		}
	}
	if identity.NotRead != modelcheck.IdentityNotRead || len(identity.Problems()) != 0 {
		t.Errorf("an attach-mode run's identity check: %+v, want its API legs made and passing, and the job's name and the tag not read", identity)
	}
	// The rows' own identity code is the same code: its full check fails what an attach-mode run cannot read (the job's name under the tag), with the words it
	// always had, and on an identity never read it fails as it always did.
	rowObs := o
	rowObs.Attach = nil
	if got := identityChecks(rowObs.Identity); !slices.Equal(got, []string{"the Instance's job does not run under the tag HBEP-3 computes for its Allocation"}) {
		t.Errorf("the rows' identity check over what an attach-mode run read fails %q, want the job's name under the tag alone, which the run cannot read", got)
	}
	if got := modelcheck.IdentityIDChecks(rowObs.Identity.core()); len(got) != 0 {
		t.Errorf("the ID legs of the identity check fail the healthy Instance's identity: %q", got)
	}
	rowObs.Identity = IdentityObs{}
	var rowIdentity []string
	for _, c := range modelChecks(row, rowObs) {
		if c.Name == "the deployment ID under its tag" {
			rowIdentity = c.Problems()
		}
	}
	if !slices.Equal(rowIdentity, []string{"the Instance's deployment ID under its tag was not read"}) {
		t.Errorf("a row's own run with its identity unread fails %q, want the words it always had", rowIdentity)
	}
	// A run that is no attach-mode run is not judged as one.
	if got := VerifyModelAttach(row, rowObs); !slices.Equal(got, []string{"the run is not an attach-mode run, so it is not judged as one"}) {
		t.Errorf("an observation with no attach is judged as %q", got)
	}
}

var attachRateRE = regexp.MustCompile(`tokens/s from the client's first byte to the stream's end, as this run read it \(information, no threshold\)`)

// What the post says. Its first lines name the run for what it is, the deployment, the model, the engine and the two commits; each of the three things an
// attach-mode run does not read says so in words; and no text the model wrote, no URL and no key is in it.
func TestAnAttachRunsPostSaysWhatItIsAndWhatItDidNotRead(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	o, failures, err := d.run(true)
	if err != nil || len(failures) != 0 {
		t.Fatalf("the healthy run: failures %q, err %v", failures, err)
	}
	post := modelAttachPost(SanoModelAttachRow(true), o, failures)
	lines := strings.Split(post, "\n")
	wantHead := []string{
		"alpha-sano-model-attach: PASS (posts to #735); an attach-mode run against a live deployment",
		"- the deployment checked: example-ns/example-deployment; the model: example-org/example-model-mini; every request named the deployment pinned to its Provider and ID; the run has no job of its own, and nothing was created, changed or deleted",
		"- the service runs from commit 0123abc; this check ran from commit 89abcdef0123",
		"- the engine the deployment pins (spec.source.served.engine): vllm 0.35.0, image digest " + dryModelDigest + "; the verification record's engineVersion: 0.35.0",
	}
	if len(lines) < len(wantHead) || !slices.Equal(lines[:len(wantHead)], wantHead) {
		t.Errorf("the post opens\n%s\nwant it to open\n%s", strings.Join(lines[:min(len(lines), len(wantHead))], "\n"), strings.Join(wantHead, "\n"))
	}
	for _, want := range []string{
		"- the deployment ID under its tag: ok; the Instance's deployment ID, its label, its identity record and the deployment ID of 5 replies agree: true; the deployment ID recomputed from the deployment's current serving spec equals the Instance's: true; not read (attach mode): the job's name in the cluster's queue and the Allocation's tag, which need the cluster\n",
		"- the text check: ok; HTTP 200; finish_reason \"stop\"; the answer 391 as a whole number is in message.content: true\n",
		"- the tool check: ok; HTTP 200; finish_reason \"tool_calls\"; 1 tool call(s); a get_weather call with a city: true; raw tool-call markup in message.content: false\n",
		"- the image check: ok; the red image: HTTP 200, names red: true, names blue: false; the blue image: HTTP 200, names blue: true, names red: false\n",
		"- the fingerprint check: ok; the text reply's system_fingerprint: fp-dry-0001; the verification record's: fp-dry-0001\n",
		"- the KV check: ok; status.kvCacheTokens: 266240; the deployment's max-model-len flag: 262144; the verification record's maxModelLen: 262144; the engine's logged \"GPU KV cache size\" (information): not read (attach mode)\n",
		"; the Instance's status.throughput: 21ms per output token and 310ms to the first token at 8 sessions\n",
		"- attribution: ok; 5 of 5 responses carried it\n",
		"- the staging the agent logged and the checkpoint's rehash (information, not checks): not read (attach mode)\n",
	} {
		if !strings.Contains(post, want) {
			t.Errorf("the post lacks\n  %q\nin\n%s", want, post)
		}
	}
	if !attachRateRE.MatchString(post) || !strings.Contains(post, "- the throughput stream: ok; 1024 completion tokens of the 1024 asked, cut: false; ") {
		t.Errorf("the post's throughput line is not the client-side one:\n%s", post)
	}
	// Nothing the model wrote, and nothing private, reaches it.
	for _, banned := range []string{"thinking, and thinking", "It is probably fine", "17 times 20", "Krakow", "the pixels are one colour", d.FrontURL, modelchecktest.Key, "127.0.0.1", "logged KV size"} {
		if strings.Contains(post, banned) {
			t.Errorf("the post carries %q", banned)
		}
	}
	// It does not say it read what it did not: no row's wording of those readings is in it.
	for _, banned := range []string{"the staging the agent logged, from its own log (information, not a check)", "not read tokens", "from the front's usage record", "the example"} {
		if strings.Contains(post, banned) {
			t.Errorf("the post carries the rows' wording %q", banned)
		}
	}
	// A failing run opens with its verdict and the failed checks, and the lines that say what it is follow at once.
	d = newAttachDry(t, modelchecktest.Opts{Fault: "tool-http-only"})
	o, failures, err = d.run(false)
	if err != nil || len(failures) == 0 {
		t.Fatalf("the failing run: failures %q, err %v", failures, err)
	}
	fl := strings.Split(modelAttachPost(SanoModelAttachRow(false), o, failures), "\n")
	if !strings.HasPrefix(fl[0], "alpha-sano-model-attach: FAIL (posts to #735); an attach-mode run against a live deployment") || !strings.HasPrefix(fl[1], "- failed checks: ") ||
		!strings.HasPrefix(fl[2], "- the deployment checked: example-ns/example-deployment;") {
		t.Errorf("a failing post opens\n%s", strings.Join(fl[:3], "\n"))
	}
}

// A value that does not have the shape a post may carry is posted as such, in words: a model name or a commit of another shape, or a deployment that is not
// DNS-1123, never the text itself.
func TestAnAttachRunsPostCarriesNoValueOfAnotherShape(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	o, _, err := d.run(false)
	if err != nil {
		t.Fatal(err)
	}
	o.Attach = &modelcheck.AttachObs{Target: "Not A Target", Model: "a model; rm -rf /", ServiceCommit: "not-hex", CheckCommit: "XYZ"}
	post := modelAttachPost(SanoModelAttachRow(false), o, nil)
	for _, banned := range []string{"Not A Target", "rm -rf", "not-hex", "XYZ"} {
		if strings.Contains(post, banned) {
			t.Errorf("the post carries %q, a value that does not have the shape a post may carry", banned)
		}
	}
	if !strings.Contains(post, "the deployment checked: (present, of a shape that is not posted); the model: (present, of a shape that is not posted);") {
		t.Errorf("the values of another shape are not posted as such:\n%s", post)
	}
}

// The commits are checked before anything is read or sent, and the settings of the world before it is made. Each refusal names the part and never the value.
func TestAnAttachRunRefusesWhatItCannotNameBeforeItReadsAnything(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	for _, ids := range []modelcheck.AttachIDs{{ServiceCommit: "", CheckCommit: "89abcdef0123"}, {ServiceCommit: "ABCDEF0", CheckCommit: "89abcdef0123"}, {ServiceCommit: "0123abc", CheckCommit: "89abcd"},
		{ServiceCommit: "0123abc", CheckCommit: strings.Repeat("a", 41)}} {
		_, err := RunModelAttach(context.Background(), d.world, modelcheck.Settings{}, ids)
		if err == nil || !strings.HasPrefix(err.Error(), "attach refused: the ") || !strings.Contains(err.Error(), "commit") {
			t.Errorf("ids %+v: err %v, want a refusal that names the commit", ids, err)
		}
	}
	if len(d.Reads()) != 0 || len(d.Front.Requests()) != 0 {
		t.Errorf("a refused run read %v and sent %d requests", d.Reads(), len(d.Front.Requests()))
	}
}

// An attach-mode run is saved as a record and a text to post, both private, and never as a job tag: it has no job, so the script has nothing of it to cancel.
func TestAnAttachRunIsSavedPrivatelyAndWritesNoJobTag(t *testing.T) {
	for _, fault := range []string{"", "tool-http-only"} {
		d := newAttachDry(t, modelchecktest.Opts{Fault: fault})
		o, _, err := d.run(false)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(t.TempDir(), "out")
		rec, err := NewRecorder(dir)
		if err != nil {
			t.Fatal(err)
		}
		row := SanoModelAttachRow(false)
		failures, err := SaveModelAttach(rec, row, o)
		if err != nil {
			t.Fatal(err)
		}
		verdict := map[bool]string{false: "pass", true: "fail"}[fault != ""]
		if (len(failures) > 0) != (fault != "") {
			t.Errorf("fault %q: failures %q", fault, failures)
		}
		entries, _ := os.ReadDir(dir)
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
			if fi, _ := e.Info(); fi.Mode().Perm() != 0o600 {
				t.Errorf("%s is mode %o, want 600", e.Name(), fi.Mode().Perm())
			}
		}
		slices.Sort(names)
		if !slices.Equal(names, []string{PostsFile, RecordFile}) {
			t.Errorf("the record directory holds %v, want the record and the text to post alone (no %s)", names, TagsFile)
		}
		post, _ := os.ReadFile(filepath.Join(dir, PostsFile))
		if string(post) != modelAttachPost(row, o, failures) {
			t.Errorf("the saved text is not the post of the run")
		}
		var saved struct {
			Row, Mode, Verdict string
			Observation        struct {
				Attach modelcheck.AttachObs
			}
		}
		raw, _ := os.ReadFile(filepath.Join(dir, RecordFile))
		if err := json.Unmarshal(raw, &saved); err != nil {
			t.Fatal(err)
		}
		if saved.Row != SanoModelAttachName || saved.Mode != "attach" || saved.Verdict != verdict || saved.Observation.Attach.Target != modelchecktest.Namespace+"/"+modelchecktest.DeploymentName {
			t.Errorf("the saved record is %+v", saved)
		}
	}
}

// The first version of the world asked for the plain model name. A front routes a plain name by its own policy, and here that is a managed overflow that answers
// as well as the engine does, under another deployment's ID and with no Instance: the bodies are healthy, and only the attribution and the identity check can
// tell. This mutant world, which changes the name Start returns, is caught by both, and the front is seen to have been asked for the plain name.
type plainNameWorld struct{ modelcheck.AttachWorld }

func (p plainNameWorld) Start(ctx context.Context) (modelcheck.Started, error) {
	st, err := p.AttachWorld.Start(ctx)
	st.Model = modelchecktest.Model
	return st, err
}

func TestARunThatAsksForThePlainModelNameFails(t *testing.T) {
	d := newAttachDry(t, modelchecktest.Opts{})
	o, err := RunModelAttach(context.Background(), plainNameWorld{d.world}, modelcheck.Settings{Logf: t.Logf}, attachDryIDs)
	if err != nil {
		t.Fatal(err)
	}
	got := VerifyModelAttach(SanoModelAttachRow(false), o)
	slices.Sort(got)
	if want := []string{wantReplyOtherID, wantUnattributed}; !slices.Equal(got, want) {
		t.Errorf("a run that asks for the plain model name fails %q, want exactly %q", got, want)
	}
	for _, r := range d.Front.Requests() {
		var named struct {
			Model string `json:"model"`
		}
		if err := json.Unmarshal([]byte(r.Body), &named); err != nil || named.Model != modelchecktest.Model {
			t.Errorf("the mutant asked for %q, want the plain name %q", named.Model, modelchecktest.Model)
		}
	}
}

// The other rows' rule of attribution (Attributed) was blind to some of these replies: it takes a reply a Provider or the front emitted, and a deployment's of
// any ID. Each is a reply of the dry front under the fault of its name, read back as the world kept it: the new rule refuses it, and the old one, where it
// takes it, is the reason for the new rule. A mutant world that counts with the old rule passes what it should fail.
type oldRuleWorld struct {
	modelcheck.AttachWorld
	front *modelchecktest.Front
}

// Attribution counts with the old rule the replies the front answered, as the world keeps them: the headers the front finished for each.
func (p oldRuleWorld) Attribution() (int, int) {
	uids := map[string]bool{string(modelchecktest.InstanceUID): true}
	n, a := 0, 0
	for _, h := range p.front.ResponseHeaders() {
		n++
		if Attributed(h, uids) {
			a++
		}
	}
	return n, a
}

func TestTheOldRuleOfAttributionWasBlindToTheseReplies(t *testing.T) {
	for _, c := range []struct {
		fault    string
		oldBlind bool // the old rule takes the reply
	}{
		{"reply-other-deployment", true}, {"reply-other-provider", true}, {"reply-from-front", true}, {"reply-provider-emitter", true},
		{"reply-other-instance", false}, {"reply-other-instance-name", true},
	} {
		t.Run(c.fault, func(t *testing.T) {
			d := newAttachDry(t, modelchecktest.Opts{Fault: c.fault})
			o, err := RunModelAttach(context.Background(), oldRuleWorld{d.world, d.Front}, modelcheck.Settings{Logf: t.Logf}, attachDryIDs)
			if err != nil {
				t.Fatal(err)
			}
			failed := slices.Contains(VerifyModelAttach(SanoModelAttachRow(false), o), wantUnattributed)
			if failed == c.oldBlind {
				t.Errorf("under the old rule the run fails attribution: %t, want %t", failed, !c.oldBlind)
			}
			// And the world's own rule fails every one of them.
			d = newAttachDry(t, modelchecktest.Opts{Fault: c.fault})
			_, got, err := d.run(false)
			if err != nil || !slices.Contains(got, wantUnattributed) {
				t.Errorf("the world's rule: failures %q, err %v, want %q among them", got, err, wantUnattributed)
			}
		})
	}
}
