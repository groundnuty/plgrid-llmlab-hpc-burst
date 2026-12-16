package alpha

// The attach-mode world (sanomodel_attach.go) over a fake API and a front of its own: RunModelAttach, the real sequencer, against a controller-runtime FAKE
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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

const (
	attachDryNS     = "example-ns"
	attachDryName   = "example-deployment"
	attachDryModel  = "example-org/example-model-mini"
	attachDryKey    = "example-client-key-0001"
	attachDryMaxLen = 262144
	attachDryUID    = types.UID("00000000-0000-4000-8000-0000000000a1")
	attachDryMDUID  = types.UID("00000000-0000-4000-8000-0000000000b1")
	attachDryRecord = "ver-00000000-0000-4000-8000-0000000000a1-1"
	// The Provider the Instance runs on, its deployment ID (64 hex, display 0123456789ab) and the name every request must ask for: the model pinned to the
	// Provider and the ID (HBEP-3, Pinned names), typed by hand.
	attachDryProvider  = "example-provider"
	attachDryDeployID  = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	attachDryDisplay   = "0123456789ab"
	attachDryPinned    = "example-org/example-model-mini@example-provider/0123456789ab"
	attachDryIdentity  = "id-0123456789ab"
	attachDryInstance1 = "example-deployment-aaaaa"
	// The deployment ID of another deployment, as a managed overflow's or another deployment's replies name it.
	attachDryOtherID = "ffffffffffff"
	// The two commits the dry runs name, typed by hand.
	attachDryServiceCommit = "0123abc"
	attachDryCheckCommit   = "89abcdef0123"
)

// attachDryIDs are the commits of a dry run.
var attachDryIDs = ModelAttachIDs{ServiceCommit: attachDryServiceCommit, CheckCommit: attachDryCheckCommit}

// attachSeen is one request the dry front took.
type attachSeen struct {
	method, path, auth string
	body               string
}

// attachDryFront is the front of the dry run: it answers a chat completion as the dry engine of the model rows does, and writes down every request it took,
// whatever it was, so that a request of another kind or to another path is seen.
type attachDryFront struct {
	t      *testing.T
	fault  string
	engine *dryModel
	uid    types.UID
	// other is a second server a redirect points at: it must take nothing.
	other string

	mu   sync.Mutex
	seen []attachSeen
	n    int
}

func (f *attachDryFront) requests() []attachSeen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

func (f *attachDryFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.seen = append(f.seen, attachSeen{r.Method, r.URL.Path, r.Header.Get("Authorization"), string(b)})
	f.n++
	n := f.n
	f.mu.Unlock()
	if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	if f.fault == "redirect" {
		http.Redirect(w, r, f.other+"/v1/chat/completions", http.StatusTemporaryRedirect)
		return
	}
	h := w.Header()
	h.Set("Hpcburst-Request-Id", fmt.Sprintf("req-%d", n))
	h.Set("Hpcburst-Emitter", "instance")
	h.Set("Hpcburst-Provider", attachDryProvider)
	h.Set("Hpcburst-Deployment-Id", attachDryDisplay)
	h.Set("Hpcburst-Instance", attachDryNS+"/"+attachDryInstance1)
	h.Set("Hpcburst-Instance-Uid", string(f.uid))
	switch f.fault {
	case "unattributed":
		if n == 1 {
			h.Del("Hpcburst-Instance-Uid")
		}
	case "reply-other-deployment":
		h.Set("Hpcburst-Deployment-Id", attachDryOtherID)
	case "reply-other-provider":
		h.Set("Hpcburst-Provider", "other-provider")
	case "reply-from-front":
		h.Set("Hpcburst-Emitter", "front")
	case "reply-provider-emitter":
		// What a managed Provider's reply holds: the old rule takes it as attributed, whatever it names.
		h.Set("Hpcburst-Emitter", "provider")
		h.Del("Hpcburst-Instance")
		h.Del("Hpcburst-Instance-Uid")
	case "reply-other-instance":
		h.Set("Hpcburst-Instance-Uid", "00000000-0000-4000-8000-0000000000e9")
	case "reply-other-instance-name":
		h.Set("Hpcburst-Instance", attachDryNS+"/another-instance")
	case "reply-no-deployment-id":
		h.Del("Hpcburst-Deployment-Id")
	case "reply-malformed-deployment-id":
		h.Set("Hpcburst-Deployment-Id", "xyz")
	}
	var req struct {
		Model     string `json:"model"`
		MaxTokens int    `json:"max_tokens"`
		MinTokens int    `json:"min_tokens"`
		IgnoreEOS bool   `json:"ignore_eos"`
		Stream    bool   `json:"stream"`
		Options   struct {
			Usage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if err := json.Unmarshal(b, &req); err != nil {
		f.t.Errorf("the run sent a body that is not JSON: %v", err)
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	switch req.Model {
	case attachDryPinned:
	case attachDryModel:
		// The plain model name: the front routes it by its own policy, here to a managed overflow that answers as well as the engine does, under a deployment
		// ID that is not the attached one's, and with no Instance. A run that sends the plain name gets healthy bodies and the wrong deployment's headers.
		h.Set("Hpcburst-Emitter", "provider")
		h.Set("Hpcburst-Provider", "managed-overflow")
		h.Set("Hpcburst-Deployment-Id", attachDryOtherID)
		h.Del("Hpcburst-Instance")
		h.Del("Hpcburst-Instance-Uid")
	default:
		h.Set("Hpcburst-Emitter", "front")
		h.Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":{"code":"unknown_model"}}`)
		return
	}
	if req.Stream {
		f.stream(w, req.MinTokens == ModelStreamTokens && req.MaxTokens == ModelStreamTokens && req.IgnoreEOS && req.Options.Usage)
		return
	}
	rep := f.engine.Chat(r.Context(), string(b))
	if rep.NoAnswer {
		panic(http.ErrAbortHandler) // the connection ends with no reply
	}
	h.Set("Content-Type", "application/json")
	w.WriteHeader(rep.Status)
	_, _ = io.WriteString(w, rep.Body)
}

// stream writes the throughput stream as an engine behind the front would: a few token chunks, a finish, the usage chunk and [DONE]. The engine stops at the
// end of its text unless the request fixes the length (min_tokens and max_tokens together, with ignore_eos and the usage option).
func (f *attachDryFront) stream(w http.ResponseWriter, fixed bool) {
	tokens := 37
	if fixed {
		tokens = ModelStreamTokens
	}
	if f.fault == "stream-short" {
		tokens = 1000
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	send := func(s string) {
		_, _ = io.WriteString(w, "data: "+s+"\n\n")
		if fl != nil {
			fl.Flush()
		}
	}
	send(`{"choices":[{"index":0,"delta":{"role":"assistant"}}]}`)
	for i := 0; i < 3; i++ {
		send(`{"choices":[{"index":0,"delta":{"content":"tok"}}]}`)
	}
	if f.fault == "stream-cut" {
		send(`{"error":{"code":"stream_cut"}}`)
		return // no usage chunk and no [DONE]: the stream is cut
	}
	if f.fault != "stream-incomplete" {
		send(`{"choices":[{"index":0,"delta":{},"finish_reason":"length"}]}`)
	}
	send(fmt.Sprintf(`{"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":%d,"total_tokens":%d}}`, tokens, tokens+20))
	send("[DONE]")
}

// attachDry is one dry run's rig: the fake API and what it saw, the front, and the world.
type attachDry struct {
	t     *testing.T
	base  client.WithWatch // the fake client itself: the objects are read from it, before and after
	ic    client.WithWatch // the fake behind the interceptor that writes every call down: what the world is given as its Reader
	front *attachDryFront
	srv   *httptest.Server
	other *httptest.Server
	world *attachWorld

	mu     sync.Mutex
	reads  []string // "Get ModelDeployment", "List InstanceList in <ns> by <selector>", ...
	writes []string
}

func (d *attachDry) read(s string) {
	d.mu.Lock()
	d.reads = append(d.reads, s)
	d.mu.Unlock()
}

func (d *attachDry) write(s string) {
	d.mu.Lock()
	d.writes = append(d.writes, s)
	d.mu.Unlock()
}

// attachDryOpts say how a rig differs from the healthy one: the fault, and the Instances the API holds.
type attachDryOpts struct {
	fault string
	// instances replaces the healthy ready Instance, when set.
	instances []*v1alpha1.Instance
	// noDeployment leaves the ModelDeployment out of the API.
	noDeployment bool
}

func attachDryScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s, err := attachScheme()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// attachDryDeployment is the ModelDeployment the service holds, as a model row's example has it: a vLLM engine pinned by version and digest, and a
// max-model-len flag.
func attachDryDeployment() *v1alpha1.ModelDeployment {
	return &v1alpha1.ModelDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: attachDryName, Namespace: attachDryNS, UID: attachDryMDUID},
		Spec: v1alpha1.ModelDeploymentSpec{Model: attachDryModel, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{
			Engine: v1alpha1.EngineSpec{Name: "vllm", Version: "0.35.0", ImageDigest: dryModelDigest},
			Flags:  []v1alpha1.EngineFlag{{Name: "max-model-len", Value: fmt.Sprint(attachDryMaxLen)}},
		}}},
	}
}

// attachDryInstance is an Instance of the deployment: owned by it as the controller owns one, labelled as it labels one, ready, with the status the run
// reads.
func attachDryInstance(name string, uid types.UID, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: attachDryNS, UID: uid,
			Labels: map[string]string{v1alpha1.LabelModelDeployment: attachDryName, v1alpha1.LabelProvider: attachDryProvider, v1alpha1.LabelDeploymentID: attachDryDisplay},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "ModelDeployment", Name: attachDryName, UID: attachDryMDUID,
				Controller: kptr.To(true)}},
		},
		Spec: v1alpha1.InstanceSpec{DeploymentID: attachDryDeployID, IdentityRecord: attachDryIdentity},
		Status: v1alpha1.InstanceStatus{
			Phase: phase, ReadyTime: &metav1.Time{Time: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)},
			KVCacheTokens:      kptr.To(int64(attachDryMaxLen + 4096)),
			VerificationRecord: attachDryRecord,
			Throughput:         &v1alpha1.Throughput{TimePerOutputToken: "21ms", TimeToFirstToken: "310ms", TargetSessions: 8},
		},
	}
}

// attachDryIdentityRecord is the identity record the Instance names: a ControllerRevision labelled with the deployment ID's display form and as an identity
// record, as the controller writes one.
func attachDryIdentityRecord() *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: attachDryIdentity, Namespace: attachDryNS,
		Labels: map[string]string{v1alpha1.LabelDeploymentID: attachDryDisplay, v1alpha1.LabelRecord: v1alpha1.RecordIdentity}},
		Data: runtime.RawExtension{Raw: []byte(`{"canonical":{"files":[]}}`)}, Revision: 1}
}

func attachDryRevision(maxLen int64) *appsv1.ControllerRevision {
	data := fmt.Sprintf(`{"fingerprint":"fp-dry-0001","engineVersion":"0.35.0","maxModelLen":%d}`, maxLen)
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: attachDryRecord, Namespace: attachDryNS}, Data: runtime.RawExtension{Raw: []byte(data)}, Revision: 1}
}

// newAttachDry makes a rig. The API faults are the dry faults of the model rows' own names: kv-unset, kv-below-max-model-len, record-unread,
// record-max-model-len-low and not-ready.
func newAttachDry(t *testing.T, o attachDryOpts) *attachDry {
	t.Helper()
	d := &attachDry{t: t}
	in := attachDryInstance(attachDryInstance1, attachDryUID, v1alpha1.InstanceReady)
	rec := attachDryRevision(attachDryMaxLen)
	idrec := attachDryIdentityRecord()
	switch o.fault {
	case "label-disagrees":
		in.Labels[v1alpha1.LabelDeploymentID] = attachDryOtherID
	case "record-id-differs":
		idrec.Labels[v1alpha1.LabelDeploymentID] = attachDryOtherID
	case "record-kind-wrong":
		idrec.Labels[v1alpha1.LabelRecord] = v1alpha1.RecordVerification
	case "identity-record-missing":
		idrec = nil
	case "record-name-differs":
		in.Spec.IdentityRecord = "id-" + attachDryOtherID
	case "malformed-id":
		in.Spec.DeploymentID = "not-a-deployment-id"
	case "no-provider-label":
		delete(in.Labels, v1alpha1.LabelProvider)
	case "kv-unset":
		in.Status.KVCacheTokens = nil
	case "kv-below-max-model-len":
		in.Status.KVCacheTokens = kptr.To(int64(100000))
	case "record-unread":
		in.Status.VerificationRecord = ""
	case "record-max-model-len-low":
		rec = attachDryRevision(32768)
	case "not-ready":
		in.Status.ReadyTime = nil
	}
	objs := []client.Object{rec}
	if idrec != nil {
		objs = append(objs, idrec)
	}
	if !o.noDeployment {
		objs = append(objs, attachDryDeployment())
	}
	if o.instances != nil {
		for _, x := range o.instances {
			objs = append(objs, x.DeepCopy()) // the fake stamps what it is given: each rig takes its own copy
		}
	} else {
		objs = append(objs, in)
	}
	d.base = fake.NewClientBuilder().WithScheme(attachDryScheme(t)).WithObjects(objs...).Build()

	// The Reader the world gets is the fake behind an interceptor that writes down every read and every write, and refuses a write: a world that wrote would
	// fail here, and the write is seen by the list below too.
	refuse := func(what string) error {
		d.write(what)
		return errors.New("a write was refused by the dry run's API: " + what)
	}
	d.ic = interceptor.NewClient(d.base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			d.read(fmt.Sprintf("Get %s", attachKind(obj)))
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			var lo client.ListOptions
			lo.ApplyOptions(opts)
			sel := ""
			if lo.LabelSelector != nil {
				sel = lo.LabelSelector.String()
			}
			d.read(fmt.Sprintf("List %s in %s by %s", attachKind(list), lo.Namespace, sel))
			return c.List(ctx, list, opts...)
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return refuse("Create")
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return refuse("Update")
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return refuse("Patch")
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return refuse("Delete")
		},
		DeleteAllOf: func(context.Context, client.WithWatch, client.Object, ...client.DeleteAllOfOption) error {
			return refuse("DeleteAllOf")
		},
		SubResource: func(c client.WithWatch, sub string) client.SubResourceClient {
			d.write("SubResource " + sub)
			return c.SubResource(sub)
		},
	})

	d.other = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a request reached the server a redirect pointed at: %s %s", r.Method, r.URL.Path)
	}))
	t.Cleanup(d.other.Close)
	d.front = &attachDryFront{t: t, fault: o.fault, uid: attachDryUID, other: d.other.URL,
		engine: &dryModel{d: &drySteps{t: t, cfg: Config{DryFault: o.fault}}, maxed: attachDryMaxLen}}
	d.srv = httptest.NewServer(d.front)
	t.Cleanup(d.srv.Close)

	w, err := newModelAttach(AttachConfig{Front: d.srv.URL, Key: attachDryKey, Deployment: attachDryNS + "/" + attachDryName, Logf: t.Logf}, d.ic)
	if err != nil {
		t.Fatal(err)
	}
	d.world = w
	return d
}

// attachKind is the kind of an object or a list, by its Go type.
func attachKind(o any) string { return reflect.TypeOf(o).Elem().Name() }

// snapshot is every object of the kinds the rig holds, as the fake client itself has them (never through the interceptor): their JSON, resourceVersions
// included, so an update, a create or a delete of any of them is a different snapshot. Allocations are listed too, which the run never reads, so that one
// it made would show.
func (d *attachDry) snapshot() []byte {
	d.t.Helper()
	ctx := context.Background()
	var out bytes.Buffer
	for _, l := range []client.ObjectList{&v1alpha1.ModelDeploymentList{}, &v1alpha1.InstanceList{}, &v1alpha1.AllocationList{}, &v1alpha1.ProviderList{}, &appsv1.ControllerRevisionList{}} {
		if err := d.base.List(ctx, l); err != nil {
			d.t.Fatal(err)
		}
		b, err := json.Marshal(l)
		if err != nil {
			d.t.Fatal(err)
		}
		out.Write(b)
		out.WriteByte('\n')
	}
	return out.Bytes()
}

// run runs RunModelAttach over the rig's world and judges it, as the live test does.
func (d *attachDry) run(images bool) (o ModelServeObs, failures []string, err error) {
	d.t.Helper()
	row := SanoModelAttachRow(images)
	o, err = RunModelAttach(context.Background(), d.world, ModelSettings{Images: images, Logf: d.t.Logf}, attachDryIDs)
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
		{"text-no-answer", false, []string{"the text check: the front gave no answer", wantFpUnknown}},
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
			d := newAttachDry(t, attachDryOpts{fault: c.fault})
			before := d.snapshot()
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
			if o.Attach == nil || o.Attach.Target != attachDryNS+"/"+attachDryName || o.Attach.Model != attachDryModel {
				t.Errorf("the observation does not name what it attached to: %+v", o.Attach)
			}
			// The API: the same client's objects, byte for byte; no write call; and only the reads the service's account may make.
			if after := d.snapshot(); !bytes.Equal(before, after) {
				t.Errorf("the fake API's objects changed over the run:\nbefore %s\nafter  %s", before, after)
			}
			if len(d.writes) != 0 {
				t.Errorf("the run wrote to the API: %v", d.writes)
			}
			// The front: POST to /v1/chat/completions, with the client key as the bearer, and nothing else.
			reqs := d.front.requests()
			asked := 3 // the text, the tool call and the stream
			if c.images {
				asked += 2
			}
			if len(reqs) != asked {
				t.Errorf("the front took %d requests, want %d", len(reqs), asked)
			}
			for _, r := range reqs {
				if r.method != http.MethodPost || r.path != "/v1/chat/completions" || r.auth != "Bearer "+attachDryKey {
					t.Errorf("the front took %s %s with the wrong or no key, which no attach-mode run sends", r.method, r.path)
				}
				// Every request names the deployment pinned to its Provider and ID, as HBEP-3's pinned form has it, typed by hand: never the plain model name.
				var named struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal([]byte(r.body), &named); err != nil || named.Model != attachDryPinned {
					t.Errorf("a request asked for the model %q, want %q", named.Model, attachDryPinned)
				}
			}
			// The image requests are the ones whose body holds an image.
			images := 0
			for _, r := range reqs {
				if strings.Contains(r.body, "image_url") {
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
// the deployment by the controller's label in its namespace, and, from the Instance and its verification record, the Instance three times and the record
// once. Nothing else is read, and no Reader call is a write.
func TestAnAttachRunReadsOnlyTheKindsItMayRead(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{})
	if _, got, err := d.run(false); err != nil || len(got) != 0 {
		t.Fatalf("the healthy run: failures %q, err %v", got, err)
	}
	want := []string{
		"Get ModelDeployment",
		"List InstanceList in example-ns by hpcburst.groundnuty.github.io/model-deployment=example-deployment",
		"Get ControllerRevision",                 // the identity record, in Start
		"Get Instance", "Get ControllerRevision", // Record
		"Get Instance", // KVCacheTokens
		"Get Instance", // InstanceThroughput
	}
	if !slices.Equal(d.reads, want) {
		t.Errorf("the API calls were\n  %q\nwant exactly\n  %q", d.reads, want)
	}
	if len(d.writes) != 0 {
		t.Errorf("writes: %v", d.writes)
	}
}

// The rig's controls: a write through the Reader's own client IS refused and written down, a snapshot DOES change when an object does, and the front DOES
// write down a request of another kind. Without them the checks above would pass on a rig that sees nothing.
func TestTheAttachRigsControlsSeeWhatTheyAreMeantTo(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{})
	// A write through the interceptor's client is seen and refused. The world holds a Reader, so the control takes the client the world was given.
	ic := d.ic
	in := attachDryInstance("example-deployment-zzzzz", "00000000-0000-4000-8000-0000000000ff", v1alpha1.InstanceReady)
	before := d.snapshot()
	if err := ic.Create(context.Background(), in); err == nil || len(d.writes) != 1 || d.writes[0] != "Create" {
		t.Errorf("a Create through the Reader's client: err %v, writes %v, want it refused and written down", err, d.writes)
	}
	if err := ic.Delete(context.Background(), attachDryDeployment()); err == nil || !slices.Equal(d.writes, []string{"Create", "Delete"}) {
		t.Errorf("a Delete through the Reader's client: err %v, writes %v", err, d.writes)
	}
	if !bytes.Equal(before, d.snapshot()) {
		t.Errorf("a refused write changed the API")
	}
	// An update made behind the interceptor's back changes the snapshot.
	cur := &v1alpha1.Instance{}
	if err := d.base.Get(context.Background(), client.ObjectKey{Namespace: attachDryNS, Name: "example-deployment-aaaaa"}, cur); err != nil {
		t.Fatal(err)
	}
	cur.Labels["touched"] = "yes"
	if err := d.base.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before, d.snapshot()) {
		t.Errorf("the snapshot did not change when an Instance did, so it proves nothing")
	}
	// A create and a delete of the same object leave the snapshot as it was, which is why the calls are read as well as the objects: the control above
	// shows the calls are written down.
	// The front writes down a request of another kind.
	resp, err := http.Get(d.srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if r := d.front.requests(); len(r) != 1 || r[0].method != http.MethodGet || r[0].path != "/healthz" {
		t.Errorf("the front did not write down a GET of another path: %+v", r)
	}
}

// A redirect is not followed: the front's answer is the 307 itself, and the server it points at takes nothing (it fails the test on any request), so the key
// goes to no other host.
func TestAnAttachRunFollowsNoRedirect(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{fault: "redirect"})
	rep := d.world.Chat(context.Background(), TextBody("m"))
	if rep.Status != http.StatusTemporaryRedirect || rep.NoAnswer {
		t.Errorf("the reply is %+v, want the 307 itself", rep)
	}
	if r := d.front.requests(); len(r) != 1 {
		t.Errorf("the front took %d requests, want 1", len(r))
	}
}

// A deployment with no ready Instance, or with two, ends the run before any request: the refusal is an error with its words, the front is never asked, and
// the API is as it was.
func TestAnAttachRunRefusesADeploymentWithoutExactlyOneReadyInstance(t *testing.T) {
	ready := func(name string, uid types.UID) *v1alpha1.Instance {
		return attachDryInstance(name, uid, v1alpha1.InstanceReady)
	}
	pending := func(name string, uid types.UID) *v1alpha1.Instance {
		return attachDryInstance(name, uid, v1alpha1.InstancePending)
	}
	foreign := ready("example-deployment-foreign", "00000000-0000-4000-8000-0000000000f1")
	foreign.OwnerReferences[0].UID = "00000000-0000-4000-8000-0000000000f2" // an earlier deployment of the same name owned it
	unowned := ready("example-deployment-unowned", "00000000-0000-4000-8000-0000000000f3")
	unowned.OwnerReferences = nil
	cases := []struct {
		name string
		o    attachDryOpts
		want string // a substring of the error
	}{
		{"no Instance at all", attachDryOpts{instances: []*v1alpha1.Instance{}}, "attach refused: the deployment has no ready Instance (0 of its own, none ready), so no request was sent"},
		{"one pending", attachDryOpts{instances: []*v1alpha1.Instance{pending("example-deployment-p", "00000000-0000-4000-8000-0000000000c1")}},
			"attach refused: the deployment has no ready Instance (1 of its own, none ready), so no request was sent"},
		{"two ready", attachDryOpts{instances: []*v1alpha1.Instance{ready("example-deployment-r1", "00000000-0000-4000-8000-0000000000c2"), ready("example-deployment-r2", "00000000-0000-4000-8000-0000000000c3")}},
			"attach refused: the deployment has 2 ready Instances, and this run ties the status it reads and the replies it counts to one, so no request was sent"},
		{"a ready Instance an earlier deployment of the name owned, and one nobody owns", attachDryOpts{instances: []*v1alpha1.Instance{foreign, unowned}},
			"attach refused: the deployment has no ready Instance (0 of its own, none ready), so no request was sent"},
		{"no deployment", attachDryOpts{noDeployment: true}, "attach refused: the deployment could not be read"},
		{"an Instance with a malformed deployment ID", attachDryOpts{fault: "malformed-id"}, "attach refused: the Instance carries no full deployment ID, so no request could be pinned to it and none was sent"},
		{"an Instance with no Provider label", attachDryOpts{fault: "no-provider-label"}, "attach refused: the Instance carries no Provider label of a shape a request can be pinned to, so no request was sent"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := newAttachDry(t, c.o)
			before := d.snapshot()
			_, _, err := d.run(false)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the run's error is %v, want it to hold %q", err, c.want)
			}
			if n := len(d.front.requests()); n != 0 {
				t.Errorf("the front took %d requests of a refused run", n)
			}
			if !bytes.Equal(before, d.snapshot()) || len(d.writes) != 0 {
				t.Errorf("a refused run changed the API: writes %v", d.writes)
			}
		})
	}
	// Two ready Instances where one of them is another deployment's, or an earlier one's: the foreign one is not counted, and the run goes on.
	d := newAttachDry(t, attachDryOpts{instances: []*v1alpha1.Instance{attachDryInstance(attachDryInstance1, attachDryUID, v1alpha1.InstanceReady), foreign, unowned}})
	if _, got, err := d.run(false); err != nil || len(got) != 0 {
		t.Errorf("one owned ready Instance beside two that are not the deployment's: failures %q, err %v", got, err)
	}
}

// An attach-mode run judges the model checks and the Instance seen ready, and none of what a row's own job leaves in the cluster: the same observation, whose
// deployment shape and tags a row would fail, passes here. The identity check is not read in an attach-mode run, which is no failure, and a row's own run
// still fails on it, with the words it always had.
func TestAnAttachRunHasNoCheckOfAJobOfItsOwnAndTheRowsStillHaveTheIdentityCheck(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{})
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
	var identity modelCheck
	for _, c := range modelChecks(row, o) {
		if c.Name == "the deployment ID under its tag" {
			identity = c
		}
	}
	if identity.NotRead != attachIdentityWhy || len(identity.Failures) != 0 {
		t.Errorf("an attach-mode run's identity check: %+v, want its API legs made and passing, and the job's name and the tag not read", identity)
	}
	// The rows' own identity code is the same code: its full check fails what an attach-mode run cannot read (the job's name under the tag), with the words it
	// always had, and on an identity never read it fails as it always did.
	rowObs := o
	rowObs.Attach = nil
	if got := identityChecks(rowObs.Identity); !slices.Equal(got, []string{"the Instance's job does not run under the tag HBEP-3 computes for its Allocation"}) {
		t.Errorf("the rows' identity check over what an attach-mode run read fails %q, want the job's name under the tag alone, which the run cannot read", got)
	}
	if got := identityIDChecks(rowObs.Identity); len(got) != 0 {
		t.Errorf("the ID legs of the identity check fail the healthy Instance's identity: %q", got)
	}
	rowObs.Identity = IdentityObs{}
	var rowIdentity []string
	for _, c := range modelChecks(row, rowObs) {
		if c.Name == "the deployment ID under its tag" {
			rowIdentity = c.Failures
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
	d := newAttachDry(t, attachDryOpts{})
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
		"- the deployment ID under its tag: ok; the Instance's deployment ID, its label, its identity record and the deployment ID of 5 replies agree: true; not read (attach mode): the job's name in the cluster's queue and the Allocation's tag, which need the cluster\n",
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
	for _, banned := range []string{"thinking, and thinking", "It is probably fine", "17 times 20", "Krakow", "the pixels are one colour", d.srv.URL, attachDryKey, "127.0.0.1", "logged KV size"} {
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
	d = newAttachDry(t, attachDryOpts{fault: "tool-http-only"})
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
	d := newAttachDry(t, attachDryOpts{})
	o, _, err := d.run(false)
	if err != nil {
		t.Fatal(err)
	}
	o.Attach = &ModelAttachObs{Target: "Not A Target", Model: "a model; rm -rf /", ServiceCommit: "not-hex", CheckCommit: "XYZ"}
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
	d := newAttachDry(t, attachDryOpts{})
	for _, ids := range []ModelAttachIDs{{ServiceCommit: "", CheckCommit: "89abcdef0123"}, {ServiceCommit: "ABCDEF0", CheckCommit: "89abcdef0123"}, {ServiceCommit: "0123abc", CheckCommit: "89abcd"},
		{ServiceCommit: "0123abc", CheckCommit: strings.Repeat("a", 41)}} {
		_, err := RunModelAttach(context.Background(), d.world, ModelSettings{}, ids)
		if err == nil || !strings.HasPrefix(err.Error(), "attach refused: the ") || !strings.Contains(err.Error(), "commit") {
			t.Errorf("ids %+v: err %v, want a refusal that names the commit", ids, err)
		}
	}
	if len(d.reads) != 0 || len(d.front.requests()) != 0 {
		t.Errorf("a refused run read %v and sent %d requests", d.reads, len(d.front.requests()))
	}

	rd := d.world.reader
	good := AttachConfig{Front: "https://front.example:8443", Key: "example-key-9f3", Deployment: "ns/name"}
	with := func(f func(c *AttachConfig)) AttachConfig { c := good; f(&c); return c }
	for _, c := range []struct {
		name string
		cfg  AttachConfig
		want string
	}{
		{"a deployment with no slash", with(func(c *AttachConfig) { c.Deployment = "examplename" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a deployment with an upper case name", with(func(c *AttachConfig) { c.Deployment = "ns/Name" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a deployment with three parts", with(func(c *AttachConfig) { c.Deployment = "a/b/c" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a front with no scheme", with(func(c *AttachConfig) { c.Front = "front.example:8443" }), "the front's URL is neither http nor https"},
		{"a front that is ftp", with(func(c *AttachConfig) { c.Front = "ftp://front.example:21" }), "the front's URL is neither http nor https"},
		{"a front with credentials", with(func(c *AttachConfig) { c.Front = "https://user:pw@front.example:8443" }), "the front's URL holds credentials"},
		{"a front with a path", with(func(c *AttachConfig) { c.Front = "https://front.example:8443/v1" }), "the front's URL holds more than a scheme, a host and a port"},
		{"a front with a query", with(func(c *AttachConfig) { c.Front = "https://front.example:8443/?a=b" }), "the front's URL holds more than a scheme, a host and a port"},
		{"a front with a port out of range", with(func(c *AttachConfig) { c.Front = "https://front.example:70000" }), "the front's URL has a port that is not 1 to 65535"},
		{"a front with no host", with(func(c *AttachConfig) { c.Front = "https://:8443" }), "the front's URL has no host"},
		{"an empty key", with(func(c *AttachConfig) { c.Key = "" }), "the front's client key is empty or holds a character a header cannot"},
		{"a key with a newline", with(func(c *AttachConfig) { c.Key = "k\nX-Other: 1" }), "the front's client key is empty or holds a character a header cannot"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := newModelAttach(c.cfg, rd)
			if err == nil || err.Error() != c.want {
				t.Errorf("the error is %v, want %q", err, c.want)
			}
			for _, v := range []string{c.cfg.Front, c.cfg.Key, c.cfg.Deployment} {
				if v != "" && err != nil && strings.Contains(err.Error(), v) {
					t.Errorf("the refusal carries the value %q", v)
				}
			}
		})
	}
	if _, err := newModelAttach(good, rd); err != nil {
		t.Errorf("a good config is refused: %v", err)
	}
	for _, f := range []string{"https://front.example:8443", "http://127.0.0.1:8080", "https://front.example", "http://[::1]:9000/"} {
		if _, err := attachFrontOf(f); err != nil {
			t.Errorf("the front %q is refused: %v", f, err)
		}
	}
}

// The kubeconfig: a static credential builds a Reader, with no contact; one that runs a program for its credentials is refused (the run starts no process);
// and a text that is no kubeconfig is refused in fixed words.
// attachDryKubeconfig is a kubeconfig with a static credential.
const attachDryKubeconfig = `apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://127.0.0.1:1"}}]
users: [{name: u, user: {token: "example-token"}}]
contexts: [{name: x, context: {cluster: c, user: u}}]
current-context: x
`

func TestTheAttachKubeconfigIsReadWithoutRunningAnything(t *testing.T) {
	rd, err := attachReader([]byte(attachDryKubeconfig), t.Logf)
	if err != nil || rd == nil {
		t.Fatalf("a static kubeconfig: %v", err)
	}
	execCfg := strings.Replace(attachDryKubeconfig, `user: {token: "example-token"}`, `user: {exec: {apiVersion: client.authentication.k8s.io/v1, command: example-credential-helper, interactiveMode: Never}}`, 1)
	if _, err := attachReader([]byte(execCfg), t.Logf); err == nil || err.Error() != "the kubeconfig runs a program for its credentials, which an attach-mode run refuses" {
		t.Errorf("an exec kubeconfig: %v", err)
	}
	if _, err := attachReader([]byte("this is no kubeconfig: ["), t.Logf); err == nil || err.Error() != "the kubeconfig could not be read as a kubeconfig" {
		t.Errorf("garbage: %v", err)
	}
	// The world made from it holds the Reader and the HTTP client and no more.
	w, err := NewModelAttach(AttachConfig{Front: "https://front.example:8443", Key: "k", Kubeconfig: []byte(attachDryKubeconfig), Deployment: "ns/name"})
	if err != nil || w == nil {
		t.Fatalf("NewModelAttach: %v", err)
	}
}

// An attach-mode run is saved as a record and a text to post, both private, and never as a job tag: it has no job, so the script has nothing of it to cancel.
func TestAnAttachRunIsSavedPrivatelyAndWritesNoJobTag(t *testing.T) {
	for _, fault := range []string{"", "tool-http-only"} {
		d := newAttachDry(t, attachDryOpts{fault: fault})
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
				Attach ModelAttachObs
			}
		}
		raw, _ := os.ReadFile(filepath.Join(dir, RecordFile))
		if err := json.Unmarshal(raw, &saved); err != nil {
			t.Fatal(err)
		}
		if saved.Row != SanoModelAttachName || saved.Mode != "attach" || saved.Verdict != verdict || saved.Observation.Attach.Target != attachDryNS+"/"+attachDryName {
			t.Errorf("the saved record is %+v", saved)
		}
	}
}

// The world's Reader is a readOnlyAPI, however it was made: not the client it was built from, and no value of a wider type, by assertion or otherwise. The
// Reader attachReader returns from a kubeconfig is one too.
func TestTheWorldsReaderCannotBeTurnedIntoAClient(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{})
	var held any = d.world.reader
	if _, ok := held.(readOnlyAPI); !ok {
		t.Errorf("the world's Reader is a %T, want a readOnlyAPI", held)
	}
	if _, ok := held.(client.Client); ok {
		t.Errorf("the world's Reader can be asserted to a client.Client")
	}
	if _, ok := held.(client.Writer); ok {
		t.Errorf("the world's Reader can be asserted to a client.Writer")
	}
	if _, ok := held.(client.StatusClient); ok {
		t.Errorf("the world's Reader can be asserted to a client.StatusClient")
	}
	rd, err := attachReader([]byte(attachDryKubeconfig), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	var built any = rd
	if _, ok := built.(readOnlyAPI); !ok {
		t.Errorf("attachReader returns a %T, want a readOnlyAPI", built)
	}
	if _, ok := built.(client.Client); ok {
		t.Errorf("attachReader's Reader can be asserted to a client.Client")
	}
	// What the rig gives the world is a client, and the world wraps it: the control that the wrapper is what hides it.
	if _, ok := any(d.ic).(client.Client); !ok {
		t.Errorf("the rig's interceptor is no client, so the check above shows nothing")
	}
}

// The first version of the world asked for the plain model name. A front routes a plain name by its own policy, and here that is a managed overflow that answers
// as well as the engine does, under another deployment's ID and with no Instance: the bodies are healthy, and only the attribution and the identity check can
// tell. This mutant world, which changes the name Start returns, is caught by both, and the front is seen to have been asked for the plain name.
type plainNameWorld struct{ *attachWorld }

func (p plainNameWorld) Start(ctx context.Context) (ModelStarted, error) {
	st, err := p.attachWorld.Start(ctx)
	st.Model = attachDryModel
	return st, err
}

func TestARunThatAsksForThePlainModelNameFails(t *testing.T) {
	d := newAttachDry(t, attachDryOpts{})
	o, err := RunModelAttach(context.Background(), plainNameWorld{d.world}, ModelSettings{Logf: t.Logf}, attachDryIDs)
	if err != nil {
		t.Fatal(err)
	}
	got := VerifyModelAttach(SanoModelAttachRow(false), o)
	slices.Sort(got)
	if want := []string{wantReplyOtherID, wantUnattributed}; !slices.Equal(got, want) {
		t.Errorf("a run that asks for the plain model name fails %q, want exactly %q", got, want)
	}
	for _, r := range d.front.requests() {
		var named struct {
			Model string `json:"model"`
		}
		if err := json.Unmarshal([]byte(r.body), &named); err != nil || named.Model != attachDryModel {
			t.Errorf("the mutant asked for %q, want the plain name %q", named.Model, attachDryModel)
		}
	}
}

// The other rows' rule of attribution (Attributed) was blind to some of these replies: it takes a reply a Provider or the front emitted, and a deployment's of
// any ID. Each is a reply of the dry front under the fault of its name, read back as the world kept it: the new rule refuses it, and the old one, where it
// takes it, is the reason for the new rule. A mutant world that counts with the old rule passes what it should fail.
type oldRuleWorld struct{ *attachWorld }

func (p oldRuleWorld) Attribution() (int, int) {
	uids := map[string]bool{string(p.in.UID): true}
	p.mu.Lock()
	defer p.mu.Unlock()
	n, a := 0, 0
	for _, h := range p.replies {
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
			d := newAttachDry(t, attachDryOpts{fault: c.fault})
			o, err := RunModelAttach(context.Background(), oldRuleWorld{d.world}, ModelSettings{Logf: t.Logf}, attachDryIDs)
			if err != nil {
				t.Fatal(err)
			}
			failed := slices.Contains(VerifyModelAttach(SanoModelAttachRow(false), o), wantUnattributed)
			if failed == c.oldBlind {
				t.Errorf("under the old rule the run fails attribution: %t, want %t", failed, !c.oldBlind)
			}
			// And the world's own rule fails every one of them.
			d = newAttachDry(t, attachDryOpts{fault: c.fault})
			_, got, err := d.run(false)
			if err != nil || !slices.Contains(got, wantUnattributed) {
				t.Errorf("the world's rule: failures %q, err %v, want %q among them", got, err, wantUnattributed)
			}
		})
	}
}

// AttributedToAttached, case by case: a reply is the attached deployment's only if the Instance emitted it and it names that Provider, that deployment ID, and
// that Instance by name and UID. Every other combination is refused.
func TestAttributedToAttachedNamesTheDeploymentTheProviderAndTheInstance(t *testing.T) {
	good := func() http.Header {
		h := http.Header{}
		for k, v := range map[string]string{"Hpcburst-Request-Id": "req-1", "Hpcburst-Emitter": "instance", "Hpcburst-Provider": "example-provider", "Hpcburst-Deployment-Id": "0123456789ab",
			"Hpcburst-Instance": "example-ns/example-instance", "Hpcburst-Instance-Uid": "uid-1"} {
			h.Set(k, v)
		}
		return h
	}
	rule := func(h http.Header) bool {
		return AttributedToAttached(h, "example-provider", "0123456789ab", "example-ns/example-instance", "uid-1")
	}
	if !rule(good()) {
		t.Fatal("the reply that names everything is refused")
	}
	for name, edit := range map[string]func(h http.Header){
		"no request ID":             func(h http.Header) { h.Del("Hpcburst-Request-Id") },
		"the front's":               func(h http.Header) { h.Set("Hpcburst-Emitter", "front") },
		"a Provider's":              func(h http.Header) { h.Set("Hpcburst-Emitter", "provider") },
		"no emitter":                func(h http.Header) { h.Del("Hpcburst-Emitter") },
		"another Provider":          func(h http.Header) { h.Set("Hpcburst-Provider", "other-provider") },
		"no Provider":               func(h http.Header) { h.Del("Hpcburst-Provider") },
		"another deployment":        func(h http.Header) { h.Set("Hpcburst-Deployment-Id", "ffffffffffff") },
		"no deployment ID":          func(h http.Header) { h.Del("Hpcburst-Deployment-Id") },
		"a deployment ID in full":   func(h http.Header) { h.Set("Hpcburst-Deployment-Id", attachDryDeployID) },
		"another Instance by name":  func(h http.Header) { h.Set("Hpcburst-Instance", "example-ns/another") },
		"another Instance by UID":   func(h http.Header) { h.Set("Hpcburst-Instance-Uid", "uid-2") },
		"no Instance UID":           func(h http.Header) { h.Del("Hpcburst-Instance-Uid") },
		"the UID of an empty value": func(h http.Header) { h.Set("Hpcburst-Instance-Uid", "") },
	} {
		h := good()
		edit(h)
		if rule(h) {
			t.Errorf("a reply with %s is attributed", name)
		}
	}
	// What the rule is given of the Instance is held too: nothing named is no reply of anything.
	if AttributedToAttached(good(), "", "0123456789ab", "example-ns/example-instance", "uid-1") || AttributedToAttached(good(), "example-provider", "short", "example-ns/example-instance", "uid-1") ||
		AttributedToAttached(good(), "example-provider", "0123456789ab", "", "uid-1") || AttributedToAttached(good(), "example-provider", "0123456789ab", "example-ns/example-instance", "") {
		t.Errorf("a reply is attributed to a Provider, an ID, an Instance or a UID that is empty or malformed")
	}
}
