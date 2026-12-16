package alpha

// The attach-mode world of the model rows (issue #735; the owner's direction of 16 Dec 2026): the model checks of sanomodel.go run against a deployment that
// a persistent service stack already serves. The service is a live study deployment, so nothing here may create, change, restart or delete anything of it, and
// the file is built so that it cannot:
//
//   - its world holds a client.Reader (Get and List) and a plain *http.Client, and values; no client.Client, no stack, no launcher, no ssh or Slurm runner;
//   - the Reader comes from a kubeconfig whose ServiceAccount the service's owner limits to reads, and it is held as a readOnlyAPI, a struct that has Get and
//     List and nothing else, so that no code path can turn it into the client it was built from;
//   - the HTTP client is made by one helper, attachHTTPClient, which refuses redirects; it posts one thing, a chat completion, to the front's
//     /v1/chat/completions;
//   - it reads three kinds from the API: ModelDeployment (Get), Instance (List by the controller's own label, Get) and apps/v1 ControllerRevision (Get, the
//     verification and the identity record), and nothing else.
//
// What makes a write impossible is the ServiceAccount, server-side: it can read and cannot write. TestAttachFilesCannotWrite is a best-effort check of the
// code on top of that: it parses every sanomodel_attach*.go of this directory (go/parser) and fails on a write method, a client type wider than client.Reader,
// an import outside its list, a second kind of request or a second HTTP client, a process started, or an End that does anything; it does not chase every
// way round. The identity check is made from what the API and the replies show (the deployment ID, its label, its identity record and the replies'
// deployment-ID header, which must agree); the job's name in the queue and the Allocation's tag, the engine's logged KV size and the staging are not read,
// and the post says so. Every request names the deployment pinned to its Provider and ID, and a reply is attributed only if it names that deployment, that
// Provider and the Instance read (AttributedToAttached).

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// attachChatPath is the one path an attach-mode run posts to.
const attachChatPath = "/v1/chat/completions"

// The bounds of an attach-mode run. Each request is bounded by ModelAttachRequestCap, whatever the deployment's own deadline says, and a run sends at most
// ModelAttachMostRequests (the text, the tool call, two images and the stream), so ModelAttachWorstCase bounds the whole run: hack/live-checks.sh's
// timeout for the row is above it (hack/livechecks compares them).
const (
	ModelAttachRequestCap   = 8 * time.Minute
	ModelAttachMostRequests = 5
	ModelAttachWorstCase    = ModelAttachMostRequests*ModelAttachRequestCap + 3*time.Minute
	// attachReadCap bounds one API read; attachBodyMax one reply's body.
	attachReadCap = 30 * time.Second
	attachBodyMax = 8 << 20
)

// ModelAttachWorld is a ModelWorld that attached to a deployment it did not make: beside the seam, what it attached to.
type ModelAttachWorld interface {
	ModelWorld
	// Attached is what the world read of the deployment, once Start has returned: its name, and its model's.
	Attached() ModelAttachObs
}

// ModelAttachIDs are the two commits an attach-mode post names: the one the service runs from, as the operator gave it, and the one this check ran from.
type ModelAttachIDs struct {
	ServiceCommit, CheckCommit string
	// CheckDirty says the check's tree held uncommitted changes to tracked files.
	CheckDirty bool
}

// RunModelAttach is RunModelServe over an attach-mode world, with what it attached to and the two commits on the observation. A commit that is not hex
// refuses the run before anything is read or sent.
func RunModelAttach(ctx context.Context, w ModelAttachWorld, s ModelSettings, ids ModelAttachIDs) (ModelServeObs, error) {
	if !attachCommitRE.MatchString(ids.ServiceCommit) {
		return ModelServeObs{}, errors.New("attach refused: the service's commit is not 7 to 40 lowercase hex characters")
	}
	if !attachCommitRE.MatchString(ids.CheckCommit) {
		return ModelServeObs{}, errors.New("attach refused: the commit the check ran from is not 7 to 40 lowercase hex characters")
	}
	o, err := RunModelServe(ctx, w, s)
	if err != nil {
		return o, err
	}
	a := w.Attached()
	a.ServiceCommit, a.CheckCommit, a.CheckDirty = ids.ServiceCommit, ids.CheckCommit, ids.CheckDirty
	o.Attach = &a
	return o, nil
}

// AttachConfig is what an attach-mode world is made from. Every value is private: none is ever printed or posted.
type AttachConfig struct {
	// Front is the front's client URL: http or https, a host and a port, no path.
	Front string
	// Key is the front's client key, sent as the bearer of each request.
	Key string
	// Kubeconfig is the service stack's kubeconfig, a ServiceAccount limited to reads.
	Kubeconfig []byte
	// Deployment is <namespace>/<name> of the ModelDeployment to check.
	Deployment string
	// Logf receives what the run reads and cannot read, in words that name no value.
	Logf func(format string, args ...any)
}

// attachTargetOf splits <namespace>/<name>, each in DNS-1123 form.
func attachTargetOf(s string) (namespace, name string, err error) {
	if !attachTargetRE.MatchString(s) {
		return "", "", errors.New("the deployment is not <namespace>/<name> in DNS-1123 form")
	}
	namespace, name, _ = strings.Cut(s, "/")
	return namespace, name, nil
}

var attachKeyRE = regexp.MustCompile(`^[!-~]{1,1000}$`)

// attachFrontOf is the front's base URL, scheme and host:port alone: http or https, no credentials, no path, query or fragment. The refusals name the
// part that is wrong and never the value.
func attachFrontOf(s string) (string, error) {
	u, err := url.Parse(s)
	switch {
	case err != nil:
		return "", errors.New("the front's URL does not parse")
	case u.Scheme != "http" && u.Scheme != "https":
		return "", errors.New("the front's URL is neither http nor https")
	case u.Hostname() == "":
		return "", errors.New("the front's URL has no host")
	case u.User != nil:
		return "", errors.New("the front's URL holds credentials")
	case u.Path != "" && u.Path != "/", u.RawQuery != "", u.Fragment != "", u.Opaque != "":
		return "", errors.New("the front's URL holds more than a scheme, a host and a port")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return "", errors.New("the front's URL has a port that is not 1 to 65535")
		}
	}
	return u.Scheme + "://" + u.Host, nil
}

// attachScheme knows the two kinds' API groups an attach-mode run reads from: the framework's and apps/v1.
func attachScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := appsv1.AddToScheme(s); err != nil {
		return nil, err
	}
	return s, nil
}

// attachReader is the service's API as a Reader and nothing wider. A kubeconfig that runs a program for its credentials (an exec or an auth provider) is
// refused: the run starts no process. The client it builds is returned as the Reader alone.
func attachReader(kubeconfig []byte, logf func(string, ...any)) (client.Reader, error) {
	cfg, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		return nil, errors.New("the kubeconfig could not be read as a kubeconfig")
	}
	if cfg.ExecProvider != nil || cfg.AuthProvider != nil {
		return nil, errors.New("the kubeconfig runs a program for its credentials, which an attach-mode run refuses")
	}
	cfg.Timeout = attachReadCap
	scheme, err := attachScheme()
	if err != nil {
		return nil, errors.New("the scheme of the service's kinds could not be made")
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		if logf != nil {
			logf("the client of the service's API could not be made: %v", err)
		}
		return nil, errors.New("the client of the service's API could not be made")
	}
	return readOnlyAPI{r: c}, nil
}

// readOnlyAPI is a Reader and nothing more: it has Get and List, and a value of it has no other method to call, so a type assertion on it to any wider client
// fails. The world keeps its Reader only as one (attachReader and newModelAttach wrap what they are given).
type readOnlyAPI struct{ r client.Reader }

func (a readOnlyAPI) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return a.r.Get(ctx, key, obj, opts...)
}

func (a readOnlyAPI) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return a.r.List(ctx, list, opts...)
}

// attachHTTPClient is the one HTTP client of an attach-mode run, and the only place one is made: it follows no redirect, so a reply that sends the run elsewhere
// is a status of its own, and the key goes to no other host.
func attachHTTPClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// attachWorld is the attach-mode world: a Reader for the API, an HTTP client for the front, and what Start read.
type attachWorld struct {
	reader client.Reader
	hc     *http.Client
	front  string
	key    string
	ns     string
	name   string
	logf   func(format string, args ...any)

	md    v1alpha1.ModelDeployment
	in    v1alpha1.Instance
	model string
	// provider is the Provider the Instance runs on, display the deployment ID's display form (the first 12 characters of the Instance's), and pinned the name
	// every request asks for: the model, the Provider and the display ID, as HBEP-3's pinned form has it.
	provider string
	display  string
	pinned   string

	mu      sync.Mutex
	replies []http.Header
}

var _ ModelAttachWorld = (*attachWorld)(nil)

// NewModelAttach makes the attach-mode world of cfg: the front's URL and key and the deployment's name are checked, and the API's Reader is built from the
// kubeconfig. It reads nothing and sends nothing.
func NewModelAttach(cfg AttachConfig) (ModelAttachWorld, error) {
	rd, err := attachReader(cfg.Kubeconfig, cfg.Logf)
	if err != nil {
		return nil, err
	}
	return newModelAttach(cfg, rd)
}

// newModelAttach is NewModelAttach over the Reader it is given: the dry tests' seam, with a fake Reader. The HTTP client is always attachHTTPClient's, so a test
// cannot give the world a laxer one, and the Reader is wrapped as a readOnlyAPI whatever it was.
func newModelAttach(cfg AttachConfig, rd client.Reader) (*attachWorld, error) {
	ns, name, err := attachTargetOf(cfg.Deployment)
	if err != nil {
		return nil, err
	}
	front, err := attachFrontOf(cfg.Front)
	if err != nil {
		return nil, err
	}
	if !attachKeyRE.MatchString(cfg.Key) {
		return nil, errors.New("the front's client key is empty or holds a character a header cannot")
	}
	if rd == nil {
		return nil, errors.New("an attach-mode world needs a Reader")
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &attachWorld{reader: readOnlyAPI{r: rd}, hc: attachHTTPClient(), front: front, key: cfg.Key, ns: ns, name: name, logf: logf}, nil
}

// get is one API read, bounded.
func (w *attachWorld) get(ctx context.Context, key client.ObjectKey, obj client.Object) error {
	cctx, cancel := context.WithTimeout(ctx, attachReadCap)
	defer cancel()
	return w.reader.Get(cctx, key, obj)
}

// attachOwns says the Instance belongs to the deployment as the controller counts it: its controller owner reference names the ModelDeployment, by name and
// UID (internal/lifecycle, ownedBy).
func attachOwns(in *v1alpha1.Instance, name string, uid string) bool {
	for _, o := range in.OwnerReferences {
		if o.Controller != nil && *o.Controller && o.Kind == "ModelDeployment" && o.Name == name && string(o.UID) == uid {
			return true
		}
	}
	return false
}

// maxModelLenOf is the max-model-len the deployment's flags ask the engine for; 0 when it asks none or a number that is not positive.
func maxModelLenOf(md *v1alpha1.ModelDeployment) int64 {
	if md.Spec.Source.Served == nil {
		return 0
	}
	for _, f := range md.Spec.Source.Served.Flags {
		if f.Name == "max-model-len" {
			n, err := strconv.ParseInt(f.Value, 10, 64)
			if err != nil || n <= 0 {
				return 0
			}
			return n
		}
	}
	return 0
}

// Start reads the deployment and its one ready Instance. It reads, and refuses to go on, rather than creating anything: a deployment with no ready Instance, or
// with more than one, ends the run before a request is sent, since the status the run reads and the replies it counts must be one Instance's.
func (w *attachWorld) Start(ctx context.Context) (ModelStarted, error) {
	var md v1alpha1.ModelDeployment
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: w.name}, &md); err != nil {
		return ModelStarted{}, fmt.Errorf("attach refused: the deployment could not be read: %w", err)
	}
	var il v1alpha1.InstanceList
	cctx, cancel := context.WithTimeout(ctx, attachReadCap)
	defer cancel()
	if err := w.reader.List(cctx, &il, client.InNamespace(w.ns), client.MatchingLabels{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(w.name)}); err != nil {
		return ModelStarted{}, fmt.Errorf("attach refused: the deployment's Instances could not be listed: %w", err)
	}
	owned, ready := 0, []v1alpha1.Instance(nil)
	for i := range il.Items {
		in := &il.Items[i]
		if !attachOwns(in, w.name, string(md.UID)) {
			continue
		}
		owned++
		if in.Status.Phase == v1alpha1.InstanceReady {
			ready = append(ready, *in)
		}
	}
	switch {
	case len(ready) == 0:
		return ModelStarted{}, fmt.Errorf("attach refused: the deployment has no ready Instance (%d of its own, none ready), so no request was sent", owned)
	case len(ready) > 1:
		return ModelStarted{}, fmt.Errorf("attach refused: the deployment has %d ready Instances, and this run ties the status it reads and the replies it counts to one, so no request was sent", len(ready))
	}
	in := ready[0]
	// Every request names the deployment pinned to its Provider and ID (HBEP-3, Pinned names: model@<provider>/<12 hex>), so that it cannot be routed to another
	// deployment of the model's name or to a managed Provider that overflows to; the Provider is the label the controller put on the Instance, the ID the
	// Instance's own. An Instance that has neither in a well-formed shape ends the run before a request, since none could be pinned.
	provider := in.Labels[v1alpha1.LabelProvider]
	if !attachProviderRE.MatchString(provider) {
		return ModelStarted{}, errors.New("attach refused: the Instance carries no Provider label of a shape a request can be pinned to, so no request was sent")
	}
	id := string(in.Spec.DeploymentID)
	if !fullDeploymentID.MatchString(id) {
		return ModelStarted{}, errors.New("attach refused: the Instance carries no full deployment ID, so no request could be pinned to it and none was sent")
	}
	w.md, w.in, w.model = md, in, md.Spec.Model
	w.provider, w.display = provider, id[:12]
	w.pinned = md.Spec.Model + "@" + provider + "/" + w.display
	st := ModelStarted{Model: w.pinned, AskedMaxModelLen: maxModelLenOf(&md)}
	st.Identity = w.identity(ctx, in)
	if t := w.in.Status.ReadyTime; t != nil {
		st.ReadyAt = t.Time
	}
	if d, err := DeploymentSpecOf(&md, nil); err != nil {
		w.logf("the deployment's timing could not be read: %v", err)
	} else {
		st.Deployment = d
	}
	if sv := md.Spec.Source.Served; sv != nil {
		st.Engine = ModelEngineObs{Name: sv.Engine.Name, Version: sv.Engine.Version, ImageDigest: sv.Engine.ImageDigest}
	}
	if st.AskedMaxModelLen == 0 {
		w.logf("the deployment's flags ask for no max-model-len, or for one that is not a positive number")
	}
	return st, nil
}

// attachProviderRE is the shape of a Provider's name as a pinned name carries it: a name of Kubernetes' own kind, with no "/" or "@" or "#" in it.
var attachProviderRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)

// identity reads what the API holds of the Instance's deployment ID, as liveRun.identityOf reads the same: the ID in its spec, its display form in the
// Instance's label, the identity record the spec names, and that record's own labels. The job's name in the queue, the Allocation's external name and its observed
// tag are the cluster's and the Allocation's, and are not read. A record that cannot be read leaves its fields empty, which the check fails.
func (w *attachWorld) identity(ctx context.Context, in v1alpha1.Instance) IdentityObs {
	o := IdentityObs{Read: true, DeploymentID: string(in.Spec.DeploymentID), DisplayLabel: in.Labels[v1alpha1.LabelDeploymentID], IdentityRecord: in.Spec.IdentityRecord}
	if in.Spec.IdentityRecord == "" {
		return o
	}
	var rec appsv1.ControllerRevision
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: in.Spec.IdentityRecord}, &rec); err != nil {
		w.logf("the identity record could not be read: %v", err)
		return o
	}
	o.RecordDisplayLabel, o.RecordKind = rec.Labels[v1alpha1.LabelDeploymentID], rec.Labels[v1alpha1.LabelRecord]
	return o
}

// Attached is the deployment attached to, and the deployment ID each reply kept named in its header.
func (w *attachWorld) Attached() ModelAttachObs {
	a := ModelAttachObs{Target: w.ns + "/" + w.name, Model: w.model}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, h := range w.replies {
		a.ReplyIDs = append(a.ReplyIDs, h.Get("Hpcburst-Deployment-Id"))
	}
	return a
}

// keep records a reply's headers, for the attribution count.
func (w *attachWorld) keep(h http.Header) {
	w.mu.Lock()
	w.replies = append(w.replies, h.Clone())
	w.mu.Unlock()
}

// post sends one chat completion to the front: the run's one kind of request, a POST to attachChatPath with the client key as its bearer. The caller closes
// the body and calls cancel.
func (w *attachWorld) post(ctx context.Context, body string) (*http.Response, context.CancelFunc, error) {
	rctx, cancel := context.WithTimeout(ctx, ModelAttachRequestCap)
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, w.front+attachChatPath, strings.NewReader(body))
	if err != nil {
		cancel()
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+w.key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.hc.Do(req)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return resp, cancel, nil
}

// Chat sends one non-stream chat. Every reply that came is kept for the attribution count, as the rows' are.
func (w *attachWorld) Chat(ctx context.Context, body string) ModelReply {
	resp, cancel, err := w.post(ctx, body)
	if err != nil {
		w.logf("a request to the front got no answer")
		return ModelReply{NoAnswer: true}
	}
	defer cancel()
	defer resp.Body.Close()
	w.keep(resp.Header)
	b, err := io.ReadAll(io.LimitReader(resp.Body, attachBodyMax))
	if err != nil {
		w.logf("a reply of the front was cut")
		return ModelReply{NoAnswer: true}
	}
	return ModelReply{Status: resp.StatusCode, Body: string(b)}
}

// streamChunk is the parts of a stream's data line that the throughput check reads: a choice's finish reason, the usage chunk's completion tokens, and the
// code of an error event.
type streamChunk struct {
	Choices []struct {
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		CompletionTokens *int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

// Stream sends the throughput stream and reads it to its end. With no usage record of the front's to read, the observation is the stream's own: the completion
// tokens are the usage chunk's, the stream is complete when it carried a finish reason and ended with [DONE] with no error event, and it is cut when the body
// of a 200 reply ended any other way. Opened is the first data line and Ended the end of the body, so the rate is the client's own, first byte to end.
func (w *attachWorld) Stream(ctx context.Context, body string) Stream {
	start := time.Now()
	resp, cancel, err := w.post(ctx, body)
	if err != nil {
		w.logf("the stream got no answer")
		return Stream{Opened: start, Ended: time.Now(), Error: "no reply"}
	}
	defer cancel()
	defer resp.Body.Close()
	w.keep(resp.Header)
	s := Stream{ID: resp.Header.Get("Hpcburst-Request-Id"), Opened: start}
	var last, code string
	var finished, firstSeen bool
	sc := bufio.NewScanner(io.LimitReader(resp.Body, attachBodyMax))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		payload, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		if !firstSeen {
			firstSeen, s.Opened = true, time.Now()
		}
		last = strings.TrimSpace(payload)
		if last == "[DONE]" {
			continue
		}
		var c streamChunk
		if json.Unmarshal([]byte(last), &c) != nil {
			continue
		}
		for _, ch := range c.Choices {
			finished = finished || (ch.FinishReason != nil && *ch.FinishReason != "")
		}
		if c.Usage != nil && c.Usage.CompletionTokens != nil {
			s.Tokens = *c.Usage.CompletionTokens
		}
		if c.Error != nil && c.Error.Code != "" {
			code = c.Error.Code
		}
	}
	readErr := sc.Err()
	s.Ended = time.Now()
	s.Error = code
	done := last == "[DONE]"
	s.Complete = resp.StatusCode == http.StatusOK && done && finished && code == "" && readErr == nil
	if resp.StatusCode == http.StatusOK && (readErr != nil || code != "" || !done) {
		s.CutBy = "client"
	}
	return s
}

// instance is the Instance as the API holds it now.
func (w *attachWorld) instance(ctx context.Context) (v1alpha1.Instance, bool) {
	var in v1alpha1.Instance
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: w.in.Name}, &in); err != nil {
		w.logf("the Instance could not be read: %v", err)
		return v1alpha1.Instance{}, false
	}
	return in, true
}

// Record reads the Instance's latest verification record, by the name its status holds.
func (w *attachWorld) Record(ctx context.Context) ModelRecordObs {
	in, ok := w.instance(ctx)
	if !ok {
		return ModelRecordObs{}
	}
	if in.Status.VerificationRecord == "" {
		w.logf("the Instance names no verification record")
		return ModelRecordObs{}
	}
	var rec appsv1.ControllerRevision
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: in.Status.VerificationRecord}, &rec); err != nil {
		w.logf("the verification record could not be read: %v", err)
		return ModelRecordObs{}
	}
	return ModelRecordOf(rec.Data.Raw)
}

// KVCacheTokens is the Instance's status.kvCacheTokens now: a service that has run for a while has reported it, so there is no wait for it.
func (w *attachWorld) KVCacheTokens(ctx context.Context) *int64 {
	in, ok := w.instance(ctx)
	if !ok {
		return nil
	}
	return in.Status.KVCacheTokens
}

// InstanceThroughput is the Instance's status.throughput now.
func (w *attachWorld) InstanceThroughput(ctx context.Context) *ModelThroughputObs {
	in, ok := w.instance(ctx)
	if !ok || in.Status.Throughput == nil {
		return nil
	}
	t := in.Status.Throughput
	return &ModelThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
}

// LoggedKV is not read in attach mode: the engine's log is on the cluster, which the run does not reach. The post says so.
func (w *attachWorld) LoggedKV(context.Context) (int64, bool) { return 0, false }

// Staging is not read in attach mode: the agent's log is on the cluster. The post says so.
func (w *attachWorld) Staging(context.Context) WarmObs { return WarmObs{} }

// End does nothing: the deployment is the service's, and it stays.
func (w *attachWorld) End(context.Context) error { return nil }

// Attribution counts the replies kept and those attributed to THE deployment attached to (AttributedToAttached): a reply that names another deployment, another
// Provider or another Instance, or that the front or a Provider emitted, is not attributed, so the check also shows the replies came from the deployment and
// the Instance whose status is posted.
func (w *attachWorld) Attribution() (responses, attributed int) {
	instance := w.ns + "/" + w.in.Name
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, h := range w.replies {
		responses++
		if AttributedToAttached(h, w.provider, w.display, instance, string(w.in.UID)) {
			attributed++
		}
	}
	return responses, attributed
}
