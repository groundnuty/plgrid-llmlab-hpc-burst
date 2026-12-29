package modelcheck

// The attach-mode world (issue #735; the owner's direction of 16 Dec 2026): the model checks run against a deployment that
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
// code on top of that: it parses every attach*.go of this directory (go/parser) and fails on a write method, a client type wider than client.Reader,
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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// attachChatPath is the one path an attach-mode run posts to.
const attachChatPath = "/v1/chat/completions"

// The bounds of an attach-mode run. Each request is bounded by AttachRequestCap, whatever the deployment's own deadline says, and a run that judges one Instance sends
// at most AttachMostRequests (the text, the tool call, two images and the stream); the read of the checkpoint's template files, for the recompute of the deployment ID, is
// bounded by HubReadCap; and the API reads (each bounded by attachReadCap, about ten of them) and the calls round them have 5 minutes: so AttachWorstCase bounds the whole
// run, and hack/live-checks.sh's timeout for the attach row is above it (hack/livechecks compares them). The attach row judges one Instance and refuses a deployment with more
// (AttachConfig.Spread), so these are its bounds.
//
// `hpcburst check` (attach_spread.go) makes at most AttachMostAttempts attempts of each check, the image check's pair counting as one, so it sends at most
// CheckMostRequests, six of each of the five, 30, with one Instance judged or more (one Instance sends more than one of a check only when a later Instance answers).
// CheckWorstCase bounds its whole run (HBEP-10, Operator checks; rider of 29 Dec 2026). A check stops at its first request with no HTTP response or answered 401 or 403,
// so a front that is down, or refuses the key, costs one request of each check; but a reply that comes just inside the cap, a slow 503 or a later Instance's, lets the
// check go on, so the bound is still every request at its cap.
const (
	AttachRequestCap   = 8 * time.Minute
	AttachMostRequests = 5
	AttachWorstCase    = AttachMostRequests*AttachRequestCap + HubReadCap + 5*time.Minute
	AttachMostAttempts = 6
	CheckMostRequests  = AttachMostAttempts * AttachMostRequests
	// attachReadCap bounds one API read; attachBodyMax one reply's body.
	attachReadCap = 30 * time.Second
	attachBodyMax = 8 << 20
)

// CheckTimeout is the default of the command's --timeout, the run's deadline (a rider of 29 Dec 2026, the science agent's: "an operator running check wants an answer in
// minutes, and eight models' worth of checks on a healthy front finish well inside that"). It is the bound an operator meets; CheckWorstCase is the bound without it.
const CheckTimeout = 15 * time.Minute

// CheckWorstCase bounds a run of `hpcburst check` that judges n Instances, with no deadline (--timeout bounds it below this): CheckMostRequests at AttachRequestCap; one read of the checkpoint's template files at HubReadCap
// (once per run, whatever n); and its API reads at attachReadCap each: the deployment and the list of Instances, five for each judged Instance (its identity record; its
// Instance and verification record, for the KV check's record; its Instance for the KV cache, and again for its throughput), and at most one list of the Instances again
// for each of the CheckMostRequests replies (a reply that names an Instance not judged, when the list before it failed or the UID is new). Not counted: the read of the
// owner of each other ready Instance on the pinned Provider and ID, before any request, to compare its model. With one Instance that is 4 h 23 min 30 s, with two 4 h 26 min.
func CheckWorstCase(n int) time.Duration {
	reads := 2 + 5*n + CheckMostRequests
	return CheckMostRequests*AttachRequestCap + HubReadCap + time.Duration(reads)*attachReadCap
}

// AttachWorld is a World that attached to a deployment it did not make: beside the seam, what it attached to.
type AttachWorld interface {
	World
	// Attached is what the world read of the deployment, once Start has returned: its name, and its model's.
	Attached() AttachObs
	// Deployment is a copy of the ModelDeployment the world read, once Start has returned.
	Deployment() v1alpha1.ModelDeployment
}

// AttachIDs are the two commits an attach-mode post names: the one the service runs from, as the operator gave it, and the one this check ran from.
type AttachIDs struct {
	ServiceCommit, CheckCommit string
	// CheckDirty says the check's tree held uncommitted changes to tracked files.
	CheckDirty bool
}

// RunAttach is Run over an attach-mode world, with what it attached to and the two commits on the observation. A commit that is not hex
// refuses the run before anything is read or sent.
func RunAttach(ctx context.Context, w AttachWorld, s Settings, ids AttachIDs) (Obs, error) {
	if !CommitRE.MatchString(ids.ServiceCommit) {
		return Obs{}, errors.New("attach refused: the service's commit is not 7 to 40 lowercase hex characters")
	}
	if !CommitRE.MatchString(ids.CheckCommit) {
		return Obs{}, errors.New("attach refused: the commit the check ran from is not 7 to 40 lowercase hex characters")
	}
	o, err := Observe(ctx, w, s)
	if err != nil {
		return o, err
	}
	o.Attach.ServiceCommit, o.Attach.CheckCommit, o.Attach.CheckDirty = ids.ServiceCommit, ids.CheckCommit, ids.CheckDirty
	return o, nil
}

// Observe is Run over an attach-mode world, with what it attached to on the observation: the Instance, the replies it judged and those it did not. It takes no
// commit, which only the attach row's post names; the command calls it.
func Observe(ctx context.Context, w AttachWorld, s Settings) (Obs, error) {
	o, err := Run(ctx, w, s)
	if err != nil {
		return o, err
	}
	a := w.Attached()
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
	// Templates reads the checkpoint's chat-template files for the recompute of the deployment ID, when the deployment's spec has no template of its own.
	// NewAttach makes it from HubTokenFile when it is nil; with none at all, a spec with no template of its own leaves the recompute unknown.
	Templates TemplateReader
	// HubTokenFile is a file of mode 600 that holds the Hub token, for a gated checkpoint: NewAttach's default Templates read with it. Empty reads
	// anonymously.
	HubTokenFile string
	// Logf receives what the run reads and cannot read, in words that name no value.
	Logf func(format string, args ...any)
	// Spread is the command's run (attach_spread.go; HBEP-10, Operator checks, amended 2026-12-29): it judges every ready Instance of the deployment's own when it has
	// more than one, a handover's or spec.instances', and with one it lists a later Instance's reply rather than judging it (the rider of 29 Dec 2026). The command sets
	// it. Without it a deployment with more than one is refused before any request, as it always was, and every reply is judged against the one Instance: the attach row,
	// whose verdict and post are one Instance's, leaves it off, so its requests and bounds (AttachMostRequests, AttachWorstCase) are as they were.
	Spread bool
}

// attachTargetOf splits <namespace>/<name>, each in DNS-1123 form.
func attachTargetOf(s string) (namespace, name string, err error) {
	if !TargetRE.MatchString(s) {
		return "", "", errors.New("the deployment is not <namespace>/<name> in DNS-1123 form")
	}
	namespace, name, _ = strings.Cut(s, "/")
	return namespace, name, nil
}

var attachKeyRE = regexp.MustCompile(`^[!-~]{1,1000}$`)

// attachNameRE is a ModelDeployment's name in DNS-1123 form.
var attachNameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)

// CheckFront says whether s is a front's client URL as an attach-mode run takes one: http or https, a host and a port, no path, query or credentials. The error names the
// part that is wrong and never the value. The command calls it before it reads anything, so that a usage error is a usage error whatever the API says.
func CheckFront(s string) error {
	_, err := attachFrontOf(s)
	return err
}

// CheckName says whether s is a ModelDeployment's name in DNS-1123 form.
func CheckName(s string) error {
	if !attachNameRE.MatchString(s) {
		return errors.New("the deployment's name is not in DNS-1123 form")
	}
	return nil
}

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
// fails. The world keeps its Reader only as one (attachReader and NewAttachFromReader wrap what they are given).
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

	templates TemplateReader
	// idRecord is the identity record's data, as Start read it; recomputed says the ID recomputed from the current spec equals the Instance's.
	idRecord   []byte
	recomputed bool

	mu sync.Mutex
	// replies are the headers of the replies that were judged; unjudged counts those that were not (no HTTP response at all, or 401 or 403).
	replies  []http.Header
	unjudged int
	// unreadKV, unreadRecord and unreadThroughput say that the LAST call of that observation's own read failed (an API error that says nothing of the object):
	// each observation carries whether its own read succeeded, so a later read that fails cannot hide what an earlier one showed (a failure seen wins).
	unreadKV         bool
	unreadRecord     bool
	unreadThroughput bool

	// spread says the run is the command's (AttachConfig.Spread): judged are the ready Instances of the deployment's own it judges, one or more, with what Start read of
	// each (attach_spread.go); session is the run's prefix of the session header and attempts the attempts sent under it; laterSeen says a reply named an Instance that is
	// not judged, so the deployment has more than one ready Instance now; owners are the Instances a reply named that are not judged, by UID, as the run read them again:
	// the <namespace>/<name> of one of the deployment's own, "" for another's.
	spread    bool
	judged    []spreadInstance
	session   string
	attempts  int
	laterSeen bool
	owners    map[string]string
}

var _ AttachWorld = (*attachWorld)(nil)

// NewAttach makes the attach-mode world of cfg: the front's URL and key and the deployment's name are checked, and the API's Reader is built from the
// kubeconfig. It reads nothing and sends nothing.
func NewAttach(cfg AttachConfig) (AttachWorld, error) {
	rd, err := attachReader(cfg.Kubeconfig, cfg.Logf)
	if err != nil {
		return nil, err
	}
	if cfg.Templates == nil {
		cfg.Templates = HubTemplates{TokenFile: cfg.HubTokenFile}
	}
	return NewAttachFromReader(cfg, rd)
}

// NewAttachFromReader is NewAttach over the Reader it is given: the dry tests' seam, with a fake Reader. The HTTP client is always attachHTTPClient's, so a test
// cannot give the world a laxer one, and the Reader is wrapped as a readOnlyAPI whatever it was.
func NewAttachFromReader(cfg AttachConfig, rd client.Reader) (AttachWorld, error) {
	w, err := newAttachWorld(cfg, rd)
	if err != nil {
		return nil, err
	}
	return w, nil
}

// newAttachWorld is NewAttachFromReader's world, as the world itself: the command's report (Inspect) runs a spread run through it.
func newAttachWorld(cfg AttachConfig, rd client.Reader) (*attachWorld, error) {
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
	return &attachWorld{reader: readOnlyAPI{r: rd}, hc: attachHTTPClient(), front: front, key: cfg.Key, ns: ns, name: name, logf: logf, templates: cfg.Templates,
		spread: cfg.Spread}, nil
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

// maxModelLenOf is the max-model-len the deployment's flags ask the engine for, as the controller reads a flag (flagValue): present says the deployment has the
// flag at all, and n is its value, 0 for one that is not a positive number.
func maxModelLenOf(sv *v1alpha1.ServingSpec) (n int64, present bool) {
	v, ok := flagValue(sv, "max-model-len")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return 0, true
	}
	return n, true
}

// ErrManaged is a deployment of a managed catalog entry (HBEP-5): it submits no job and has no Instance to check. The command refuses it with exit 2.
var ErrManaged = errors.New("the deployment is a managed one (HBEP-5): it has no Instance to check")

// Undecided is the error of a run that decided, before any request, that it cannot judge the deployment: no single ready Instance that the pinned name reaches,
// a deployment ID recomputed from the current spec that differs, a chat template that cannot be read, an API read that failed (HBEP-10, Operator checks). It is
// UNKNOWN, never a pass and never a failure, and nothing was sent. Identity is what was read of the Instance's deployment ID when the run got that far, for the
// legs of the identity check that the API settles: a leg that fails is a failure, and wins over the unknown.
type Undecided struct {
	Reasons  []string
	Identity *Identity
	// Each is, for a run that judges more than one Instance, what was read of each one's deployment ID, by its <namespace>/<name>: the legs of its identity check
	// that the API settles, as Identity is for one.
	Each []NamedIdentity
}

// NamedIdentity is one Instance's deployment ID as the API holds it, with the Instance's <namespace>/<name>.
type NamedIdentity struct {
	Name     string
	Identity Identity
}

func (u *Undecided) Error() string { return "attach refused: " + strings.Join(u.Reasons, "; ") }

func undecided(format string, a ...any) *Undecided {
	return &Undecided{Reasons: []string{fmt.Sprintf(format, a...)}}
}

// instanceNames are the Instances as <namespace>/<name>, sorted.
func instanceNames(ins []v1alpha1.Instance) string {
	var names []string
	for i := range ins {
		names = append(names, ins[i].Namespace+"/"+ins[i].Name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// displayOf is the display form of an Instance's deployment ID: the first 12 characters of its spec's, else its label's.
func displayOf(in *v1alpha1.Instance) string {
	if id := string(in.Spec.DeploymentID); FullIDRE.MatchString(id) {
		return id[:12]
	}
	return in.Labels[v1alpha1.LabelDeploymentID]
}

// reaching are the other ready Instances that the pinned name reaches: the front routes it to any ready Instance, of any ModelDeployment of the model, that has
// its Provider and display ID, and a pinned name cannot name one Instance among them. An Instance of another Provider or another ID is not reached. For the
// others the owner ModelDeployment is read (a get), and the Instance counts only when its model is this deployment's; an owner that cannot be read, or an
// Instance with no owner, counts as reaching: the run cannot tell, so it does not go on.
func (w *attachWorld) reaching(ctx context.Context, others []v1alpha1.Instance, provider, display string) []v1alpha1.Instance {
	var out []v1alpha1.Instance
	models := map[string]string{} // owner name -> its model, "" when it could not be read
	for i := range others {
		o := &others[i]
		if o.Labels[v1alpha1.LabelProvider] != provider || displayOf(o) != display {
			continue
		}
		owner := ""
		for _, r := range o.OwnerReferences {
			if r.Controller != nil && *r.Controller && r.Kind == "ModelDeployment" {
				owner = r.Name
			}
		}
		if owner != "" {
			m, seen := models[owner]
			if !seen {
				var other v1alpha1.ModelDeployment
				if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: owner}, &other); err != nil {
					w.logf("the deployment of another ready Instance could not be read: %v", err)
				} else {
					m = other.Spec.Model
				}
				models[owner] = m
			}
			if m != "" && m != w.model {
				continue
			}
		}
		out = append(out, *o)
	}
	return out
}

// Start reads the deployment and its one ready Instance. It reads, and refuses to go on, rather than creating anything. The run ends before a request is sent,
// with an *Undecided (or ErrManaged), when it cannot tell the Instance it checks from another: the pinned name reaches every ready Instance of the model on its
// Provider and ID, so the status the run reads and the replies it counts must be one Instance's. That is exactly one ready Instance of the deployment's own (its
// controller owner reference names the deployment by name and UID) and none of any other deployment of the model on that Provider and ID. It ends too when the
// deployment ID, recomputed from the deployment's current serving spec, is not the Instance's (recompute.go), or cannot be recomputed.
func (w *attachWorld) Start(ctx context.Context) (Started, error) {
	var md v1alpha1.ModelDeployment
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: w.name}, &md); err != nil {
		return Started{}, undecided("the deployment could not be read: %v", err)
	}
	w.md, w.model = md, md.Spec.Model
	switch {
	case md.Spec.Source.Managed != nil:
		return Started{}, ErrManaged
	case md.Spec.Source.Served == nil:
		return Started{}, undecided("the deployment has no served source, so there is no engine to check")
	}
	var il v1alpha1.InstanceList
	cctx, cancel := context.WithTimeout(ctx, attachReadCap)
	defer cancel()
	if err := w.reader.List(cctx, &il, client.InNamespace(w.ns)); err != nil {
		return Started{}, undecided("the Instances of the namespace could not be listed: %v", err)
	}
	owned, ready, others := 0, []v1alpha1.Instance(nil), []v1alpha1.Instance(nil)
	var own []v1alpha1.Instance
	for i := range il.Items {
		in := &il.Items[i]
		switch {
		case attachOwns(in, w.name, string(md.UID)):
			owned++
			own = append(own, *in)
			if in.Status.Phase == v1alpha1.InstanceReady {
				ready = append(ready, *in)
			}
		case in.Status.Phase == v1alpha1.InstanceReady:
			others = append(others, *in)
		}
	}
	switch {
	case len(ready) == 0:
		return Started{}, &Undecided{Reasons: whyNoReadyInstance(&md, own)}
	case len(ready) > 1 && w.spread:
		return w.startSpread(ctx, ready, others)
	case len(ready) > 1:
		return Started{}, undecided("the deployment has %d ready Instances (%s), and the pinned name reaches them all, so the status the run reads and the replies it counts cannot be tied to one: no request was sent", len(ready), instanceNames(ready))
	}
	in := ready[0]
	// Every request names the deployment pinned to its Provider and ID (HBEP-3, Pinned names: model@<provider>/<12 hex>), so that it cannot be routed to another
	// deployment of the model's name or to a managed Provider that overflows to; the Provider is the label the controller put on the Instance, the ID the
	// Instance's own. An Instance that has neither in a well-formed shape ends the run before a request, since none could be pinned.
	provider := in.Labels[v1alpha1.LabelProvider]
	if !attachProviderRE.MatchString(provider) {
		return Started{}, undecided("the Instance carries no Provider label of a shape a request can be pinned to, so no request was sent")
	}
	id := string(in.Spec.DeploymentID)
	if !FullIDRE.MatchString(id) {
		return Started{}, undecided("the Instance carries no full deployment ID, so no request could be pinned to it and none was sent")
	}
	display := id[:12]
	// Another ready Instance of the model on this Provider and ID is reached by the same pinned name: no single Instance was found, so none is named as the one checked
	// (w.in stays unset until the Instance is decided), and the reason names every ready Instance the name reaches, the deployment's own included.
	if r := w.reaching(ctx, others, provider, display); len(r) > 0 {
		all := append(append([]v1alpha1.Instance(nil), ready...), r...)
		return Started{}, undecided("%d ready Instances (%s) have this Provider and deployment ID, the deployment's own (%s) and %d of another deployment of the same model or of none that can be read, so the pinned name reaches them all and the replies cannot be told from one Instance's: no request was sent", len(all), instanceNames(all), instanceNames(ready), len(r))
	}
	w.in = in
	w.provider, w.display = provider, display
	w.pinned = md.Spec.Model + "@" + provider + "/" + w.display
	sv := md.Spec.Source.Served
	maxLen, hasFlag := maxModelLenOf(sv)
	st := w.started(maxLen, hasFlag)
	st.Identity, w.idRecord = w.identity(ctx, in)
	if t := w.in.Status.ReadyTime; t != nil {
		st.ReadyAt = t.Time
	}
	ok, u := w.recompute(st.Identity, w.idRecord, w.templateOnce(ctx))
	if u != nil {
		u.Identity = &st.Identity
		return Started{}, u
	}
	w.recomputed = ok
	if w.spread {
		w.startLone(in, st.Identity, ok)
	}
	return st, nil
}

// templateOnce is the chat template's hash of the deployment's current spec, as recompute.go resolves it (the spec's own template, else the checkpoint's files from the
// Hub), read at most once whatever the number of Instances it is asked for: one Hub read per run, which HubReadCap bounds.
func (w *attachWorld) templateOnce(ctx context.Context) func() (string, error) {
	var (
		sha  string
		err  error
		done bool
	)
	return func() (string, error) {
		if !done {
			sha, err = templateSHA(ctx, w.md.Spec.Source.Served, w.templates)
			done = true
		}
		return sha, err
	}
}

// started is what Start gives once the Instance (or the Instances) it judges are decided: the pinned name, the engine and the flags.
func (w *attachWorld) started(maxLen int64, hasFlag bool) Started {
	sv := w.md.Spec.Source.Served
	if maxLen == 0 {
		w.logf("the deployment's flags ask for no max-model-len, or for one that is not a positive number")
	}
	return Started{Model: w.pinned, AskedMaxModelLen: maxLen, NoMaxModelLenFlag: !hasFlag, ToolNotApplicable: !toolFlagsOn(sv),
		Engine: EngineObs{Name: sv.Engine.Name, Version: sv.Engine.Version, ImageDigest: sv.Engine.ImageDigest}}
}

// recompute recomputes the deployment ID from the deployment's current serving spec, with the file list and accelerator class of the Instance's identity record (its
// data, as identity read it) and the template's hash that template gives (templateOnce: one Hub read per run), and compares it with the Instance's: true when they are the same; false, and no *Undecided, when there is no identity record to recompute
// from (that is a failure of the identity check, which the run goes on to make). Anything else is an *Undecided: the Instance may serve a spec the deployment no longer
// holds (a handover can leave that for a while), or the ID cannot be recomputed (the record cannot be read or holds no file list, the chat template cannot be read from the
// Hub). The caller puts the Instance's identity as read on it.
func (w *attachWorld) recompute(id Identity, record []byte, template func() (string, error)) (bool, *Undecided) {
	switch {
	case id.Unread:
		return false, undecided("the identity record could not be read, so the deployment ID cannot be recomputed from the deployment's current spec: no request was sent")
	case record == nil:
		// The identity record is not there (or the Instance names none): the identity check fails on that, whatever else it finds, and nothing can be recomputed
		// from it. The run goes on, and its requests judge the rest.
		return false, nil
	}
	got, err := recomputeWith(w.md.Spec.Source.Served, record, template)
	switch {
	case err != nil:
		return false, undecided("the deployment ID cannot be recomputed from the deployment's current spec (%v): no request was sent", err)
	case got != id.DeploymentID:
		return false, undecided("the Instance's deployment ID %s is not the %s that the deployment's current spec gives: the Instance serves a spec the deployment no longer holds, so no request was sent", id.DeploymentID, got)
	}
	return true, nil
}

// attachProviderRE is the shape of a Provider's name as a pinned name carries it: a name of Kubernetes' own kind, with no "/" or "@" or "#" in it.
var attachProviderRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)

// identity reads what the API holds of the Instance's deployment ID, as internal/alpha's liveRun.identityOf reads the same: the ID in its spec, its display form
// in the Instance's label, the identity record the spec names, and that record's own labels. The job's name in the queue, the Allocation's external name and its
// observed tag are the cluster's and the Allocation's, and are not read. A record that is not there leaves its fields empty, which the check fails; one that cannot
// be read for another reason leaves them empty and Unread, which the check leaves unknown. The record's data is returned beside it, nil when it was not read.
func (w *attachWorld) identity(ctx context.Context, in v1alpha1.Instance) (Identity, []byte) {
	o := Identity{Read: true, DeploymentID: string(in.Spec.DeploymentID), DisplayLabel: in.Labels[v1alpha1.LabelDeploymentID], IdentityRecord: in.Spec.IdentityRecord}
	if in.Spec.IdentityRecord == "" {
		return o, nil
	}
	var rec appsv1.ControllerRevision
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: in.Spec.IdentityRecord}, &rec); err != nil {
		w.logf("the identity record could not be read: %v", err)
		o.Unread = !apierrors.IsNotFound(err)
		return o, nil
	}
	o.RecordDisplayLabel, o.RecordKind = rec.Labels[v1alpha1.LabelDeploymentID], rec.Labels[v1alpha1.LabelRecord]
	return o, rec.Data.Raw
}

// Deployment is a copy of the ModelDeployment Start read.
func (w *attachWorld) Deployment() v1alpha1.ModelDeployment { return *w.md.DeepCopy() }

// Attached is the deployment attached to, the Instance, and what the run saw of its replies: the deployment ID each judged reply named in its header, and how
// many were not judged. It is valid once Start has returned or has refused, with what Start read before it did.
func (w *attachWorld) Attached() AttachObs {
	a := AttachObs{Target: w.ns + "/" + w.name, Model: w.model, Provider: w.provider, IDRecomputed: w.recomputed}
	if w.in.Name != "" {
		a.Instance, a.InstanceUID, a.DeploymentID = w.in.Namespace+"/"+w.in.Name, string(w.in.UID), string(w.in.Spec.DeploymentID)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, h := range w.replies {
		a.ReplyIDs = append(a.ReplyIDs, h.Get("Hpcburst-Deployment-Id"))
	}
	a.Unjudged, a.UnreadKV, a.UnreadRecord, a.UnreadThroughput = w.unjudged, w.unreadKV, w.unreadRecord, w.unreadThroughput
	return a
}

// judged says a response is judged: any HTTP response but a 401 or a 403 (the key refused), which says nothing of the deployment (HBEP-10, Operator checks).
func judged(status int) bool {
	return status != http.StatusUnauthorized && status != http.StatusForbidden
}

// keep records a response: the headers of a judged one, for the attribution count and the deployment-ID header leg; a response that is not judged only counts.
func (w *attachWorld) keep(status int, h http.Header) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !judged(status) {
		w.unjudged++
		return
	}
	w.replies = append(w.replies, h.Clone())
}

// noAnswer counts a request that got no HTTP response at all: a refused connection, a DNS or TLS failure, no headers within its bound.
func (w *attachWorld) noAnswer() {
	w.mu.Lock()
	w.unjudged++
	w.mu.Unlock()
}

// post sends one chat completion to the front: the run's one kind of request, a POST to attachChatPath with the client key as its bearer, and, when session is not
// empty, that session header (a run that judges more than one Instance; HBEP-5, Conversation key). The caller closes the body and calls cancel.
func (w *attachWorld) post(ctx context.Context, body, session string) (*http.Response, context.CancelFunc, error) {
	rctx, cancel := context.WithTimeout(ctx, AttachRequestCap)
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, w.front+attachChatPath, strings.NewReader(body))
	if err != nil {
		cancel()
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+w.key)
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set("X-Session-Id", session)
	}
	resp, err := w.hc.Do(req)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return resp, cancel, nil
}

// Chat sends one non-stream chat. Every reply that came is kept for the attribution count, as the rows' are, except one the key was refused for (keep).
func (w *attachWorld) Chat(ctx context.Context, body string) Reply {
	resp, cancel, err := w.post(ctx, body, "")
	if err != nil {
		w.logf("a request to the front got no answer")
		w.noAnswer()
		return Reply{NoAnswer: true}
	}
	defer cancel()
	defer resp.Body.Close()
	w.keep(resp.StatusCode, resp.Header)
	b, err := io.ReadAll(io.LimitReader(resp.Body, attachBodyMax))
	if err != nil {
		// The headers came, so the reply is judged on what came: a body that is cut is no chat completion.
		w.logf("a reply of the front was cut")
	}
	return Reply{Status: resp.StatusCode, Body: string(b)}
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
	resp, cancel, err := w.post(ctx, body, "")
	if err != nil {
		w.logf("the stream got no answer")
		w.noAnswer()
		return Stream{Opened: start, Ended: time.Now(), Error: "no reply", NoAnswer: true}
	}
	defer cancel()
	defer resp.Body.Close()
	w.keep(resp.StatusCode, resp.Header)
	return w.readStream(resp, start)
}

// readStream reads a stream's reply to its end: Stream's reading, for a stream that got an HTTP response.
func (w *attachWorld) readStream(resp *http.Response, start time.Time) Stream {
	if !judged(resp.StatusCode) {
		w.logf("the stream was refused")
		return Stream{ID: resp.Header.Get("Hpcburst-Request-Id"), Opened: start, Ended: time.Now(), NoAnswer: true}
	}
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

// instance is the Instance as the API holds it now. A failed read is the caller's to record, in the flag of the observation that read it.
func (w *attachWorld) instance(ctx context.Context) (v1alpha1.Instance, bool) {
	return w.instanceNamed(ctx, w.in.Name)
}

// instanceNamed is the Instance of that name, as the API holds it now.
func (w *attachWorld) instanceNamed(ctx context.Context, name string) (v1alpha1.Instance, bool) {
	var in v1alpha1.Instance
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: name}, &in); err != nil {
		w.logf("the Instance could not be read: %v", err)
		return v1alpha1.Instance{}, false
	}
	return in, true
}

// mark records, in the flag of one observation, whether that observation's own read failed: each call sets it, so a later call of another observation leaves it as it was.
func (w *attachWorld) mark(flag *bool, failed bool) {
	w.mu.Lock()
	*flag = failed
	w.mu.Unlock()
}

// Record reads the Instance's latest verification record, by the name its status holds.
func (w *attachWorld) Record(ctx context.Context) RecordObs {
	w.mark(&w.unreadRecord, false)
	r, unread := w.recordOf(ctx, w.in.Name)
	w.mark(&w.unreadRecord, unread)
	return r
}

// recordOf reads the latest verification record of the Instance of that name, by the name its status holds; unread says a read failed for a reason that says nothing
// of the object (the Instance's, which names the record, or the record's own, other than "not found").
func (w *attachWorld) recordOf(ctx context.Context, name string) (RecordObs, bool) {
	in, ok := w.instanceNamed(ctx, name)
	if !ok {
		return RecordObs{}, true // the record is named by the Instance's status, which could not be read
	}
	if in.Status.VerificationRecord == "" {
		w.logf("the Instance names no verification record")
		return RecordObs{}, false
	}
	var rec appsv1.ControllerRevision
	if err := w.get(ctx, client.ObjectKey{Namespace: w.ns, Name: in.Status.VerificationRecord}, &rec); err != nil {
		w.logf("the verification record could not be read: %v", err)
		return RecordObs{}, !apierrors.IsNotFound(err)
	}
	return RecordOf(rec.Data.Raw), false
}

// KVCacheTokens is the Instance's status.kvCacheTokens now: a service that has run for a while has reported it, so there is no wait for it.
func (w *attachWorld) KVCacheTokens(ctx context.Context) *int64 {
	in, ok := w.instance(ctx)
	w.mark(&w.unreadKV, !ok)
	if !ok {
		return nil
	}
	return in.Status.KVCacheTokens
}

// InstanceThroughput is the Instance's status.throughput now.
func (w *attachWorld) InstanceThroughput(ctx context.Context) *ThroughputObs {
	in, ok := w.instance(ctx)
	w.mark(&w.unreadThroughput, !ok) // information only: no check judges on it
	if !ok || in.Status.Throughput == nil {
		return nil
	}
	t := in.Status.Throughput
	return &ThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
}

// LoggedKV is not read in attach mode: the engine's log is on the cluster, which the run does not reach. The post says so.
func (w *attachWorld) LoggedKV(context.Context) (int64, bool) { return 0, false }

// End does nothing: the deployment is the service's, and it stays.
func (w *attachWorld) End(context.Context) error { return nil }

// Attribution counts the replies judged and those attributed to THE deployment attached to (AttributedToAttached): a reply that names another deployment, another
// Provider or another Instance, or that the front or a Provider emitted, is not attributed, so the check also shows the replies came from the deployment and
// the Instance whose status is posted. A reply that is not judged (Attached's Unjudged) is in neither count.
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
