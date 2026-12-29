package modelcheck

// The report of `hpcburst check` (HBEP-10, Operator checks): the deployment, the Instance, the full ID and the engine it checked, each check with its result, and
// the verdict with its reasons. Inspect makes it, from a deployment's name and a reader of its API, and the command prints it as text or as JSON.

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Verdict is the verdict of a report: pass, fail or unknown. Unknown is never a pass.
type Verdict string

const (
	VerdictPass    Verdict = "pass"
	VerdictFail    Verdict = "fail"
	VerdictUnknown Verdict = "unknown"
)

// ErrUsage is a setting the run refuses before it reads or sends anything: the deployment's name, the front's URL or the key. The command exits 2.
var ErrUsage = errors.New("usage")

// DeploymentRef is the deployment checked.
type DeploymentRef struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Model     string `json:"model,omitempty"`
}

// InstanceRef is the Instance checked: its name and UID, and the Provider it runs on.
type InstanceRef struct {
	Name     string `json:"name"`
	UID      string `json:"uid"`
	Provider string `json:"provider"`
}

// EngineRef is the engine the deployment pins: its version and image digest.
type EngineRef struct {
	Name        string `json:"name,omitempty"`
	Version     string `json:"version,omitempty"`
	ImageDigest string `json:"imageDigest,omitempty"`
}

// The names of two checks in a report: the spec's words (HBEP-10, Operator checks, "the deployment ID" and "the stream"), where a live row's post, which must not change,
// says "the deployment ID under its tag" and "the throughput stream". The other six are the same in both.
const (
	ReportIdentity = "the deployment ID"
	ReportStream   = "the stream"
)

// reportName is a check's name in a report.
func reportName(n string) string {
	switch n {
	case NameIdentity:
		return ReportIdentity
	case NameStream:
		return ReportStream
	}
	return n
}

// CheckResult is one check of a report, as it is in JSON: its name and result, its failures (an array, never null) and its facts. A check that is unknown
// carries its reasons at the start of its facts, "unknown: <reason>", since the failures are only what was judged on a real reply or on the API.
type CheckResult struct {
	Name     string   `json:"name"`
	Result   Result   `json:"result"`
	Failures []string `json:"failures"`
	Facts    string   `json:"facts"`
}

// Report is what `hpcburst check` reports. Instance and DeploymentID are left out when no single Instance was found.
//
// A run that judged more than one Instance (HBEP-10, Operator checks, amended 2026-12-29) leaves Instance out and holds Instances, each judged Instance with its own
// checks and verdict; its Checks are then each check's worst over the Instances and the run, each failure and reason naming its Instance or the run, and its DeploymentID
// is the one recomputed from the deployment's spec. LaterInstances, with one Instance judged or more, are the Instances of the deployment's own that became ready during
// the run and answered a request: listed, not judged; always present, empty when none.
type Report struct {
	Deployment   DeploymentRef `json:"deployment"`
	Instance     *InstanceRef  `json:"instance,omitempty"`
	DeploymentID string        `json:"deploymentID,omitempty"`
	Engine       EngineRef     `json:"engine"`
	Checks       []CheckResult `json:"checks"`
	Verdict      Verdict       `json:"verdict"`
	// Reasons are the failures of a fail verdict, or what makes an unknown one (a check that is unknown, a condition decided before any request).
	Reasons        []string         `json:"reasons,omitempty"`
	Instances      []InstanceReport `json:"instances,omitempty"`
	LaterInstances []LaterRef       `json:"laterInstances"`
}

// InstanceReport is one Instance of a run that judged more than one: its <namespace>/<name>, UID, Provider and full deployment ID, its checks (the eight, judged from the
// replies that named it and its own objects), and its verdict with its reasons (always present, empty for a pass).
type InstanceReport struct {
	Name         string        `json:"name"`
	UID          string        `json:"uid"`
	Provider     string        `json:"provider"`
	DeploymentID string        `json:"deploymentID"`
	Checks       []CheckResult `json:"checks"`
	Verdict      Verdict       `json:"verdict"`
	Reasons      []string      `json:"reasons"`
}

// LaterRef is an Instance of the deployment's own that was not ready when the run started and answered a request: <namespace>/<name> and its UID.
type LaterRef struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
}

// JudgeChecks is the verdict of a list of checks and of the conditions decided before any request (pre): FAIL when a check failed, and a failure wins over every
// unknown; UNKNOWN when none failed and a check is unknown or a condition holds; PASS when every check is ok, notApplicable or notRead. The reasons are the
// failures, or the unknown reasons, in the order of the checks, each once.
func JudgeChecks(cs []Check, pre []string) (Verdict, []string) {
	var failed, unknown []string
	for _, c := range cs {
		switch c.Result {
		case ResultFail:
			failed = append(failed, c.Failures()...)
		case ResultUnknown:
			unknown = append(unknown, c.Unknowns()...)
		}
	}
	switch {
	case len(failed) > 0:
		return VerdictFail, dedupe(failed)
	case len(pre) > 0 || len(unknown) > 0:
		return VerdictUnknown, dedupe(append(append([]string(nil), pre...), unknown...))
	}
	return VerdictPass, nil
}

// The shapes a printed reading must have: what the engine reports as a fingerprint, and a duration as Go writes it. A value of another shape is shown in words,
// never as it is: nothing the engine or the model wrote is echoed.
var (
	shownFingerprintRE = regexp.MustCompile(`^[A-Za-z0-9._:+=-]{1,80}$`)
	shownDurationRE    = regexp.MustCompile(`^[0-9a-zA-Z.µ]{1,24}$`)
)

func shown(v string, re *regexp.Regexp) string {
	switch {
	case v == "":
		return "(none)"
	case !re.MatchString(v):
		return "(present, of a shape that is not shown)"
	}
	return v
}

// readings are what a check measured, beside its own facts: the values a person wants next to the result, as information.
func readings(name string, o Obs) string {
	switch name {
	case NameFingerprint:
		return fmt.Sprintf("the text reply's system_fingerprint: %s; the verification record's (information, not compared): %s", shown(FingerprintOf(o.Text), shownFingerprintRE), shown(o.Record.Fingerprint, shownFingerprintRE))
	case NameKV:
		kv, flag := "unset", "absent"
		if o.KVCacheTokens != nil {
			kv = fmt.Sprint(*o.KVCacheTokens)
		}
		if !o.NoMaxModelLenFlag {
			flag = fmt.Sprint(o.AskedMaxModelLen)
		}
		return fmt.Sprintf("status.kvCacheTokens: %s; the deployment's max-model-len flag: %s; the verification record's maxModelLen: %d", kv, flag, o.Record.MaxModelLen)
	case NameStream:
		s := fmt.Sprintf("%d completion tokens of the %d asked, cut: %t; %.1f tokens/s from the client's first byte to the stream's end (information, no threshold)", o.Stream.Tokens, StreamTokens, o.Stream.CutBy != "", o.Stream.TokensPerSecond())
		if t := o.InstanceThroughput; t != nil {
			s += fmt.Sprintf("; the Instance's status.throughput: %s per output token and %s to the first token at %d sessions", shown(t.TimePerOutputToken, shownDurationRE), shown(t.TimeToFirstToken, shownDurationRE), t.TargetSessions)
		} else {
			s += "; the Instance's status.throughput: not reported"
		}
		return s
	}
	return ""
}

// render is a check as the report holds it: its facts, then what it measured, and for a check that is unknown its reasons first. A check that was not made
// (notApplicable) keeps its own words.
func render(c Check, o *Obs) CheckResult {
	r := CheckResult{Name: reportName(c.Name), Result: c.Result, Failures: c.Failures()}
	if r.Failures == nil {
		r.Failures = []string{}
	}
	var parts []string
	if u := c.Unknowns(); len(u) > 0 {
		parts = append(parts, "unknown: "+strings.Join(u, " | "))
	}
	if c.Facts != "" {
		parts = append(parts, c.Facts)
	}
	if o != nil && c.Result != ResultNotApplicable {
		if x := readings(c.Name, *o); x != "" {
			parts = append(parts, x)
		}
	}
	if c.NotRead != "" {
		parts = append(parts, "not read: "+c.NotRead)
	}
	r.Facts = strings.Join(parts, "; ")
	return r
}

// The two readings a check cannot make in this mode, listed as notRead (HBEP-10, Operator checks): never as passed.
var notReadChecks = []Check{
	{Name: "the engine's logged KV line", Result: ResultNotRead, Facts: "the engine's log is on the cluster, which this command does not reach"},
	{Name: "the staging the agent logged", Result: ResultNotRead, Facts: "the agent's log is on the cluster, which this command does not reach"},
}

// Inspection is what Inspect is given: the caller's API as a Reader (the command hands in nothing wider), the deployment, the front and its key, whether to
// send the two images, and a reader of the checkpoint's template files (nil reads none: a spec with no template of its own then leaves the ID unknown).
type Inspection struct {
	Reader    client.Reader
	Namespace string
	Name      string
	Front     string
	Key       string
	Images    bool
	Templates TemplateReader
	Logf      func(format string, args ...any)
	// Timeout is the run's deadline (the command's --timeout; a rider of 29 Dec 2026), from the run's first API read: a request in flight at it is cut, and the checks it
	// cuts are unknown, naming it. Zero is none: the run is then bounded by CheckWorstCase alone.
	Timeout time.Duration
}

// Inspect runs the checks against the deployment and reports. It returns ErrManaged for a managed deployment, and an error that matches ErrUsage for a setting it
// refuses before reading or sending anything. Everything else is a report: a condition decided before any request is an UNKNOWN verdict whose checks are
// unknown, "not run", with nothing sent.
func Inspect(ctx context.Context, in Inspection) (Report, error) {
	rep := Report{Deployment: DeploymentRef{Namespace: in.Namespace, Name: in.Name}, LaterInstances: []LaterRef{}}
	w, err := newAttachWorld(AttachConfig{Front: in.Front, Key: in.Key, Deployment: in.Namespace + "/" + in.Name, Templates: in.Templates, Logf: in.Logf, Spread: true}, in.Reader)
	if err != nil {
		return rep, fmt.Errorf("%w: %v", ErrUsage, err)
	}
	// The run starts here, not in Observe: the command's run is attach_spread.go's, with one Instance or more. With one, and no later Instance answering, it sends the
	// requests Observe's run sends, step for step, and judges them as it does.
	s := Settings{Images: in.Images, Logf: in.Logf}
	var (
		o  Obs
		so *SpreadObs
	)
	rctx, cancel := ctx, context.CancelFunc(func() {})
	if in.Timeout > 0 {
		rctx, cancel = context.WithTimeout(ctx, in.Timeout)
	}
	defer cancel()
	// What the run's end names when its context ended it: the deadline, or a cancel of the caller's own.
	cutBy := fmt.Sprintf("the run's deadline of %s (--timeout) passed", in.Timeout)
	cutRun := func() bool { return rctx.Err() != nil }
	st, err := w.Start(rctx)
	if err == nil {
		so = w.runSpread(rctx, st, s)
		so.CutBy = cutBy
		if ctx.Err() != nil {
			so.CutBy = "the run was cancelled"
		}
		o = Obs{AskedMaxModelLen: st.AskedMaxModelLen, NoMaxModelLenFlag: st.NoMaxModelLenFlag, ToolNotApplicable: st.ToolNotApplicable, Engine: st.Engine}
	}
	// A run whose checks the deadline cut says so beside them, in the verdict's reasons.
	var cutPre []string
	if so != nil && len(so.Cut) > 0 {
		cutPre = []string{so.CutBy + ", so the checks it cut are unknown"}
	}
	if errors.Is(err, ErrManaged) {
		return rep, ErrManaged
	}
	md := w.Deployment()
	a := w.Attached()
	rep.Deployment.Model = a.Model
	if sv := md.Spec.Source.Served; sv != nil {
		rep.Engine = EngineRef{Name: sv.Engine.Name, Version: sv.Engine.Version, ImageDigest: sv.Engine.ImageDigest}
	}
	if a.Instance != "" {
		rep.Instance = &InstanceRef{Name: a.Instance, UID: a.InstanceUID, Provider: a.Provider}
		rep.DeploymentID = a.DeploymentID
	}
	var (
		checks []Check
		pre    []string
		u      *Undecided
	)
	switch {
	case so != nil && so.lone():
		// One Instance judged: the report it always was, with the later Instances it heard from.
		x := so.Instances[0]
		rep.Instance = &InstanceRef{Name: x.Name, UID: x.UID, Provider: x.Provider}
		rep.DeploymentID = x.DeploymentID
		rep.LaterInstances = laterRefs(so)
		ro := x.readingsObs(o)
		for _, c := range JudgeLone(o, so, Options{Images: in.Images, ListNotApplicable: true}) {
			checks = append(checks, c)
			rep.Checks = append(rep.Checks, render(c, &ro))
		}
		checks = append(checks, notReadChecks...)
		for _, c := range notReadChecks {
			rep.Checks = append(rep.Checks, render(c, nil))
		}
		rep.Verdict, rep.Reasons = JudgeChecks(checks, cutPre)
		return rep, nil
	case so != nil:
		opt := Options{Images: in.Images, ListNotApplicable: true}
		each, worst := JudgeSpread(o, so, opt)
		for i, x := range so.Instances {
			ir := InstanceReport{Name: x.Name, UID: x.UID, Provider: x.Provider, DeploymentID: x.DeploymentID}
			ro := x.readingsObs(o)
			for _, c := range each[i] {
				ir.Checks = append(ir.Checks, render(c, &ro))
			}
			ir.Verdict, ir.Reasons = JudgeChecks(each[i], nil)
			if ir.Reasons == nil {
				ir.Reasons = []string{}
			}
			rep.Instances = append(rep.Instances, ir)
		}
		rep.LaterInstances = laterRefs(so)
		rep.DeploymentID = so.DeploymentID
		checks = append(worst, notReadChecks...)
		for _, c := range checks {
			rep.Checks = append(rep.Checks, render(c, nil))
		}
		rep.Verdict, rep.Reasons = JudgeChecks(checks, cutPre)
		return rep, nil
	case errors.As(err, &u):
		if cutRun() && ctx.Err() == nil {
			// A read the deadline cut said nothing of the deployment: the reason says what ended it.
			u.Reasons = append(u.Reasons, cutBy+" before any request was sent")
		}
		pre = u.Reasons
		checks = notRun(u, md.Spec.Source.Served != nil && !toolFlagsOn(md.Spec.Source.Served), in.Images)
	case err != nil:
		// Run has no other error to give a world like this; if it ever does, it is not a pass.
		pre = []string{"the run broke: " + err.Error()}
		checks = notRun(&Undecided{Reasons: pre}, false, in.Images)
	default:
		checks = Checks(o, Options{Images: in.Images, ListNotApplicable: true})
		for i := range checks {
			rep.Checks = append(rep.Checks, render(checks[i], &o))
		}
		checks = append(checks, notReadChecks...)
		for _, c := range notReadChecks {
			rep.Checks = append(rep.Checks, render(c, nil))
		}
		rep.Verdict, rep.Reasons = JudgeChecks(checks, nil)
		return rep, nil
	}
	for _, c := range checks {
		rep.Checks = append(rep.Checks, render(c, nil))
	}
	rep.Verdict, rep.Reasons = JudgeChecks(checks, pre)
	return rep, nil
}

// laterRefs are the later Instances a run heard from, as the report lists them: an empty list when none.
func laterRefs(so *SpreadObs) []LaterRef {
	out := []LaterRef{}
	for _, l := range so.Later {
		out = append(out, LaterRef{Name: l.Name, UID: l.UID})
	}
	return out
}

// notRun is the list of checks of a run that decided, before any request, that it cannot judge the deployment (u): every check that applies is unknown,
// "not run", and the identity check also holds the legs the API settles when the run got as far as the Instance's identity: a leg that fails is a failure,
// and wins over the unknown. noTool says the deployment's flags do not turn on auto tool choice, and images that --images was given.
func notRun(u *Undecided, noTool, images bool) []Check {
	notRunFindings := func() []Finding {
		var fs []Finding
		for _, r := range u.Reasons {
			fs = append(fs, Finding{Text: "not run: " + r, Unknown: true})
		}
		return fs
	}
	var cs []Check
	idf := notRunFindings()
	if u.Identity != nil {
		idf = append(failing(IdentityIDChecks(*u.Identity)...), idf...)
	}
	var each []Finding
	for _, n := range u.Each {
		for _, f := range IdentityIDChecks(n.Identity) {
			each = append(each, Finding{Text: n.Name + ": " + f})
		}
	}
	idf = append(each, idf...)
	idc := NewCheck(NameIdentity, idf, "")
	idc.NotRead = IdentityNotRead
	cs = append(cs, idc, NewCheck(NameText, notRunFindings(), ""))
	if noTool {
		cs = append(cs, Check{Name: NameTool, Result: ResultNotApplicable, Facts: "the deployment's flags do not turn on auto tool choice (enable-auto-tool-choice true with a tool-call-parser)"})
	} else {
		cs = append(cs, NewCheck(NameTool, notRunFindings(), ""))
	}
	if images {
		cs = append(cs, NewCheck(NameImage, notRunFindings(), ""))
	} else {
		cs = append(cs, Check{Name: NameImage, Result: ResultNotApplicable, Facts: "the image check is made only with --images"})
	}
	for _, n := range []string{NameFingerprint, NameKV, NameStream, NameAttribution} {
		cs = append(cs, NewCheck(n, notRunFindings(), ""))
	}
	return append(cs, notReadChecks...)
}
