package alpha

// The Sano model rows of issue #735 (the science agent's ruling of 16 Dec 2026, on the owner's direction): a model of our own served on Sano's gpu
// partition through the agent path, in direct mode, each proven by ONE live row of one small flow, family modelserve (internal/modelcheck's run.go), where the serve row
// of sano.go proves the 7B with a 7,000-token stream, a worker restart and a mandatory warm start. A model row has none of those:
//
//   - the checks are the model's own: the arithmetic answer in message.content, a real tool call through the parser, and, on a model that takes images,
//     the colour of two images (the answer must depend on the image); the engine's own number for max-model-len and its KV cache against the example's;
//     a stream of exactly the tokens asked; the deployment ID under its tag; attribution on every response;
//   - a cold start is no NOT RUN: the staging the agent logged (the image, the checkpoint's files) is read from the agent's own log and posted as
//     information, never judged;
//   - the example's own max-model-len stays (Row.KeepMaxModelLen); the other rows run at 32768.
//
// A new model is one Row constructor here, its example, and the table lines that name the row (hack/live-checks.sh, hack/livechecks); the flow, the
// verdict and the post take no model's name.
//
// The checks themselves, the requests and the sequencer are internal/modelcheck's, which the command `hpcburst check` also calls: this file is what is the
// rows' own, the observation of a run that started its own job, its verdict (the cluster's record of the jobs, beside the checks) and its post.

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The model rows' names, the one place they are written (the science agent may rename them): every other place, the script's tables and the hand lists of
// hack/livechecks, holds these strings, so a rename is a search and replace.
const (
	SanoModelNanbeigeName = "alpha-sano-model-nanbeige"
	SanoModelInklingName  = "alpha-sano-model-inkling"
	// SanoModelAttachName is the attach-mode row (sanomodel_attach.go, over internal/modelcheck's attach.go): the same checks against a live service deployment, read-only. It is a local
	// row of hack/live-checks.sh with no job of its own, so it is in no registry of rows and no cluster table: only the script's LIVE TESTS table,
	// its settings and hack/livechecks name it.
	SanoModelAttachName = "alpha-sano-model-attach"
)

// The examples the rows serve.
const (
	SanoNanbeigeDeployment = "modeldeployment-sano-nanbeige43-3b.yaml"
	SanoInklingDeployment  = "modeldeployment-sano-inkling-2-mini.yaml"
)

// sanoModelRow is a model row: one job of one A100 on Sano, the shortest lease the profile's clock allows (the run ends well before it, by deleting its
// deployment), the serve row's budget, the issue #735, the Provider's own staging directory, and the example's own max-model-len.
func sanoModelRow(name, deployment string, images bool) Row {
	return Row{Name: name, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: MinLease(), Budget: 150 * time.Minute, MostJobs: 1,
		PostsTo: "#735", Deployment: deployment, ProviderStaging: true, KeepMaxModelLen: true, ImageCheck: images}
}

// SanoModelNanbeigeRow is Nanbeige4.3-3B on vLLM v0.35.0: a reasoning model with tool calls.
func SanoModelNanbeigeRow() Row {
	return sanoModelRow(SanoModelNanbeigeName, SanoNanbeigeDeployment, false)
}

// SanoModelInklingRow is Inkling-2-Mini on vLLM v0.35.0: a reasoning model with tool calls that also takes images.
func SanoModelInklingRow() Row {
	return sanoModelRow(SanoModelInklingName, SanoInklingDeployment, true)
}

// SanoModelRows are the model rows, in the order the registry runs them (rows.go). A model is one constructor above and one line here and in rows.go; the flow,
// the verdict and the post take no model's name, and TestEverySanoModelRowIsRegisteredAndHasItsTypedFacts holds the lists together.
func SanoModelRows() []Row { return []Row{SanoModelNanbeigeRow(), SanoModelInklingRow()} }

// SanoModelAttachRow is the attach-mode row as a value for the verdict and the post (Name, PostsTo and the image check): never in the registry of rows, since
// it has no cluster, no job and no lease. images says the deployment attached to takes images (LIVE_ATTACH_IMAGE_CHECK).
func SanoModelAttachRow(images bool) Row {
	return Row{Name: SanoModelAttachName, PostsTo: "#735", ImageCheck: images}
}

// IsSanoModel says a row is a model row of this file; the dispatch of Run, WorstCase and the dry steps takes it with the other names.
func IsSanoModel(name string) bool {
	for _, r := range SanoModelRows() {
		if r.Name == name {
			return true
		}
	}
	return false
}

// ModelServeObs is a run of a model row (RunModelServe): the checks' observation (modelcheck.Obs, whose fields it holds) and what only a row that started its
// own job has: the jobs' tags, the deployment as the API held it, the drain start, the deployment ID under its tag, and the staging the agent logged. Its
// Identity shadows the Obs's own: the row's holds the job's name and the Allocation's tag as well, and the checks are made over its ID legs (judged).
type ModelServeObs struct {
	modelcheck.Obs
	Tags       []string       `json:"tags"`
	Deployment DeploymentSpec `json:"deployment"`
	// DrainStart is the Instance's drain start, from its recorded lease end.
	DrainStart time.Time `json:"drainStart"`
	// Identity is the deployment ID under its tag.
	Identity IdentityObs `json:"identity"`
	// Staging is the agent's own log of the job (ParseAgentLog): the staging it logged, posted and never judged.
	Staging WarmObs `json:"staging"`
}

// judged is the observation the checks read: the Obs, with the ID legs of the row's identity.
func (o ModelServeObs) judged() modelcheck.Obs {
	c := o.Obs
	c.Identity = o.Identity.core()
	return c
}

// ModelRowObs is what a row's world keeps beside the checks' seam, for the row's own judgement: the deployment as the API held it, the drain start, the
// deployment ID under its tag and the staging the agent logged.
type ModelRowObs struct {
	Deployment DeploymentSpec
	DrainStart time.Time
	Identity   IdentityObs
	Staging    WarmObs
}

// ModelWorld is a row's world: the seam of the sequencer (modelcheck.World, whose Start returns the Identity's ID legs and whose End reads the staging, then ends
// the deployment) and what the row keeps beside it, which RunModelServe takes once the run is over.
type ModelWorld interface {
	modelcheck.World
	Row() ModelRowObs
}

// RunModelServe runs the flow of modelcheck.Run over a row's world and joins what the world kept to what the run saw. It judges nothing (VerifyModelServe does).
func RunModelServe(ctx context.Context, w ModelWorld, s modelcheck.Settings) (ModelServeObs, error) {
	o, err := modelcheck.Run(ctx, w, s)
	r := w.Row()
	return ModelServeObs{Obs: o, Deployment: r.Deployment, DrainStart: r.DrainStart, Identity: r.Identity, Staging: r.Staging}, err
}

// modelChecks are the flow's checks that read the observation alone (the cluster's record of the jobs is VerifyModelServe's): modelcheck's, with the row's
// identity check, which also reads the job's name under its tag. An attach-mode run (o.Attach set) makes every check of the rows', and its identity check is
// modelcheck's own (the ID legs over what the API and the replies show; the job's name in the cluster's queue and the Allocation's tag are not read).
func modelChecks(row Row, o ModelServeObs) []modelcheck.Check {
	opt := modelcheck.Options{Images: row.ImageCheck}
	if o.Attach == nil {
		f := identityChecks(o.Identity)
		c := modelcheck.NewFailureCheck(modelcheck.NameIdentity, f, passWord(len(f) == 0))
		opt.Identity = &c
	}
	return modelcheck.Checks(o.judged(), opt)
}

// VerifyModelServe judges a model row.
//
//	HBEP-3, Graduation criteria and Allocation and job identity: the deployment ID under its tag.
//	HBEP-5, Graduation criteria and Test plan ("Attribution"): every response attributed.
//	HBEP-7, The KV cache size and The verification record: the engine serves the max-model-len the example asks, and reports its KV cache.
//
// The text, tool, image, fingerprint and throughput checks are the row's own (the science agent's ruling on #735, 16 Dec 2026).
func VerifyModelServe(row Row, o ModelServeObs, jobs []provider.Job) []string {
	var f []string
	f = append(f, deploymentChecks(row, o.Deployment)...)
	lf, _ := ledgerChecks(row, o.Tags, jobs)
	f = append(f, lf...)
	f = append(f, tagCountChecks(row, o.Tags, "the row makes exactly one Allocation")...)
	if o.ReadyAt.IsZero() {
		f = append(f, "the Instance was not seen ready")
	}
	for _, c := range modelChecks(row, o) {
		f = append(f, c.Problems()...)
	}
	return dedupe(f)
}

// VerifyModelAttach judges an attach-mode run (RunModelAttach): the model checks of the rows (modelChecks, the same code) and that the Instance was seen
// ready. It judges none of what a row's own job leaves in the cluster (the deployment's shape, the ledger, the tags, the job seen ended): an attach-mode
// run has no job of its own. Its identity check is not read (modelChecks), which is no failure.
func VerifyModelAttach(row Row, o ModelServeObs) []string {
	if o.Attach == nil {
		return []string{"the run is not an attach-mode run, so it is not judged as one"}
	}
	var f []string
	if o.ReadyAt.IsZero() {
		f = append(f, "the Instance was not seen ready")
	}
	for _, c := range modelChecks(row, o) {
		f = append(f, c.Problems()...)
	}
	return dedupe(f)
}

// SaveModelAttach judges an attach-mode run (VerifyModelAttach), writes its record and its text to post into the recorder's directory, and returns the
// failures. The text is written whatever the verdict, as a row's is.
func SaveModelAttach(rec *Recorder, row Row, o ModelServeObs) ([]string, error) {
	failures := VerifyModelAttach(row, o)
	verdict := "pass"
	if len(failures) > 0 {
		verdict = "fail"
	}
	if err := rec.SaveJSON(RecordFile, map[string]any{
		"row": row.Name, "mode": "attach", "verdict": verdict, "failures": failures, "observation": o, "finished": time.Now().UTC().Format(time.RFC3339),
	}); err != nil {
		return failures, fmt.Errorf("the record could not be written: %w", err)
	}
	if err := rec.SaveText(PostsFile, modelAttachPost(row, o, failures)); err != nil {
		return failures, fmt.Errorf("the text to post could not be written: %w", err)
	}
	return failures, nil
}

// The shapes a posted value must have: what vLLM reports as a version, an image digest, a system_fingerprint, and a duration as Go writes it. A value of
// another shape is posted as such, in words: no text the engine or the model wrote goes into a post (a post is public).
var (
	modelDigestRE      = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	modelFingerprintRE = regexp.MustCompile(`^[A-Za-z0-9._:+=-]{1,80}$`)
	modelDurationRE    = regexp.MustCompile(`^[0-9a-zA-Z.µ]{1,24}$`)
)

// postable is a value as the text may carry it: itself when it has the shape, else words that say what it is.
func postable(v string, re *regexp.Regexp) string {
	switch {
	case v == "":
		return "(none)"
	case !re.MatchString(v):
		return "(present, of a shape that is not posted)"
	}
	return v
}

// stagingLine is the staging the agent logged for the job, from its own log: counts of its lines by kind, never a line, since a line can hold a path. It is
// information and no check: a cold start, where the image is built and the checkpoint downloaded, shows few of the lines a warm one does.
func stagingLine(w WarmObs) string {
	head := "- the staging the agent logged, from its own log (information, not a check): "
	if !w.LogRead {
		return head + "not read: the agent's log was not read\n"
	}
	var verified, byAnother, built, failed int
	named := map[string]bool{}
	for _, l := range w.Log {
		switch l.Kind {
		case LineImage:
			switch l.Reason {
			case StagedAlreadyVerified:
				verified++
			case StagedByAnother:
				byAnother++
			}
		case LineBuild:
			built++
		case LineStageFailed, LineFailedCheck:
			failed++
		case LineFile:
			for _, t := range l.Tokens {
				named[t] = true
			}
		}
	}
	present := 0
	for _, f := range w.Files {
		if named[f] {
			present++
		}
	}
	return fmt.Sprintf("%sthe image %q: %d, %q: %d, build lines: %d; checkpoint files %q: %d of the %d expected; failed staging attempts: %d\n%s",
		head, StagedAlreadyVerified, verified, StagedByAnother, byAnother, built, StagedPresentMatching, present, len(w.Files), failed, rehashLine("the job", w))
}

// modelEngineLine is the engine the deployment pins (spec.source.served.engine), as the run read it, next to the verification record's version. what names
// the deployment: a row's own is "the example", an attach-mode run's "the deployment".
func modelEngineLine(what string, o ModelServeObs) string {
	return fmt.Sprintf("- the engine %s pins (spec.source.served.engine): %s %s, image digest %s; the verification record's engineVersion: %s\n",
		what, o.Engine.Name, postable(o.Engine.Version, engineVersionRE), postable(o.Engine.ImageDigest, modelDigestRE), postable(o.Record.EngineVersion, engineVersionRE))
}

// modelCheckLine is one check's line of the text to post: its verdict, its measured values, and for the checks that have them the readings beside it. fp is
// the text reply's system_fingerprint. An attach-mode run (o.Attach) says what it did not read in its own words, and names the deployment's flag where a
// row names its example's.
func modelCheckLine(c modelcheck.Check, o ModelServeObs, fp string) string {
	attach := o.Attach != nil
	verdict := "ok"
	switch {
	case c.Result == modelcheck.ResultNotApplicable:
		verdict = "not applicable"
	case len(c.Problems()) > 0: // a row made the deployment itself: an answer it did not get is a failure there, as it always was
		verdict = "FAILED"
	}
	line := fmt.Sprintf("- %s: %s", c.Name, verdict)
	if c.Facts != "" {
		line += "; " + c.Facts
	}
	switch c.Name {
	case modelcheck.NameFingerprint:
		line += fmt.Sprintf("; the text reply's system_fingerprint: %s; the verification record's: %s", postable(fp, modelFingerprintRE), postable(o.Record.Fingerprint, modelFingerprintRE))
	case modelcheck.NameKV:
		kv := "unset"
		if o.KVCacheTokens != nil {
			kv = fmt.Sprint(*o.KVCacheTokens)
		}
		flag, logged := "the example's max-model-len", "not read"
		switch {
		case attach:
			flag, logged = "the deployment's max-model-len flag", "not read (attach mode)"
		case o.LoggedKVRead:
			logged = fmt.Sprint(o.LoggedKV)
		}
		asked := fmt.Sprint(o.AskedMaxModelLen)
		if o.NoMaxModelLenFlag {
			asked = "absent, so the engine's own context, the verification record's maxModelLen, is the bound"
		}
		line += fmt.Sprintf("; status.kvCacheTokens: %s; %s: %s; the verification record's maxModelLen: %d; the engine's logged \"GPU KV cache size\" (information): %s",
			kv, flag, asked, o.Record.MaxModelLen, logged)
		if !attach || o.LoggedKVRead {
			line += " tokens"
		}
	case modelcheck.NameStream:
		source := "from the front's usage record"
		if attach {
			source = "from the client's first byte to the stream's end, as this run read it"
		}
		line += fmt.Sprintf("; %d completion tokens of the %d asked, cut: %t; %.1f tokens/s %s (information, no threshold)", o.Stream.Tokens, modelcheck.StreamTokens,
			o.Stream.CutBy != "", o.Stream.TokensPerSecond(), source)
		if t := o.InstanceThroughput; t != nil {
			line += fmt.Sprintf("; the Instance's status.throughput: %s per output token and %s to the first token at %d sessions", postable(t.TimePerOutputToken, modelDurationRE),
				postable(t.TimeToFirstToken, modelDurationRE), t.TargetSessions)
		} else {
			line += "; the Instance's status.throughput: not reported"
		}
	}
	if c.NotRead != "" {
		line += "; not read (attach mode): " + c.NotRead
	}
	return line + "\n"
}

// modelServePost is a model row's text to post: the verdict line, then one line per check with its measured values, the engine, the KV cache, the
// throughput and the staging the agent logged. A cold start is no NOT RUN: it is the staging line.
func modelServePost(row Row, o ModelServeObs, failures []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s\n", verdictLine(row, failures), deploymentLine(o.Deployment))
	b.WriteString(modelEngineLine("the example", o))
	fp := modelcheck.FingerprintOf(o.Text)
	for _, c := range modelChecks(row, o) {
		b.WriteString(modelCheckLine(c, o, fp))
	}
	b.WriteString(stagingLine(o.Staging))
	return b.String()
}

// modelAttachPost is an attach-mode run's text to post. Its first lines say what it is: an attach-mode run against a live deployment, which it names with
// its model, the service's commit and the commit the check ran from, with no job of its own and nothing created, changed or deleted. It then holds the
// rows' own lines, and says in so many words what it did not read: the job's name and the Allocation's tag of the identity check, the engine's logged KV size and the staging. No text
// the model wrote reaches it: every value is posted by its shape (postable).
func modelAttachPost(row Row, o ModelServeObs, failures []string) string {
	a := o.Attach
	if a == nil {
		a = &modelcheck.AttachObs{}
	}
	var b strings.Builder
	first, rest, _ := strings.Cut(verdictLine(row, failures), "\n")
	b.WriteString(first + "; an attach-mode run against a live deployment\n")
	if rest != "" {
		b.WriteString(rest + "\n")
	}
	fmt.Fprintf(&b, "- the deployment checked: %s; the model: %s; every request named the deployment pinned to its Provider and ID; the run has no job of its own, and nothing was created, changed or deleted\n",
		postable(a.Target, modelcheck.TargetRE), postable(a.Model, modelcheck.ModelNameRE))
	ran := postable(a.CheckCommit, modelcheck.CommitRE)
	if a.CheckDirty {
		ran += " with uncommitted changes to tracked files"
	}
	fmt.Fprintf(&b, "- the service runs from commit %s; this check ran from commit %s\n", postable(a.ServiceCommit, modelcheck.CommitRE), ran)
	b.WriteString(modelEngineLine("the deployment", o))
	fp := modelcheck.FingerprintOf(o.Text)
	for _, c := range modelChecks(row, o) {
		b.WriteString(modelCheckLine(c, o, fp))
	}
	b.WriteString("- the staging the agent logged and the checkpoint's rehash (information, not checks): not read (attach mode)\n")
	return b.String()
}
