package modelcheck

// What a run saw, and what the checks make of it. Every type is plain data with JSON tags, because the live rows write their observation to a private record.

import (
	"encoding/json"
	"regexp"
	"time"
)

// The shapes the checks and the posts rely on: a deployment ID in full (HBEP-3: 64 lowercase hex characters) and in its display form (HBEP-5, Attribution
// headers: 12 hex characters), and the shapes an attach-mode run's posted values must have: the deployment as <namespace>/<name> in DNS-1123 form, the model
// name as the API holds it (a name with a slash, as LLMLab's are), and a commit in hex.
var (
	FullIDRE    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	DisplayIDRE = regexp.MustCompile(`^[0-9a-f]{12}$`)
	TargetRE    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?/[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)
	ModelNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/+-]{0,255}$`)
	CommitRE    = regexp.MustCompile(`^[0-9a-f]{7,40}$`)
)

// Reply is one non-stream chat as the front answered it: its status and its body, as they came. The verdict reads the body itself, so that a fake in the
// dry run cannot have a field set that the body does not hold. NoAnswer: the request got no answer (a transport error or a timeout).
type Reply struct {
	NoAnswer bool   `json:"noAnswer,omitempty"`
	Status   int    `json:"status"`
	Body     string `json:"body"`
}

// ImageObs is one image request: the colour the image was made of (the word the answer must hold) and the reply.
type ImageObs struct {
	Colour string `json:"colour"`
	Reply  Reply  `json:"reply"`
}

// EngineObs is the engine the example pins (spec.source.served.engine), as the run's deployment held it.
type EngineObs struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	ImageDigest string `json:"imageDigest"`
}

// RecordObs is the Instance's latest verification record's data (HBEP-7; internal/lifecycle/judge.go: fingerprint, engineVersion and maxModelLen).
// Read says the record was read; a maxModelLen the record does not hold is 0.
type RecordObs struct {
	Read          bool   `json:"read"`
	Fingerprint   string `json:"fingerprint"`
	EngineVersion string `json:"engineVersion"`
	MaxModelLen   int64  `json:"maxModelLen"`
}

// RecordOf reads a verification record's data: false for a record that is not JSON.
func RecordOf(raw []byte) RecordObs {
	var d struct {
		Fingerprint   string `json:"fingerprint"`
		EngineVersion string `json:"engineVersion"`
		MaxModelLen   int64  `json:"maxModelLen"`
	}
	if json.Unmarshal(raw, &d) != nil {
		return RecordObs{}
	}
	return RecordObs{Read: true, Fingerprint: d.Fingerprint, EngineVersion: d.EngineVersion, MaxModelLen: d.MaxModelLen}
}

// ThroughputObs is the Instance's status.throughput (the last warm-up round): information, with no threshold.
type ThroughputObs struct {
	TimePerOutputToken string `json:"timePerOutputToken"`
	TimeToFirstToken   string `json:"timeToFirstToken"`
	TargetSessions     int32  `json:"targetSessions"`
}

// Stream is the throughput stream as the run saw it: when it opened and ended, whether it finished by its endpoint's completion rule (HBEP-5, Contract), what
// cut it (HBEP-5, Errors: cutBy; empty when none did), the error code the front answered with, and the completion tokens it delivered.
type Stream struct {
	ID       string    `json:"id"`
	Opened   time.Time `json:"opened"`
	Ended    time.Time `json:"ended"`
	Complete bool      `json:"complete"`
	CutBy    string    `json:"cutBy,omitempty"`
	Error    string    `json:"error,omitempty"`
	Tokens   int       `json:"tokens,omitempty"`
	// NoAnswer says the request got no HTTP response at all, or was answered 401 or 403 (the key refused): the stream is not judged, and the check is unknown.
	// Only the attach-mode world sets it; a live row's world has the front's own record of its stream.
	NoAnswer bool `json:"noAnswer,omitempty"`
}

// TokensPerSecond is the rate the stream delivered tokens at; zero for a stream with no length.
func (s Stream) TokensPerSecond() float64 {
	d := s.Ended.Sub(s.Opened).Seconds()
	if d <= 0 {
		return 0
	}
	return float64(s.Tokens) / d
}

// Identity is the Instance's deployment ID as the API holds it (HBEP-3): each field a read, never a judgement. Read says the run read it at all. DeploymentID is
// the Instance's spec.deploymentID, DisplayLabel its deployment-ID label and IdentityRecord the record it names; RecordDisplayLabel and RecordKind are that
// record's deployment-ID and record labels ("" when it could not be read).
type Identity struct {
	Read               bool   `json:"read"`
	DeploymentID       string `json:"deploymentID"`
	DisplayLabel       string `json:"displayLabel"`
	IdentityRecord     string `json:"identityRecord"`
	RecordDisplayLabel string `json:"recordDisplayLabel"`
	RecordKind         string `json:"recordKind"`
	// Unread says the identity record could not be read for a reason that says nothing of the record (an API error that is no "not found"): the legs that
	// need it are unknown, not failed. A record that is not there is read as one that is missing, which fails.
	Unread bool `json:"unread,omitempty"`
}

// Obs is what a run saw, which Checks judge: the Instance became ready, its deployment ID, the engine the deployment pins and the max-model-len it asked the
// engine for, the replies of the requests, the verification record's data, the Instance's status, the stream, and the responses kept with those that carried
// HBEP-5's attribution headers.
type Obs struct {
	// ReadyAt is when the Instance became ready; zero when it was not seen ready.
	ReadyAt time.Time `json:"readyAt"`
	// Identity is the deployment ID as the API holds it.
	Identity Identity `json:"identity"`
	// Engine is what the deployment pins, and AskedMaxModelLen the max-model-len it asked the engine for.
	Engine           EngineObs `json:"engine"`
	AskedMaxModelLen int64     `json:"askedMaxModelLen"`
	// Text, Tool and Images are the requests' replies, as they came.
	Text   Reply      `json:"text"`
	Tool   Reply      `json:"tool"`
	Images []ImageObs `json:"images,omitempty"`
	// Record is the verification record's data. KVCacheTokens is the Instance's status.kvCacheTokens, nil while unset; LoggedKV the engine's logged "GPU KV
	// cache size" in tokens, read from its log, and LoggedKVRead says it was read.
	Record        RecordObs `json:"record"`
	KVCacheTokens *int64    `json:"kvCacheTokens,omitempty"`
	LoggedKV      int64     `json:"loggedKV,omitempty"`
	LoggedKVRead  bool      `json:"loggedKVRead"`
	// Stream is the throughput stream; InstanceThroughput the Instance's status.throughput, nil while unset.
	Stream             Stream         `json:"stream"`
	InstanceThroughput *ThroughputObs `json:"instanceThroughput,omitempty"`
	// Responses counts the responses the run kept; Attributed those that carried HBEP-5's attribution headers.
	Responses  int `json:"responses"`
	Attributed int `json:"attributed"`
	// ToolNotApplicable says the deployment's flags do not turn on auto tool choice (enable-auto-tool-choice with a tool-call-parser): the tool request is not
	// sent and the tool check is notApplicable. A live row's deployment always has them, and its world never sets it.
	ToolNotApplicable bool `json:"toolNotApplicable,omitempty"`
	// NoMaxModelLenFlag says the deployment has no max-model-len flag at all (a flag that is not a positive number is another matter: AskedMaxModelLen 0
	// with this false fails the KV check, as it always did): the KV check then holds status.kvCacheTokens to the verification record's maxModelLen.
	NoMaxModelLenFlag bool `json:"noMaxModelLenFlag,omitempty"`
	// Attach is set on an attach-mode run alone (RunAttach): what it attached to. The rows that start their own job leave it nil.
	Attach *AttachObs `json:"attach,omitempty"`
}

// AttachObs is what an attach-mode run attached to, beside the observation the flow made (Obs.Attach).
type AttachObs struct {
	// Target is the deployment attached to, <namespace>/<name>, as the operator named it.
	Target string `json:"target"`
	// Model is the deployment's spec.model: the name the requests asked for.
	Model string `json:"model"`
	// ServiceCommit is the commit the service runs from, as the operator gave it; CheckCommit is the commit this check ran from, and CheckDirty says
	// its tree held uncommitted changes to tracked files.
	ServiceCommit string `json:"serviceCommit"`
	CheckCommit   string `json:"checkCommit"`
	CheckDirty    bool   `json:"checkDirty,omitempty"`
	// ReplyIDs are the Hpcburst-Deployment-Id headers of the replies the run judged, in order, "" for a reply with none: the deployment ID each reply names.
	ReplyIDs []string `json:"replyIDs,omitempty"`
	// Unjudged counts the replies that are not judged: a request with no HTTP response at all, or one answered 401 or 403. The checks that need them are
	// unknown, never failed.
	Unjudged int `json:"unjudged,omitempty"`
	// Instance is the Instance attached to, <namespace>/<name>, with its UID and its Provider: what every reply must name.
	Instance     string `json:"instance,omitempty"`
	InstanceUID  string `json:"instanceUID,omitempty"`
	Provider     string `json:"provider,omitempty"`
	DeploymentID string `json:"deploymentID,omitempty"`
	// IDRecomputed says the deployment ID was recomputed from the deployment's current serving spec and equals the Instance's.
	IDRecomputed bool `json:"idRecomputed,omitempty"`
	// UnreadKV, UnreadRecord and UnreadThroughput say that the observation's OWN read failed, for a reason that says nothing of the object (not "not found"): the
	// Instance's status as the KV read saw it, the verification record, and the Instance's status as the throughput read saw it. Each is that observation's alone, so a
	// later read that fails cannot hide what an earlier one showed. The KV check is unknown on an unread KV status or record, never on an unread throughput.
	UnreadKV         bool `json:"unreadKV,omitempty"`
	UnreadRecord     bool `json:"unreadRecord,omitempty"`
	UnreadThroughput bool `json:"unreadThroughput,omitempty"`
}

// Result is a check's result, the same five words in a post, in the command's text and in its JSON (HBEP-10, Operator checks).
type Result string

const (
	// ResultOK: the check was made and holds.
	ResultOK Result = "ok"
	// ResultFail: the check was judged on a real reply, or on what the API holds, and does not hold.
	ResultFail Result = "fail"
	// ResultUnknown: no failure was found, and the check cannot be judged: a request with no HTTP response at all, or answered 401 or 403, or an API read that
	// failed. Never a pass.
	ResultUnknown Result = "unknown"
	// ResultNotApplicable: the deployment is not one the check is for (no tool flags, no --images).
	ResultNotApplicable Result = "notApplicable"
	// ResultNotRead: what the check would read is not readable in this mode; it is never a pass.
	ResultNotRead Result = "notRead"
)

// Finding is one thing a check found: a failure judged on a real reply or on what the API holds, or, with Unknown set, the reason the check cannot be judged.
// The words are the check's own: a live row, which made the deployment itself, counts an unknown as the failure it always was, with the same words.
type Finding struct {
	Text    string
	Unknown bool
}

// Check is one check of the flow: its name in the text to post, its result, what it found in the order it found it, and the values it measured. NotRead, when
// set, says what part of the check was not read, which is posted as "not read (attach mode)" beside the rest and is no failure (an attach-mode run alone has it,
// for the identity check).
type Check struct {
	Name     string
	Result   Result
	Findings []Finding
	Facts    string
	NotRead  string
}

// Failures are the findings that are failures.
func (c Check) Failures() []string {
	var out []string
	for _, f := range c.Findings {
		if !f.Unknown {
			out = append(out, f.Text)
		}
	}
	return out
}

// Unknowns are the reasons the check cannot be judged.
func (c Check) Unknowns() []string {
	var out []string
	for _, f := range c.Findings {
		if f.Unknown {
			out = append(out, f.Text)
		}
	}
	return out
}

// Problems are every finding, failures and reasons of unknown alike, in the order they were found: what a live row counts as failed, since it made the
// deployment itself and an answer it did not get is a failure there (its verdicts do not change).
func (c Check) Problems() []string {
	var out []string
	for _, f := range c.Findings {
		out = append(out, f.Text)
	}
	return out
}

// resultOf is the result of a check that was made, from what it found: a failure wins over every unknown.
func resultOf(fs []Finding) Result {
	r := ResultOK
	for _, f := range fs {
		if !f.Unknown {
			return ResultFail
		}
		r = ResultUnknown
	}
	return r
}

// NewCheck is a check that was made, from its findings and measured values.
func NewCheck(name string, fs []Finding, facts string) Check {
	return Check{Name: name, Result: resultOf(fs), Findings: fs, Facts: facts}
}

// NewFailureCheck is a check made from a list of failures alone, as a live row's identity check is.
func NewFailureCheck(name string, failures []string, facts string) Check {
	var fs []Finding
	for _, f := range failures {
		fs = append(fs, Finding{Text: f})
	}
	return NewCheck(name, fs, facts)
}

func failing(texts ...string) []Finding {
	var fs []Finding
	for _, t := range texts {
		fs = append(fs, Finding{Text: t})
	}
	return fs
}
