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
	// ReplyIDs are the Hpcburst-Deployment-Id headers of the replies the run kept, in order, "" for a reply with none: the deployment ID each reply names.
	ReplyIDs []string `json:"replyIDs,omitempty"`
}

// Check is one check of the flow: its name in the text to post, its failures, and the values it measured. NotRead, when set, says what part of the check was not
// read, which is posted as "not read (attach mode)" beside the rest and is no failure (an attach-mode run alone has it, for the identity check).
type Check struct {
	Name     string
	Failures []string
	Facts    string
	NotRead  string
}
