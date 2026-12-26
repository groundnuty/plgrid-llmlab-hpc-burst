package alpha

// The model rows (sanomodel.go) over the fake cluster: RunModelServe, the real sequencer, over a world whose engine answers the real requests' bodies with
// replies the dry test makes up, with the one job on the fake Slurm (the baseline's precedent, dry_baseline_test.go). The fakes are RAW replies: a body that
// the verdict reads itself, so a fault is a reply that says the wrong thing and never a field set by the helper that judges it. The engine of the dry world
// reads the request it is given, as a real one would: the text and tool replies come only to a request that asks for the room a thinking model needs
// (max_tokens), the tool call only to a request with the tool and tool_choice "auto", the colour from the pixels of the image sent, and the stream's length
// from min_tokens, max_tokens and ignore_eos. So a flow that sends a wrong body fails its healthy run.
//
// Every expected value here is typed by hand: the messages, the max-model-len of each example (131072 and 262144) and the engine versions. None is taken from
// the code that judges, and TestTheModelRowsFactsAreTheirExamples holds the typed facts to the example files.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image/png"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

// dryModelFacts are the facts of each model row's example, typed by hand: the max-model-len its flags ask for and the engine version it pins. A new model row
// is one line here.
var dryModelFacts = map[string]struct {
	maxModelLen   int64
	engineVersion string
}{
	SanoModelNanbeigeName: {131072, "0.35.0"},
	SanoModelInklingName:  {262144, "0.35.0"},
}

const dryModelDigest = "sha256:" + "ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34"

// modelCase is one dry run of a model row: the fault, and the failed checks it must end with, exactly, as a set; none for a run that passes.
type modelCase struct {
	fault string
	want  []string
}

// The failures of the model rows' checks, in the words of the code, typed here by hand.
const (
	wantAnswerMissing = "the text check: message.content does not hold the answer 391 as a whole number (the reasoning text does not count)"
	wantTextCut       = `the text check: reasoning cut at max_tokens (finish_reason "length"), so the reply was not judged`
	wantFpUnknown     = "the fingerprint check: the text reply could not be read, so its system_fingerprint is unknown"
	wantFpEmpty       = "the fingerprint check: the text reply carries no system_fingerprint"
	wantToolStop      = `the tool check: finish_reason is "stop", want "tool_calls"`
	wantToolNoCalls   = "the tool check: message.tool_calls is empty, so the reply holds no tool call (an HTTP 200 alone is none)"
	wantToolCut       = `the tool check: reasoning cut at max_tokens (finish_reason "length"), so the reply was not judged`
	wantToolNoCall    = "the tool check: no message.tool_calls entry is a get_weather call with a city: the first "
	wantToolBare      = "the tool check: message.content holds a bare JSON tool call (a name and its args): the parser did not take the call out"
	wantKVUnset       = "the KV check: the Instance's status.kvCacheTokens is unset"
	wantRecordUnread  = "the KV check: the verification record was not read, so the max-model-len the engine serves is unknown"
	wantRecordNoLen   = "the KV check: the verification record holds no maxModelLen, so the max-model-len the engine serves is unknown"
	wantStreamCut     = "the throughput stream was cut"
	wantUnattributed  = "a response lacked its attribution headers"
	wantNoResponses   = "the run recorded no response, so attribution is unchecked"
)

// modelCases are a row's dry cases. The faults that name a max-model-len are typed per row below.
func modelCases(row string) []modelCase {
	cs := []modelCase{
		{"", nil},
		// The text check: the answer is in message.content as a whole number; the reasoning text is no place for it; a cut trace is its own failure.
		{"text-sentence", nil},
		{"text-wrong-answer", []string{wantAnswerMissing}},
		{"text-answer-in-longer-number", []string{wantAnswerMissing}},
		{"text-answer-only-in-reasoning", []string{wantAnswerMissing}},
		{"text-reasoning-cut", []string{wantTextCut}},
		{"text-finish-filtered", []string{`the text check: finish_reason is "content_filter", want "stop"`}},
		{"text-503", []string{"the text check: HTTP status 503, want 200", wantFpUnknown}},
		{"text-no-answer", []string{"the text check: the front gave no answer", wantFpUnknown}},
		{"text-not-a-chat-completion", []string{"the text check: the reply is not a chat completion with a choice", wantFpUnknown}},
		// The tool check: a real call, and no raw markup. An HTTP 200 alone, or finish_reason alone, is a failure.
		{"tool-content-name-only", nil},
		{"tool-http-only", []string{wantToolStop, wantToolNoCalls}},
		{"tool-finish-only", []string{wantToolNoCalls}},
		{"tool-calls-finish-stop", []string{wantToolStop}},
		{"tool-wrong-name", []string{wantToolNoCall + "names another function than get_weather"}},
		{"tool-wrong-type", []string{wantToolNoCall + "is not of type function"}},
		{"tool-args-not-json", []string{wantToolNoCall + "has arguments that are not a JSON object in a string"}},
		{"tool-args-an-array", []string{wantToolNoCall + "has arguments that are not a JSON object in a string"}},
		{"tool-args-an-object-not-a-string", []string{wantToolNoCall + "has arguments that are not a JSON object in a string"}},
		{"tool-args-no-city", []string{wantToolNoCall + "has arguments with no non-empty string city"}},
		{"tool-args-city-a-number", []string{wantToolNoCall + "has arguments with no non-empty string city"}},
		{"tool-args-city-empty", []string{wantToolNoCall + "has arguments with no non-empty string city"}},
		{"tool-markup-tool-call", []string{`the tool check: message.content holds raw tool-call markup ("<tool_call>"): the parser did not take the call out`}},
		{"tool-markup-bare-function", []string{`the tool check: message.content holds raw tool-call markup ("<function="): the parser did not take the call out`}},
		{"tool-markup-inkling", []string{`the tool check: message.content holds raw tool-call markup ("<|content_invoke_tool_json|>"): the parser did not take the call out`}},
		{"tool-bare-json-with-call", []string{wantToolBare}},
		{"tool-bare-json", []string{wantToolStop, wantToolNoCalls, wantToolBare}},
		{"tool-reasoning-cut", []string{wantToolCut}},
		{"tool-503", []string{"the tool check: HTTP status 503, want 200"}},
		// The fingerprint check.
		{"fingerprint-empty", []string{wantFpEmpty}},
		{"fingerprint-null", []string{wantFpEmpty}},
		// The KV check, and the verification record's max-model-len.
		{"kv-unset", []string{wantKVUnset}},
		{"record-unread", []string{wantRecordUnread}},
		{"record-no-max-model-len", []string{wantRecordNoLen}},
		// Information, never a check: the engine's logged KV unread, an unreported status.throughput, the verification record's fingerprint empty, and
		// every staging the agent could have logged, cold or not.
		{"logged-kv-unread", nil},
		{"throughput-unreported", nil},
		{"record-fingerprint-empty", nil},
		{"warm-unread", nil},
		{"warm-cold-then-retry", nil},
		{"warm-failed-then-retry", nil},
		{"warm-no-image", nil},
		{"warm-file-missing", nil},
		{"warm-truncated", nil},
		{"rehash-cold", nil},
		{"rehash-unread", nil},
		// The throughput stream: complete, not cut, and exactly the tokens asked.
		{"stream-cut", []string{wantStreamCut, "the throughput stream's usage counts 400 completion tokens, want exactly 1024"}},
		{"stream-short", []string{"the throughput stream's usage counts 1000 completion tokens, want exactly 1024"}},
		{"stream-incomplete", []string{"the throughput stream did not finish by its completion rule"}},
		// Attribution on every response, and the Instance and its identity.
		{"unattributed", []string{wantUnattributed}},
		{"no-responses", []string{wantNoResponses}},
		{"not-ready", []string{"the Instance was not seen ready"}},
		{"wrong-identity", []string{"the Instance's deployment-ID label or identity record is not its ID's display form"}},
		// The jobs the cluster recorded (the other rows' faults, with their words).
		{"untagged", []string{"a job tag was not written down before its submission, so the cleanup cannot cancel it"}},
		{"wrong-partition", []string{"a job ran on another partition than the row's"}},
		{"default-lease", []string{"the deployment's leaseLimit is not the row's shortest lease", "a job's time limit in the cluster's record is not the row's lease"}},
		{"short-lease", []string{"the deployment's leaseLimit is not longer than the lead an Instance needs (PartitionTooShort)", "a job's time limit in the cluster's record is not the row's lease"}},
		{"duplicate-tag", []string{"a tag names more than one job in the cluster's record", "the cluster's record has more jobs of the run than the row's maximum", "more of the run's jobs were queued or running at once than the row's maximum"}},
		{"extra-allocation", []string{"the row makes exactly one Allocation", "the cluster's record has more jobs of the run than the row's maximum", "more of the run's jobs were queued or running at once than the row's maximum"}},
	}
	switch row {
	case SanoModelNanbeigeName:
		cs = append(cs,
			modelCase{"kv-below-max-model-len", []string{"the KV check: status.kvCacheTokens is 100000, below the example's max-model-len of 131072"}},
			modelCase{"kv-one-below-max-model-len", []string{"the KV check: status.kvCacheTokens is 131071, below the example's max-model-len of 131072"}},
			modelCase{"kv-equals-max-model-len", nil},
			modelCase{"record-max-model-len-low", []string{"the KV check: the engine serves max-model-len 32768, the example asks 131072"}},
			modelCase{"record-max-model-len-high", []string{"the KV check: the engine serves max-model-len 262144, the example asks 131072"}})
	case SanoModelInklingName:
		cs = append(cs,
			modelCase{"kv-below-max-model-len", []string{"the KV check: status.kvCacheTokens is 100000, below the example's max-model-len of 262144"}},
			modelCase{"kv-one-below-max-model-len", []string{"the KV check: status.kvCacheTokens is 262143, below the example's max-model-len of 262144"}},
			modelCase{"kv-equals-max-model-len", nil},
			modelCase{"record-max-model-len-low", []string{"the KV check: the engine serves max-model-len 32768, the example asks 262144"}},
			modelCase{"record-max-model-len-high", []string{"the KV check: the engine serves max-model-len 524288, the example asks 262144"}},
			// The image check: both colours, each answer its own colour and not the other's, and a cut trace its own failure.
			modelCase{"image-capitalised", nil},
			modelCase{"image-word-boundary", nil},
			modelCase{"image-wrong-colour", []string{"the image check, the red image: the answer does not name red", "the image check, the red image: the answer names blue as well"}},
			modelCase{"image-fixed-answer", []string{"the image check, the blue image: the answer does not name blue", "the image check, the blue image: the answer names red as well"}},
			modelCase{"image-both-colours", []string{"the image check, the red image: the answer names blue as well", "the image check, the blue image: the answer names red as well"}},
			modelCase{"image-reasoning-cut", []string{`the image check, the red image: reasoning cut at max_tokens (finish_reason "length"), so the reply was not judged`}},
			modelCase{"image-503", []string{"the image check, the blue image: HTTP status 503, want 200"}})
	}
	return cs
}

// modelFaultNames are the faults of the family: every case's, and the NOT RUN's.
func modelFaultNames() []string {
	seen := map[string]bool{}
	var out []string
	for _, row := range []string{SanoModelNanbeigeName, SanoModelInklingName} {
		for _, c := range modelCases(row) {
			if c.fault != "" && !seen[c.fault] {
				seen[c.fault] = true
				out = append(out, c.fault)
			}
		}
	}
	return append(out, "pend-past-bound")
}

func init() {
	dryFaults["modelserve"] = modelFaultNames()
	for _, row := range []string{SanoModelNanbeigeName, SanoModelInklingName} {
		var cs []dryCase
		for _, c := range modelCases(row) {
			w := ""
			if len(c.want) > 0 {
				w = c.want[0]
			}
			cs = append(cs, dryCase{c.fault, w})
		}
		dryCases[row] = cs
	}
}

// dryModel is the sequencer's world over the fake cluster.
type dryModel struct {
	d     *drySteps
	p     Plan
	n     int
	id    string
	maxed int64
	// responses counts the replies the run kept.
	responses int
	// What the row keeps beside the checks' seam (Row).
	deployment DeploymentSpec
	drainStart time.Time
	identity   IdentityObs
	staging    WarmObs
}

// ModelServe is a model row over the fake cluster.
func (d *drySteps) ModelServe(ctx context.Context, p Plan) (ModelServeObs, error) {
	if d.fault("pend-past-bound") {
		return ModelServeObs{}, d.pendPastBound(p)
	}
	w := &dryModel{d: d, p: p, maxed: dryModelFacts[p.Row.Name].maxModelLen}
	o, err := RunModelServe(ctx, w, modelcheck.Settings{Images: p.Row.ImageCheck, Logf: p.Logf})
	if err != nil {
		return ModelServeObs{}, err
	}
	o.Tags = append([]string(nil), d.tags...)
	return o, nil
}

func (w *dryModel) Start(context.Context) (modelcheck.Started, error) {
	d, p := w.d, w.p
	tm := p.Row.Clock()
	uid := "00000000-0000-4000-8000-" + strings.Repeat("0", 11) + "1"
	tag := d.tag(p, "model")
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	w.n, w.id = n, id
	j := d.running(id)
	started := *j.StartTime
	d.extras(p, tag)
	d.tick(8 * time.Minute) // a start, inside the profile's hour
	ready := d.now()
	full := strings.Repeat("0123456789abcdef", 4)
	identity := IdentityObs{Read: true, Tag: HBEP3Tag("dry", "model", uid), JobName: j.Name, ExternalName: tag, ObservedTag: tag,
		DeploymentID: full, DisplayLabel: full[:12], IdentityRecord: "id-" + full[:12], RecordDisplayLabel: full[:12], RecordKind: v1alpha1.RecordIdentity}
	if d.fault("wrong-identity") {
		identity.DisplayLabel = full[1:13]
	}
	w.deployment, w.identity = d.deployment(), identity
	w.drainStart = started.Add(d.deployment().LeaseLimit - DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0))
	st := modelcheck.Started{Model: "dry/model", ReadyAt: ready, Identity: identity.core(),
		Engine:           modelcheck.EngineObs{Name: "vllm", Version: dryModelFacts[p.Row.Name].engineVersion, ImageDigest: dryModelDigest},
		AskedMaxModelLen: w.maxed}
	if d.fault("not-ready") {
		st.ReadyAt = time.Time{}
	}
	return st, nil
}

// dryReply is a chat completion's body as the dry engine writes it.
type dryReply struct {
	status      int
	finish      string  // "" is null
	content     *string // nil is null
	reasoning   string
	calls       []map[string]any
	fingerprint *string // nil: the member is absent
	raw         string  // the body as it is, when set
}

func str(s string) *string { return &s }

func (r dryReply) reply() modelcheck.Reply {
	st := r.status
	if st == 0 {
		st = 200
	}
	if r.raw != "" {
		return modelcheck.Reply{Status: st, Body: r.raw}
	}
	msg := map[string]any{"role": "assistant", "content": r.content}
	if r.reasoning != "" {
		msg["reasoning_content"] = r.reasoning
	}
	if len(r.calls) > 0 {
		msg["tool_calls"] = r.calls
	}
	choice := map[string]any{"index": 0, "message": msg, "finish_reason": nil}
	if r.finish != "" {
		choice["finish_reason"] = r.finish
	}
	body := map[string]any{"id": "chatcmpl-dry", "object": "chat.completion", "model": "dry/model", "choices": []any{choice},
		"usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 30, "total_tokens": 50}}
	if r.fingerprint != nil {
		body["system_fingerprint"] = *r.fingerprint
	}
	b, _ := json.Marshal(body)
	return modelcheck.Reply{Status: st, Body: string(b)}
}

// dryCall is a tool call as vLLM writes one: arguments are a JSON string.
func dryCall(typ, name, args string) map[string]any {
	return map[string]any{"id": "call-dry", "type": typ, "function": map[string]any{"name": name, "arguments": args}}
}

// dryRequest is what the dry engine reads of a request.
type dryRequest struct {
	MaxTokens  int               `json:"max_tokens"`
	Tools      []json.RawMessage `json:"tools"`
	ToolChoice any               `json:"tool_choice"`
	Messages   []struct {
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
}

// imageColour is the colour of the image a request holds, by the centre pixel of the PNG it sends: red where the red channel is the larger, blue where the
// blue is; "" when the request holds no image.
func (r dryRequest) imageColour() string {
	if len(r.Messages) == 0 || !bytes.HasPrefix(bytes.TrimSpace(r.Messages[0].Content), []byte("[")) {
		return ""
	}
	var parts []struct {
		Type     string `json:"type"`
		ImageURL struct {
			URL string `json:"url"`
		} `json:"image_url"`
	}
	if json.Unmarshal(r.Messages[0].Content, &parts) != nil {
		return ""
	}
	for _, p := range parts {
		url, ok := strings.CutPrefix(p.ImageURL.URL, "data:image/png;base64,")
		if p.Type != "image_url" || !ok {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(url)
		if err != nil {
			return ""
		}
		img, err := png.Decode(bytes.NewReader(raw))
		if err != nil {
			return ""
		}
		red, _, blue, _ := img.At(32, 32).RGBA()
		if red > blue {
			return "red"
		}
		return "blue"
	}
	return ""
}

func (w *dryModel) Chat(_ context.Context, body string) modelcheck.Reply {
	d := w.d
	var req dryRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		d.t.Fatalf("the flow sent a body that is not JSON: %v", err)
	}
	w.responses++
	fp := str("fp-dry-0001")
	switch {
	case d.fault("fingerprint-empty"):
		fp = str("")
	case d.fault("fingerprint-null"):
		fp = nil
	}
	cut := dryReply{finish: "length", content: str(""), reasoning: "thinking, and thinking", fingerprint: fp}
	switch colour := req.imageColour(); {
	case colour != "":
		return w.imageReply(req, colour, cut, fp)
	case len(req.Tools) > 0:
		return w.toolReply(req, cut, fp)
	}
	// The text request. A request that leaves a thinking model too few tokens ends at the cap, inside its reasoning.
	if req.MaxTokens < 8192 || d.fault("text-reasoning-cut") {
		return cut.reply()
	}
	ok := dryReply{finish: "stop", content: str("391"), reasoning: "17 times 20 is 340, and 17 times 3 is 51", fingerprint: fp}
	switch {
	case d.fault("text-sentence"):
		ok.content = str("17 x 23 = 391.")
	case d.fault("text-finish-filtered"):
		ok.finish = "content_filter"
	case d.fault("text-wrong-answer"):
		ok.content = str("392")
	case d.fault("text-answer-in-longer-number"):
		ok.content = str("3910")
	case d.fault("text-answer-only-in-reasoning"):
		ok.content = str("")
	case d.fault("text-503"):
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply()
	case d.fault("text-no-answer"):
		return modelcheck.Reply{NoAnswer: true}
	case d.fault("text-not-a-chat-completion"):
		return dryReply{raw: "<html>an upstream's page</html>"}.reply()
	}
	return ok.reply()
}

func (w *dryModel) toolReply(req dryRequest, cut dryReply, fp *string) modelcheck.Reply {
	d := w.d
	// The call comes only to a request that offers get_weather with tool_choice "auto"; a body that does not leaves the model to answer in words.
	offered := len(req.Tools) == 1 && strings.Contains(string(req.Tools[0]), `"name":"get_weather"`) && req.ToolChoice == "auto"
	if req.MaxTokens < 8192 || d.fault("tool-reasoning-cut") {
		return cut.reply()
	}
	call := dryCall("function", "get_weather", `{"city":"Krakow"}`)
	r := dryReply{finish: "tool_calls", content: nil, reasoning: "the user wants the weather", calls: []map[string]any{call}, fingerprint: fp}
	if !offered {
		return dryReply{finish: "stop", content: str("It is probably fine in Krakow."), fingerprint: fp}.reply()
	}
	switch {
	case d.fault("tool-content-name-only"):
		r.content = str(`{"name":"the weather"}`)
	case d.fault("tool-http-only"):
		r = dryReply{finish: "stop", content: str("It is probably fine in Krakow."), fingerprint: fp}
	case d.fault("tool-finish-only"):
		r.calls = nil
	case d.fault("tool-calls-finish-stop"):
		r.finish = "stop"
	case d.fault("tool-wrong-name"):
		r.calls = []map[string]any{dryCall("function", "get_forecast", `{"city":"Krakow"}`)}
	case d.fault("tool-wrong-type"):
		r.calls = []map[string]any{dryCall("custom", "get_weather", `{"city":"Krakow"}`)}
	case d.fault("tool-args-not-json"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{city: Krakow`)}
	case d.fault("tool-args-an-array"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `["Krakow"]`)}
	case d.fault("tool-args-an-object-not-a-string"):
		r.calls = []map[string]any{{"id": "call-dry", "type": "function", "function": map[string]any{"name": "get_weather", "arguments": map[string]any{"city": "Krakow"}}}}
	case d.fault("tool-args-no-city"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{}`)}
	case d.fault("tool-args-city-a-number"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{"city":5}`)}
	case d.fault("tool-args-city-empty"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{"city":""}`)}
	case d.fault("tool-markup-tool-call"):
		r.content = str("<tool_call>\n<function=get_weather>\n<parameter=city>\nKrakow\n</parameter>\n</function>\n</tool_call>")
	case d.fault("tool-markup-bare-function"):
		r.content = str("<function=get_weather>")
	case d.fault("tool-markup-inkling"):
		r.content = str("<|content_invoke_tool_json|>{}")
	case d.fault("tool-bare-json-with-call"):
		r.content = str(`{"name":"get_weather","args":{"city":"Krakow"}}`)
	case d.fault("tool-bare-json"):
		r = dryReply{finish: "stop", content: str(`{"name":"get_weather","args":{"city":"Krakow"}}`), fingerprint: fp}
	case d.fault("tool-503"):
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply()
	}
	return r.reply()
}

func (w *dryModel) imageReply(req dryRequest, colour string, cut dryReply, fp *string) modelcheck.Reply {
	d := w.d
	if req.MaxTokens < 8192 {
		return cut.reply()
	}
	say := map[string]string{"red": "Red.", "blue": "Blue."}[colour]
	switch {
	case d.fault("image-capitalised"):
	case d.fault("image-word-boundary") && colour == "blue":
		say = "Blue, a coloured square."
	case d.fault("image-wrong-colour") && colour == "red":
		say = "Blue."
	case d.fault("image-fixed-answer"):
		say = "Red."
	case d.fault("image-both-colours"):
		say = "Red or blue."
	case d.fault("image-reasoning-cut") && colour == "red":
		return cut.reply()
	case d.fault("image-503") && colour == "blue":
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply()
	}
	return dryReply{finish: "stop", content: str(say), reasoning: "the pixels are one colour", fingerprint: fp}.reply()
}

func (w *dryModel) Stream(_ context.Context, body string) modelcheck.Stream {
	d := w.d
	var req struct {
		MaxTokens int  `json:"max_tokens"`
		MinTokens int  `json:"min_tokens"`
		IgnoreEOS bool `json:"ignore_eos"`
		Stream    bool `json:"stream"`
		Options   struct {
			Usage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		d.t.Fatalf("the flow sent a stream body that is not JSON: %v", err)
	}
	w.responses++
	// The engine stops at the end of its text unless the request fixes the length: min_tokens and max_tokens together, with ignore_eos.
	tokens := 37
	if req.Stream && req.Options.Usage && req.IgnoreEOS && req.MinTokens == 1024 && req.MaxTokens == 1024 {
		tokens = 1024
	}
	opened := d.now()
	d.tick(20 * time.Second)
	s := modelcheck.Stream{ID: "stream", Opened: opened, Ended: d.now(), Complete: true, Tokens: tokens}
	switch {
	case d.fault("stream-cut"):
		s.Complete, s.CutBy, s.Tokens = false, "tunnel", 400
	case d.fault("stream-short"):
		s.Tokens = 1000
	case d.fault("stream-incomplete"):
		s.Complete = false
	}
	return s
}

func (w *dryModel) Record(context.Context) modelcheck.RecordObs {
	d := w.d
	rec := modelcheck.RecordObs{Read: true, Fingerprint: "fp-dry-0001", EngineVersion: dryModelFacts[w.p.Row.Name].engineVersion, MaxModelLen: w.maxed}
	switch {
	case d.fault("record-unread"):
		return modelcheck.RecordObs{}
	case d.fault("record-no-max-model-len"):
		rec.MaxModelLen = 0
	case d.fault("record-max-model-len-low"):
		rec.MaxModelLen = 32768
	case d.fault("record-max-model-len-high"):
		rec.MaxModelLen = 2 * w.maxed
	case d.fault("record-fingerprint-empty"):
		rec.Fingerprint = ""
	}
	return rec
}

func (w *dryModel) KVCacheTokens(context.Context) *int64 {
	d := w.d
	kv := w.maxed + 4096
	switch {
	case d.fault("kv-unset"):
		return nil
	case d.fault("kv-below-max-model-len"):
		kv = 100000
	case d.fault("kv-one-below-max-model-len"):
		kv = w.maxed - 1
	case d.fault("kv-equals-max-model-len"):
		kv = w.maxed
	}
	return &kv
}

func (w *dryModel) LoggedKV(context.Context) (int64, bool) {
	if w.d.fault("logged-kv-unread") {
		return 0, false
	}
	return w.maxed + 4096, true
}

func (w *dryModel) InstanceThroughput(context.Context) *modelcheck.ThroughputObs {
	if w.d.fault("throughput-unreported") {
		return nil
	}
	return &modelcheck.ThroughputObs{TimePerOutputToken: "21ms", TimeToFirstToken: "310ms", TargetSessions: 8}
}

// End reads the staging the agent logged first, as the dry run of row A writes it (dryAgentLog), whose faults the "warm-" and "rehash-" names are, then ends
// the job.
func (w *dryModel) End(context.Context) error {
	w.staging = w.d.warm()
	w.d.tick(time.Minute)
	w.d.end(w.n, w.id)
	return nil
}

// Row is what the dry world kept beside the checks' seam.
func (w *dryModel) Row() ModelRowObs {
	return ModelRowObs{Deployment: w.deployment, DrainStart: w.drainStart, Identity: w.identity, Staging: w.staging}
}

func (w *dryModel) Attribution() (int, int) {
	switch {
	case w.d.fault("no-responses"):
		return 0, 0
	case w.d.fault("unattributed"):
		return w.responses, w.responses - 1
	}
	return w.responses, w.responses
}

// runModelCase runs one dry case of a row through Run and returns its failures and the text to post.
func runModelCase(t *testing.T, row Row, fault string) (failures []string, posts string) {
	t.Helper()
	cfg := Config{Row: row, Dry: true, DryFault: fault, Out: filepath.Join(t.TempDir(), "out"), PendingMax: time.Minute, FrontLabel: testFrontLabel}
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	st := newDrySteps(t, cfg, "modelserve")
	failures, err = Run(context.Background(), cfg, st, rec, t.Logf)
	if err != nil {
		t.Fatalf("the dry run broke: %v", err)
	}
	b, _ := os.ReadFile(filepath.Join(cfg.Out, PostsFile))
	return failures, string(b)
}

// Every dry case ends with exactly the failures typed for it: no more, which would be a check that fails what it should not, and no fewer, which is a
// check that is not there. A run that passes posts PASS, and one that fails posts FAIL with its checks.
func TestEveryModelRowsDryCasesFailExactlyTheirChecks(t *testing.T) {
	for _, name := range []string{SanoModelNanbeigeName, SanoModelInklingName} {
		row, ok := RowByName(name)
		if !ok {
			t.Fatalf("no row %s", name)
		}
		for _, c := range modelCases(name) {
			label := c.fault
			if label == "" {
				label = "healthy"
			}
			t.Run(name+"/"+label, func(t *testing.T) {
				failures, posts := runModelCase(t, row, c.fault)
				got, want := slices.Clone(failures), slices.Clone(c.want)
				slices.Sort(got)
				slices.Sort(want)
				if !slices.Equal(got, want) {
					t.Fatalf("fault %q: failed checks\n  %q\nwant exactly\n  %q", c.fault, got, want)
				}
				verdict := "PASS"
				if len(want) > 0 {
					verdict = "FAIL"
				}
				if first, _, _ := strings.Cut(posts, "\n"); !strings.HasPrefix(first, name+": "+verdict+" (posts to #735)") {
					t.Errorf("the text to post opens %q, want it to open %q", first, name+": "+verdict+" (posts to #735)")
				}
			})
		}
	}
}

// A job that never starts is NOT RUN, with the marker's words, and no failure.
func TestAModelRowsJobThatNeverStartsIsNotRun(t *testing.T) {
	for _, name := range []string{SanoModelNanbeigeName, SanoModelInklingName} {
		t.Run(name, func(t *testing.T) {
			row, _ := RowByName(name)
			cfg := Config{Row: row, Dry: true, DryFault: "pend-past-bound", Out: filepath.Join(t.TempDir(), "out"), PendingMax: time.Minute, FrontLabel: testFrontLabel}
			rec, err := NewRecorder(cfg.Out)
			if err != nil {
				t.Fatal(err)
			}
			failures, err := Run(context.Background(), cfg, newDrySteps(t, cfg, "modelserve"), rec, t.Logf)
			if len(failures) != 0 || !NotRun(row, err) {
				t.Fatalf("failures %q, err %v: want no failure and a NOT RUN", failures, err)
			}
		})
	}
}

// A cold start is no NOT RUN here: the staging the agent logged is posted as information, whatever it shows, and never judged.
func TestAColdStartOfAModelRowPostsItsStagingAndPasses(t *testing.T) {
	row, _ := RowByName(SanoModelNanbeigeName)
	failures, posts := runModelCase(t, row, "warm-cold-then-retry")
	if len(failures) != 0 {
		t.Fatalf("a cold start failed: %q", failures)
	}
	for _, want := range []string{
		"- the staging the agent logged, from its own log (information, not a check): the image \"already staged and verified\": 1, \"staged by another Allocation\": 0, build lines: 1;",
		"checkpoint files \"present and matching\": 3 of the 3 expected; failed staging attempts: 0",
	} {
		if !strings.Contains(posts, want) {
			t.Errorf("the text to post lacks %q:\n%s", want, posts)
		}
	}
	_, posts = runModelCase(t, row, "warm-unread")
	if !strings.Contains(posts, "- the staging the agent logged, from its own log (information, not a check): not read: the agent's log was not read\n") {
		t.Errorf("an unread log is not said so:\n%s", posts)
	}
}

// What a healthy run posts, line by line, from the typed values of the dry world: one line per check with its measured values, the engine and its image digest
// from the example next to the verification record's version, and the KV and throughput readings.
func TestAModelRowsPostCarriesItsMeasurements(t *testing.T) {
	row, _ := RowByName(SanoModelInklingName)
	failures, posts := runModelCase(t, row, "")
	if len(failures) != 0 {
		t.Fatalf("the healthy run failed: %q", failures)
	}
	for _, want := range []string{
		"alpha-sano-model-inkling: PASS (posts to #735)\n",
		"- the engine the example pins (spec.source.served.engine): vllm 0.35.0, image digest " + dryModelDigest + "; the verification record's engineVersion: 0.35.0\n",
		"- the deployment ID under its tag: ok; as HBEP-3 says\n",
		"- the text check: ok; HTTP 200; finish_reason \"stop\"; the answer 391 as a whole number is in message.content: true\n",
		"- the tool check: ok; HTTP 200; finish_reason \"tool_calls\"; 1 tool call(s); a get_weather call with a city: true; raw tool-call markup in message.content: false\n",
		"- the image check: ok; the red image: HTTP 200, names red: true, names blue: false; the blue image: HTTP 200, names blue: true, names red: false\n",
		"- the fingerprint check: ok; the text reply's system_fingerprint: fp-dry-0001; the verification record's: fp-dry-0001\n",
		"- the KV check: ok; status.kvCacheTokens: 266240; the example's max-model-len: 262144; the verification record's maxModelLen: 262144; the engine's logged \"GPU KV cache size\" (information): 266240 tokens\n",
		"- the throughput stream: ok; 1024 completion tokens of the 1024 asked, cut: false; 51.2 tokens/s from the front's usage record (information, no threshold); the Instance's status.throughput: 21ms per output token and 310ms to the first token at 8 sessions\n",
		"- attribution: ok; 5 of 5 responses carried it\n",
	} {
		if !strings.Contains(posts, want) {
			t.Errorf("the text to post lacks\n  %q\nin\n%s", want, posts)
		}
	}
	// Nothing the model wrote reaches a post: the dry replies hold words no post may carry.
	for _, banned := range []string{"thinking, and thinking", "It is probably fine", "17 times 20", "Krakow"} {
		if strings.Contains(posts, banned) {
			t.Errorf("the text to post carries %q, which a reply's text held", banned)
		}
	}
}

// The facts the dry world types for each row are the row's example's: its max-model-len flag and its engine's version, read from the file.
func TestTheModelRowsFactsAreTheirExamples(t *testing.T) {
	for name, facts := range dryModelFacts {
		row, ok := RowByName(name)
		if !ok {
			t.Fatalf("no row %s", name)
		}
		b, err := os.ReadFile(filepath.Join("..", "..", "examples", row.DeploymentFile()))
		if err != nil {
			t.Fatal(err)
		}
		var md v1alpha1.ModelDeployment
		if err := yaml.UnmarshalStrict(b, &md); err != nil {
			t.Fatal(err)
		}
		var got string
		for _, f := range md.Spec.Source.Served.Flags {
			if f.Name == "max-model-len" {
				got = f.Value
			}
		}
		if got != strconv.FormatInt(facts.maxModelLen, 10) {
			t.Errorf("%s: the example's max-model-len is %q, the dry world types %d", name, got, facts.maxModelLen)
		}
		if md.Spec.Source.Served.Engine.Version != facts.engineVersion {
			t.Errorf("%s: the example pins engine version %q, the dry world types %q", name, md.Spec.Source.Served.Engine.Version, facts.engineVersion)
		}
	}
}

// A model row keeps its example's max-model-len in the live world, and every other row has 32768.
func TestOnlyTheModelRowsKeepTheirExamplesMaxModelLen(t *testing.T) {
	others := []string{SanoServeName, SanoHandoverName, "alpha-athena-now-serve", "alpha-athena-handover"}
	var names []string
	for name := range dryModelFacts {
		names = append(names, name)
	}
	for _, name := range append(names, others...) {
		row, ok := RowByName(name)
		if !ok {
			t.Fatalf("no row %s", name)
		}
		w, err := liveWorld(Config{Row: row, Profile: row.ProfileName(), DialHomeMode: "host-dialed", BuildDir: t.TempDir()})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var got string
		for _, f := range w.md.Spec.Source.Served.Flags {
			if f.Name == "max-model-len" {
				got = f.Value
			}
		}
		want := "32768"
		if facts, model := dryModelFacts[name]; model {
			want = strconv.FormatInt(facts.maxModelLen, 10)
		}
		if got != want {
			t.Errorf("%s: the live world's max-model-len is %q, want %q", name, got, want)
		}
		if _, model := dryModelFacts[name]; model != row.KeepMaxModelLen {
			t.Errorf("%s: KeepMaxModelLen is %t, and the row is a model row: %t", name, row.KeepMaxModelLen, model)
		}
	}
}
