package alpha

// The Sano model rows of issue #735 (the science agent's ruling of 16 Dec 2026, on the owner's direction): a model of our own served on Sano's gpu
// partition through the agent path, in direct mode, each proven by ONE live row of one small flow, family modelserve (modelserve.go), where the serve row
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

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The model rows' names, the one place they are written (the science agent may rename them): every other place, the script's tables and the hand lists of
// hack/livechecks, holds these strings, so a rename is a search and replace.
const (
	SanoModelNanbeigeName = "alpha-sano-model-nanbeige"
	SanoModelInklingName  = "alpha-sano-model-inkling"
	// SanoModelAttachName is the attach-mode row (sanomodel_attach.go): the same checks against a live service deployment, read-only. It is a local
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

// modelReasoningCutWords say a thinking model's reply was cut at max_tokens before it finished (finish_reason "length"): a failure of its own, never a
// wrong answer (the science agent's note on #735). Each check tests it first and judges nothing of the answer, the call or the colour after it.
const modelReasoningCutWords = "reasoning cut at max_tokens (finish_reason \"length\"), so the reply was not judged"

// ToolCallMarkup is the raw markup of a tool call that a working parser takes out of message.content: a content that still holds one has a call the parser
// did not parse, which is a failure even when the request got an HTTP 200 and finish_reason "tool_calls" (the tool check).
//
//   - The qwen3_coder parser's (Nanbeige; vllm/parser/qwen3.py:42-50 in v0.35.0), the same in v0.32.0: the call's tags and its function and parameter
//     tags. "<function=" is matched on its own as well as inside "<tool_call>": the parser accepts a bare one with no "<tool_call>" before it
//     (qwen3.py:250-253).
//   - The inkling parser's (Inkling; vllm/parser/inkling.py:187-196, the strings in vllm/renderers/inkling_encoding.py:32-47): the message and content
//     markers of a tool call. They are special tokens in Inkling's tokenizer: a parser that is not active has them stripped (skip_special_tokens), and only
//     the bare JSON call reaches the content (modelBareCall).
//   - The qwen4 parser's (Qwen4-35B-A3B; vLLM nightly 5a6706eb, vllm/parser/qwen4.py), the Qwen3 grammar: Qwen4Parser subclasses Qwen3Parser and takes
//     qwen3_config, so its markers are the qwen3_coder ones above (vllm/parser/qwen3.py, the same strings as v0.35.0's). It drops the bare "<function="
//     outside a "<tool_call>"; the list still matches it.
//   - The granite4 parser's (Granite 4; vllm/tool_parsers/granite4_tool_parser.py:58-59): "<tool_call>" and "</tool_call>", above.
//   - The mistral parser's (Ministral-3; vllm/parser/mistral.py:61-62): mistral_common's special tokens "[TOOL_CALLS]", "[ARGS]" and "[CALL_ID]"
//     (mistral_common 1.13.1's SpecialTokens, read in the v0.35.0 image and the nightly 5a6706eb). A call is "[TOOL_CALLS]name[ARGS]{...}".
//   - The gemma4 parser's (Gemma 4; vllm/parser/gemma4.py:41-43): "<|tool_call>", "<tool_call|>" and its string delimiter "<|\"|>". Its call is
//     "<|tool_call>call:NAME{key:<|\"|>value<|\"|>}<tool_call|>" (the model's chat template); those markers are special tokens, so a parser that is not
//     active can leave the bare "call:NAME{" alone in the content, which modelBareGemmaCall matches (and "call: " in prose does not).
//   - The phi4_mini_json parser's (Phi-4-mini; vllm/tool_parsers/phi4mini_tool_parser.py:52 and :60): its call "functools[...]", matched as
//     "functools[", and the model's own trained tool-call tokens "<|tool_call|>" and "<|/tool_call|>" (its added_tokens.json), which no v0.35.0 parser
//     reads, should the model ignore the template's functools instruction.
//     The same strings in v0.35.0 and the nightly 5a6706eb. The tool check reads no tool call's id, so the mistral parser's 9-character ids
//     (vllm/parser/mistral.py, MistralToolCall) need nothing of it.
var ToolCallMarkup = []string{
	"<tool_call>", "</tool_call>", "<function=", "</function>", "<parameter=", "</parameter>",
	"<|message_model|>", "<|content_invoke_tool_json|>", "<|content_invoke_tool_text|>", "<|content_tool_error|>", "<|end_message|>",
	"[TOOL_CALLS]", "[ARGS]", "[CALL_ID]",
	"<|tool_call>", "<tool_call|>", "<|\"|>",
	"functools[", "<|tool_call|>", "<|/tool_call|>",
}

// modelBareCall: a content that holds BOTH a JSON object that opens with a "name" member and an "args" member is Inkling's bare JSON call
// ({"name":"get_weather","args":{"city":"..."}}), what reaches the content when the parser is not active and its markers were stripped. Inkling's call
// puts its arguments under "args".
var (
	modelBareCallName = regexp.MustCompile(`\{\s*"name"\s*:`)
	modelBareCallArgs = regexp.MustCompile(`"args"\s*:`)
	// modelBareGemmaCall is Gemma 4's call with its special-token markers stripped: "call:" then a function name and "{" at once.
	modelBareGemmaCall = regexp.MustCompile(`\bcall:[A-Za-z_][A-Za-z0-9_.-]*\{`)
)

// modelAnswerRE is the arithmetic answer as a whole number: 391 and not 3910 or a number that holds it.
var modelAnswerRE = regexp.MustCompile(`\b391\b`)

// ModelReply is one non-stream chat as the front answered it: its status and its body, as they came. The verdict reads the body itself, so that a fake in the
// dry run cannot have a field set that the body does not hold. NoAnswer: the request got no answer (a transport error or a timeout).
type ModelReply struct {
	NoAnswer bool   `json:"noAnswer,omitempty"`
	Status   int    `json:"status"`
	Body     string `json:"body"`
}

// ModelImageObs is one image request: the colour the image was made of (the word the answer must hold) and the reply.
type ModelImageObs struct {
	Colour string     `json:"colour"`
	Reply  ModelReply `json:"reply"`
}

// ModelEngineObs is the engine the example pins (spec.source.served.engine), as the run's deployment held it.
type ModelEngineObs struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	ImageDigest string `json:"imageDigest"`
}

// ModelRecordObs is the Instance's latest verification record's data (HBEP-7; internal/lifecycle/judge.go: fingerprint, engineVersion and maxModelLen).
// Read says the record was read; a maxModelLen the record does not hold is 0.
type ModelRecordObs struct {
	Read          bool   `json:"read"`
	Fingerprint   string `json:"fingerprint"`
	EngineVersion string `json:"engineVersion"`
	MaxModelLen   int64  `json:"maxModelLen"`
}

// ModelRecordOf reads a verification record's data: false for a record that is not JSON.
func ModelRecordOf(raw []byte) ModelRecordObs {
	var d struct {
		Fingerprint   string `json:"fingerprint"`
		EngineVersion string `json:"engineVersion"`
		MaxModelLen   int64  `json:"maxModelLen"`
	}
	if json.Unmarshal(raw, &d) != nil {
		return ModelRecordObs{}
	}
	return ModelRecordObs{Read: true, Fingerprint: d.Fingerprint, EngineVersion: d.EngineVersion, MaxModelLen: d.MaxModelLen}
}

// ModelThroughputObs is the Instance's status.throughput (the last warm-up round): information, with no threshold.
type ModelThroughputObs struct {
	TimePerOutputToken string `json:"timePerOutputToken"`
	TimeToFirstToken   string `json:"timeToFirstToken"`
	TargetSessions     int32  `json:"targetSessions"`
}

// ModelServeObs is a run of a model row (RunModelServe).
type ModelServeObs struct {
	Tags       []string       `json:"tags"`
	Deployment DeploymentSpec `json:"deployment"`
	// ReadyAt is when the Instance became ready; DrainStart its drain start, from its recorded lease end.
	ReadyAt    time.Time `json:"readyAt"`
	DrainStart time.Time `json:"drainStart"`
	// Identity is the deployment ID under its tag.
	Identity IdentityObs `json:"identity"`
	// Engine is what the example pins, and AskedMaxModelLen the max-model-len the run's deployment asked the engine for: the example's own.
	Engine           ModelEngineObs `json:"engine"`
	AskedMaxModelLen int64          `json:"askedMaxModelLen"`
	// Text, Tool and Images are the requests' replies, as they came.
	Text   ModelReply      `json:"text"`
	Tool   ModelReply      `json:"tool"`
	Images []ModelImageObs `json:"images,omitempty"`
	// Record is the verification record's data. KVCacheTokens is the Instance's status.kvCacheTokens, nil while unset; LoggedKV the engine's logged "GPU KV
	// cache size" in tokens, read from its log, and LoggedKVRead says it was read.
	Record        ModelRecordObs `json:"record"`
	KVCacheTokens *int64         `json:"kvCacheTokens,omitempty"`
	LoggedKV      int64          `json:"loggedKV,omitempty"`
	LoggedKVRead  bool           `json:"loggedKVRead"`
	// Stream is the throughput stream; InstanceThroughput the Instance's status.throughput, nil while unset.
	Stream             Stream              `json:"stream"`
	InstanceThroughput *ModelThroughputObs `json:"instanceThroughput,omitempty"`
	// Staging is the agent's own log of the job (ParseAgentLog): the staging it logged, posted and never judged.
	Staging WarmObs `json:"staging"`
	// Responses counts the responses the run kept; Attributed those that carried HBEP-5's attribution headers.
	Responses  int `json:"responses"`
	Attributed int `json:"attributed"`
	// Attach is set on an attach-mode run alone (RunModelAttach): what it attached to. The rows that start their own job leave it nil.
	Attach *ModelAttachObs `json:"attach,omitempty"`
}

// chatCall is one entry of a reply's message.tool_calls.
type chatCall struct {
	Type, Name string
	Arguments  json.RawMessage
}

// chatRead is a chat completion's first choice, as a check reads it.
type chatRead struct {
	Finish, Content, Fingerprint string
	Calls                        []chatCall
}

// readChat reads a reply as a 200 chat completion with a choice. The failures it returns name the check and say, in fixed words, why the reply cannot be
// judged: nothing of the reply's own text goes in them, since a failure is posted.
func readChat(what string, r ModelReply) (chatRead, []string) {
	switch {
	case r.NoAnswer:
		return chatRead{}, []string{what + ": the front gave no answer"}
	case r.Status != 200:
		return chatRead{}, []string{fmt.Sprintf("%s: HTTP status %d, want 200", what, r.Status)}
	}
	var v struct {
		SystemFingerprint *string `json:"system_fingerprint"`
		Choices           []struct {
			FinishReason *string `json:"finish_reason"`
			Message      *struct {
				Content   *string `json:"content"`
				ToolCalls []struct {
					Type     string `json:"type"`
					Function *struct {
						Name      string          `json:"name"`
						Arguments json.RawMessage `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(r.Body), &v); err != nil || len(v.Choices) == 0 || v.Choices[0].Message == nil {
		return chatRead{}, []string{what + ": the reply is not a chat completion with a choice"}
	}
	ch := v.Choices[0]
	var c chatRead
	if ch.FinishReason != nil {
		c.Finish = *ch.FinishReason
	}
	if ch.Message.Content != nil {
		c.Content = *ch.Message.Content
	}
	if v.SystemFingerprint != nil {
		c.Fingerprint = *v.SystemFingerprint
	}
	for _, tc := range ch.Message.ToolCalls {
		call := chatCall{Type: tc.Type}
		if tc.Function != nil {
			call.Name, call.Arguments = tc.Function.Name, tc.Function.Arguments
		}
		c.Calls = append(c.Calls, call)
	}
	return c, nil
}

// finishWord is a finish_reason as a failure may say it: the server's own short word, or a fixed word for anything else.
func finishWord(f string) string {
	if regexp.MustCompile(`^[a-z_]{1,24}$`).MatchString(f) {
		return `"` + f + `"`
	}
	return "an unrecognised one"
}

// textCheck is the arithmetic request: HTTP 200, finish_reason "stop", and the answer, 391 as a whole number, in message.content. The reasoning text is
// not where the answer may be. A reply cut at max_tokens is its own failure and judges nothing else of the reply.
func textCheck(r ModelReply) (f []string, facts string) {
	c, bad := readChat("the text check", r)
	if bad != nil {
		return bad, readFacts(r)
	}
	facts = fmt.Sprintf("HTTP 200; finish_reason %s", finishWord(c.Finish))
	if c.Finish == "length" {
		return []string{"the text check: " + modelReasoningCutWords}, facts
	}
	if c.Finish != "stop" {
		f = append(f, fmt.Sprintf("the text check: finish_reason is %s, want \"stop\"", finishWord(c.Finish)))
	}
	has := modelAnswerRE.MatchString(c.Content)
	facts += fmt.Sprintf("; the answer 391 as a whole number is in message.content: %t", has)
	if !has {
		f = append(f, "the text check: message.content does not hold the answer 391 as a whole number (the reasoning text does not count)")
	}
	return f, facts
}

// readFacts is what a reply that could not be read as a chat completion shows of itself, in words.
func readFacts(r ModelReply) string {
	if r.NoAnswer {
		return "no answer"
	}
	return fmt.Sprintf("HTTP %d", r.Status)
}

// toolArgs reads a tool call's arguments as the OpenAI contract has them: a JSON string that holds a JSON object. ok is false for anything else, and city is the
// object's "city" when it is a string.
func toolArgs(raw json.RawMessage) (object bool, city string) {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return false, ""
	}
	var m map[string]json.RawMessage
	if json.Unmarshal([]byte(s), &m) != nil || m == nil {
		return false, ""
	}
	_ = json.Unmarshal(m["city"], &city)
	return true, strings.TrimSpace(city)
}

// toolCallProblem says, in fixed words, why a message.tool_calls entry is no call of get_weather with a city; "" when it is one.
func toolCallProblem(c chatCall) string {
	if c.Type != "function" {
		return "is not of type function"
	}
	if c.Name != ModelToolName {
		return "names another function than " + ModelToolName
	}
	object, city := toolArgs(c.Arguments)
	switch {
	case !object:
		return "has arguments that are not a JSON object in a string"
	case city == "":
		return "has arguments with no non-empty string city"
	}
	return ""
}

// rawMarkup is the first raw tool-call marker a content holds (ToolCallMarkup), or whether it holds Inkling's bare JSON call.
func rawMarkup(content string) (marker string, bare bool) {
	for _, m := range ToolCallMarkup {
		if strings.Contains(content, m) {
			return m, false
		}
	}
	if modelBareGemmaCall.MatchString(content) {
		return "call:<name>{", false
	}
	return "", modelBareCallName.MatchString(content) && modelBareCallArgs.MatchString(content)
}

// toolCheck is the tool-call request: HTTP 200, finish_reason "tool_calls", at least one message.tool_calls entry that is a function call of get_weather
// whose arguments parse as a JSON object with a non-empty string city, and no raw tool-call markup in message.content. An HTTP 200 alone is a failure.
func toolCheck(r ModelReply) (f []string, facts string) {
	c, bad := readChat("the tool check", r)
	if bad != nil {
		return bad, readFacts(r)
	}
	facts = fmt.Sprintf("HTTP 200; finish_reason %s; %d tool call(s)", finishWord(c.Finish), len(c.Calls))
	if c.Finish == "length" {
		return []string{"the tool check: " + modelReasoningCutWords}, facts
	}
	if c.Finish != "tool_calls" {
		f = append(f, fmt.Sprintf("the tool check: finish_reason is %s, want \"tool_calls\"", finishWord(c.Finish)))
	}
	good := false
	for _, call := range c.Calls {
		good = good || toolCallProblem(call) == ""
	}
	facts += fmt.Sprintf("; a %s call with a city: %t", ModelToolName, good)
	switch {
	case len(c.Calls) == 0:
		f = append(f, "the tool check: message.tool_calls is empty, so the reply holds no tool call (an HTTP 200 alone is none)")
	case !good:
		f = append(f, fmt.Sprintf("the tool check: no message.tool_calls entry is a %s call with a city: the first %s", ModelToolName, toolCallProblem(c.Calls[0])))
	}
	marker, bare := rawMarkup(c.Content)
	facts += fmt.Sprintf("; raw tool-call markup in message.content: %t", marker != "" || bare)
	switch {
	case marker != "":
		f = append(f, fmt.Sprintf("the tool check: message.content holds raw tool-call markup (%q): the parser did not take the call out", marker))
	case bare:
		f = append(f, "the tool check: message.content holds a bare JSON tool call (a name and its args): the parser did not take the call out")
	}
	return f, facts
}

// imageCheck is the image requests of a row with the image check: both colours are asked, and each reply's message.content, lowercased, holds its own colour
// as a word and not the other's, so that the answer depends on the image and no single fixed answer passes. A reply cut at max_tokens is its own failure.
func imageCheck(row Row, imgs []ModelImageObs) (f []string, facts string) {
	if !row.ImageCheck {
		return nil, ""
	}
	asked := map[string]int{}
	for _, im := range imgs {
		asked[im.Colour]++
	}
	for _, c := range ModelColours {
		if asked[c.Word] != 1 {
			f = append(f, "the image check: the run did not ask each of the two colours (red and blue) once, so no answer is shown to depend on the image")
			break
		}
	}
	var parts []string
	for _, im := range imgs {
		what := "the image check, the " + im.Colour + " image"
		other := ""
		for _, c := range ModelColours {
			if c.Word != im.Colour {
				other = c.Word
			}
		}
		c, bad := readChat(what, im.Reply)
		if bad != nil {
			f = append(f, bad...)
			parts = append(parts, im.Colour+": "+readFacts(im.Reply))
			continue
		}
		if c.Finish == "length" {
			f = append(f, what+": "+modelReasoningCutWords)
			parts = append(parts, im.Colour+": finish_reason \"length\"")
			continue
		}
		low := strings.ToLower(c.Content)
		own := regexp.MustCompile(`\b` + regexp.QuoteMeta(im.Colour) + `\b`).MatchString(low)
		foreign := other != "" && regexp.MustCompile(`\b`+regexp.QuoteMeta(other)+`\b`).MatchString(low)
		parts = append(parts, fmt.Sprintf("the %s image: HTTP 200, names %s: %t, names %s: %t", im.Colour, im.Colour, own, other, foreign))
		if !own {
			f = append(f, what+": the answer does not name "+im.Colour)
		}
		if foreign {
			f = append(f, what+": the answer names "+other+" as well")
		}
	}
	return f, strings.Join(parts, "; ")
}

// fingerprintCheck: the text check's reply must carry a non-empty system_fingerprint.
func fingerprintCheck(text ModelReply) (f []string, fp string) {
	c, bad := readChat("the fingerprint check", text)
	if bad != nil {
		return []string{"the fingerprint check: the text reply could not be read, so its system_fingerprint is unknown"}, ""
	}
	if c.Fingerprint == "" {
		return []string{"the fingerprint check: the text reply carries no system_fingerprint"}, ""
	}
	return nil, c.Fingerprint
}

// kvCheck: the Instance's status.kvCacheTokens is set and at least the example's max-model-len, and the verification record's maxModelLen equals it. An
// engine that came up with a lower max-model-len is a failure that says so, never a pass at a lower length.
func kvCheck(o ModelServeObs) []string {
	var f []string
	asked := o.AskedMaxModelLen
	if asked <= 0 {
		return []string{"the KV check: the example's max-model-len was not read, so the engine's cannot be judged against it"}
	}
	switch {
	case o.KVCacheTokens == nil:
		f = append(f, "the KV check: the Instance's status.kvCacheTokens is unset")
	case *o.KVCacheTokens < asked:
		f = append(f, fmt.Sprintf("the KV check: status.kvCacheTokens is %d, below the example's max-model-len of %d", *o.KVCacheTokens, asked))
	}
	switch {
	case !o.Record.Read:
		f = append(f, "the KV check: the verification record was not read, so the max-model-len the engine serves is unknown")
	case o.Record.MaxModelLen <= 0:
		f = append(f, "the KV check: the verification record holds no maxModelLen, so the max-model-len the engine serves is unknown")
	case o.Record.MaxModelLen != asked:
		f = append(f, fmt.Sprintf("the KV check: the engine serves max-model-len %d, the example asks %d", o.Record.MaxModelLen, asked))
	}
	return f
}

// throughputCheck: the stream is complete, not cut, and its usage's completion tokens are exactly ModelStreamTokens. Its rate is information.
func throughputCheck(s Stream) []string {
	var f []string
	switch {
	case s.CutBy != "":
		f = append(f, "the throughput stream was cut")
	case !s.Complete:
		f = append(f, "the throughput stream did not finish by its completion rule")
	}
	if s.Tokens != ModelStreamTokens {
		f = append(f, fmt.Sprintf("the throughput stream's usage counts %d completion tokens, want exactly %d", s.Tokens, ModelStreamTokens))
	}
	return f
}

// attributionChecks: HBEP-5's attribution headers on every response the run kept; no response is no evidence of it.
func attributionChecks(responses, attributed int) []string {
	if responses <= 0 {
		return []string{"the run recorded no response, so attribution is unchecked"}
	}
	if attributed != responses {
		return []string{"a response lacked its attribution headers"}
	}
	return nil
}

// modelCheck is one check of the flow: its name in the text to post, its failures, and the values it measured. NotRead, when set, says what part of the check
// was not read, which is posted as "not read (attach mode)" beside the rest and is no failure (an attach-mode run alone has it, for the identity check).
type modelCheck struct {
	Name     string
	Failures []string
	Facts    string
	NotRead  string
}

// modelIdentityName is the identity check's name in the text to post.
const modelIdentityName = "the deployment ID under its tag"

// modelChecks are the flow's checks that read the observation alone (the cluster's record of the jobs is VerifyModelServe's). An attach-mode run
// (o.Attach set) makes every check of the rows', and its identity check is the rows' ID legs (identityIDChecks) over what the API and the replies show;
// the job's name in the cluster's queue and the Allocation's tag are not read.
func modelChecks(row Row, o ModelServeObs) []modelCheck {
	var cs []modelCheck
	add := func(name string, f []string, facts string) {
		cs = append(cs, modelCheck{Name: name, Failures: f, Facts: facts})
	}
	if o.Attach != nil {
		f, facts := attachIdentityChecks(o)
		cs = append(cs, modelCheck{Name: modelIdentityName, Failures: f, Facts: facts, NotRead: attachIdentityWhy})
	} else {
		f := identityChecks(o.Identity)
		add(modelIdentityName, f, passWord(len(f) == 0))
	}
	f, facts := textCheck(o.Text)
	add("the text check", f, facts)
	f, facts = toolCheck(o.Tool)
	add("the tool check", f, facts)
	if row.ImageCheck {
		f, facts = imageCheck(row, o.Images)
		add("the image check", f, facts)
	}
	f, _ = fingerprintCheck(o.Text)
	add("the fingerprint check", f, "")
	add("the KV check", kvCheck(o), "")
	add("the throughput stream", throughputCheck(o.Stream), "")
	add("attribution", attributionChecks(o.Responses, o.Attributed), fmt.Sprintf("%d of %d responses carried it", o.Attributed, o.Responses))
	return cs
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
		f = append(f, c.Failures...)
	}
	return dedupe(f)
}

// attachIdentityWhy is what an attach-mode run does not read of the identity check: the job's name in the cluster's queue (liveRun.identityOf asks the batch for
// it, over ssh) and the Allocation's tag, which are the cluster's and the Allocation's. The rest of the check is made from what the API and the replies show
// (attachIdentityChecks).
const attachIdentityWhy = "the job's name in the cluster's queue and the Allocation's tag, which need the cluster"

// ModelAttachObs is what an attach-mode run attached to, beside the observation the flow made (ModelServeObs.Attach).
type ModelAttachObs struct {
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

// The shapes an attach-mode run's posted values must have: the deployment as <namespace>/<name> in DNS-1123 form, the model name as the API holds it (a
// name with a slash, as LLMLab's are), and a commit in hex.
var (
	attachTargetRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?/[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)
	modelNameRE    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/+-]{0,255}$`)
	attachCommitRE = regexp.MustCompile(`^[0-9a-f]{7,40}$`)
)

// attachIdentityChecks is the identity check of an attach-mode run: the rows' ID legs (identityIDChecks: a full deployment ID, its display form in the Instance's
// label and in the identity record's name, and the record's own labels) over what the API holds, and one more leg that only a run with replies has: every reply
// the run kept names, in its Hpcburst-Deployment-Id header, that same ID. They must all agree, and each must be well formed. The job's name in the queue and the
// Allocation's tag are not read (attachIdentityWhy).
func attachIdentityChecks(o ModelServeObs) (f []string, facts string) {
	if !o.Identity.Read {
		return []string{"the Instance's deployment ID was not read"}, ""
	}
	f = identityIDChecks(o.Identity)
	display := ""
	if fullDeploymentID.MatchString(o.Identity.DeploymentID) {
		display = o.Identity.DeploymentID[:12]
	}
	replies := 0
	if o.Attach != nil {
		for _, id := range o.Attach.ReplyIDs {
			replies++
			switch {
			case !deploymentIDRE.MatchString(id):
				f = append(f, "a reply's Hpcburst-Deployment-Id header is missing or is not a deployment ID's display form")
			case display != "" && id != display:
				f = append(f, "a reply's Hpcburst-Deployment-Id header names another deployment ID than the Instance's")
			}
		}
	}
	f = dedupe(f)
	return f, fmt.Sprintf("the Instance's deployment ID, its label, its identity record and the deployment ID of %d replies agree: %t", replies, len(f) == 0)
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
		f = append(f, c.Failures...)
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
func modelCheckLine(c modelCheck, o ModelServeObs, fp string) string {
	attach := o.Attach != nil
	verdict := "ok"
	if len(c.Failures) > 0 {
		verdict = "FAILED"
	}
	line := fmt.Sprintf("- %s: %s", c.Name, verdict)
	if c.Facts != "" {
		line += "; " + c.Facts
	}
	switch c.Name {
	case "the fingerprint check":
		line += fmt.Sprintf("; the text reply's system_fingerprint: %s; the verification record's: %s", postable(fp, modelFingerprintRE), postable(o.Record.Fingerprint, modelFingerprintRE))
	case "the KV check":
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
		line += fmt.Sprintf("; status.kvCacheTokens: %s; %s: %d; the verification record's maxModelLen: %d; the engine's logged \"GPU KV cache size\" (information): %s",
			kv, flag, o.AskedMaxModelLen, o.Record.MaxModelLen, logged)
		if !attach || o.LoggedKVRead {
			line += " tokens"
		}
	case "the throughput stream":
		source := "from the front's usage record"
		if attach {
			source = "from the client's first byte to the stream's end, as this run read it"
		}
		line += fmt.Sprintf("; %d completion tokens of the %d asked, cut: %t; %.1f tokens/s %s (information, no threshold)", o.Stream.Tokens, ModelStreamTokens,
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
	_, fp := fingerprintCheck(o.Text)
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
		a = &ModelAttachObs{}
	}
	var b strings.Builder
	first, rest, _ := strings.Cut(verdictLine(row, failures), "\n")
	b.WriteString(first + "; an attach-mode run against a live deployment\n")
	if rest != "" {
		b.WriteString(rest + "\n")
	}
	fmt.Fprintf(&b, "- the deployment checked: %s; the model: %s; every request named the deployment pinned to its Provider and ID; the run has no job of its own, and nothing was created, changed or deleted\n",
		postable(a.Target, attachTargetRE), postable(a.Model, modelNameRE))
	ran := postable(a.CheckCommit, attachCommitRE)
	if a.CheckDirty {
		ran += " with uncommitted changes to tracked files"
	}
	fmt.Fprintf(&b, "- the service runs from commit %s; this check ran from commit %s\n", postable(a.ServiceCommit, attachCommitRE), ran)
	b.WriteString(modelEngineLine("the deployment", o))
	_, fp := fingerprintCheck(o.Text)
	for _, c := range modelChecks(row, o) {
		b.WriteString(modelCheckLine(c, o, fp))
	}
	b.WriteString("- the staging the agent logged and the checkpoint's rehash (information, not checks): not read (attach mode)\n")
	return b.String()
}
