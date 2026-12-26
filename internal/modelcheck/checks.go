// Package modelcheck is the model checks of HBEP-10's "Operator checks" (issue #735 for the checks, #834 for the command): the requests that prove a served
// model, the judgement of their replies and of the Instance's own status, and the read-only world that runs them against a deployment a stack already serves.
// It is the one code that the live model rows (internal/alpha) and the command `hpcburst check` (internal/agentcli) both call, and it is shipped: it imports
// no test harness, and nothing of it imports internal/alpha, the rehearsal's stack or the fake Slurm (go list -deps shows it).
//
// The files:
//
//   - requests.go: the bodies of the requests, one per check, and the PNGs of the image check;
//   - run.go: the sequencer, the order of the steps over the seam (World) that the live rows and the attach world implement;
//   - checks.go: the checks, each over the replies of its own requests and the Instance's status, with the words of its failures;
//   - types.go: what a run saw (Obs) and the results (Check);
//   - attach.go and attach_reader.go: the attach-mode world, which reads the API through a client.Reader and sends one kind of request to the front. The guard
//     test (guard_test.go) parses these files.
package modelcheck

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// reasoningCutWords say a thinking model's reply was cut at max_tokens before it finished (finish_reason "length"): a failure of its own, never a
// wrong answer (the science agent's note on #735). Each check tests it first and judges nothing of the answer, the call or the colour after it.
const reasoningCutWords = "reasoning cut at max_tokens (finish_reason \"length\"), so the reply was not judged"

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
//     active can leave the bare "call:NAME{" alone in the content, which bareGemmaCall matches (and "call: " in prose does not).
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
	bareCallName = regexp.MustCompile(`\{\s*"name"\s*:`)
	bareCallArgs = regexp.MustCompile(`"args"\s*:`)
	// bareGemmaCall is Gemma 4's call with its special-token markers stripped: "call:" then a function name and "{" at once.
	bareGemmaCall = regexp.MustCompile(`\bcall:[A-Za-z_][A-Za-z0-9_.-]*\{`)
)

// answerRE is the arithmetic answer as a whole number: 391 and not 3910 or a number that holds it.
var answerRE = regexp.MustCompile(`\b391\b`)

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
func readChat(what string, r Reply) (chatRead, []string) {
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
func textCheck(r Reply) (f []string, facts string) {
	c, bad := readChat("the text check", r)
	if bad != nil {
		return bad, readFacts(r)
	}
	facts = fmt.Sprintf("HTTP 200; finish_reason %s", finishWord(c.Finish))
	if c.Finish == "length" {
		return []string{"the text check: " + reasoningCutWords}, facts
	}
	if c.Finish != "stop" {
		f = append(f, fmt.Sprintf("the text check: finish_reason is %s, want \"stop\"", finishWord(c.Finish)))
	}
	has := answerRE.MatchString(c.Content)
	facts += fmt.Sprintf("; the answer 391 as a whole number is in message.content: %t", has)
	if !has {
		f = append(f, "the text check: message.content does not hold the answer 391 as a whole number (the reasoning text does not count)")
	}
	return f, facts
}

// readFacts is what a reply that could not be read as a chat completion shows of itself, in words.
func readFacts(r Reply) string {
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
	if c.Name != ToolName {
		return "names another function than " + ToolName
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
	if bareGemmaCall.MatchString(content) {
		return "call:<name>{", false
	}
	return "", bareCallName.MatchString(content) && bareCallArgs.MatchString(content)
}

// toolCheck is the tool-call request: HTTP 200, finish_reason "tool_calls", at least one message.tool_calls entry that is a function call of get_weather
// whose arguments parse as a JSON object with a non-empty string city, and no raw tool-call markup in message.content. An HTTP 200 alone is a failure.
func toolCheck(r Reply) (f []string, facts string) {
	c, bad := readChat("the tool check", r)
	if bad != nil {
		return bad, readFacts(r)
	}
	facts = fmt.Sprintf("HTTP 200; finish_reason %s; %d tool call(s)", finishWord(c.Finish), len(c.Calls))
	if c.Finish == "length" {
		return []string{"the tool check: " + reasoningCutWords}, facts
	}
	if c.Finish != "tool_calls" {
		f = append(f, fmt.Sprintf("the tool check: finish_reason is %s, want \"tool_calls\"", finishWord(c.Finish)))
	}
	good := false
	for _, call := range c.Calls {
		good = good || toolCallProblem(call) == ""
	}
	facts += fmt.Sprintf("; a %s call with a city: %t", ToolName, good)
	switch {
	case len(c.Calls) == 0:
		f = append(f, "the tool check: message.tool_calls is empty, so the reply holds no tool call (an HTTP 200 alone is none)")
	case !good:
		f = append(f, fmt.Sprintf("the tool check: no message.tool_calls entry is a %s call with a city: the first %s", ToolName, toolCallProblem(c.Calls[0])))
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

// imageCheck is the image requests of a run with the image check (enabled): both colours are asked, and each reply's message.content, lowercased, holds its own colour
// as a word and not the other's, so that the answer depends on the image and no single fixed answer passes. A reply cut at max_tokens is its own failure.
func imageCheck(imgs []ImageObs, enabled bool) (f []string, facts string) {
	if !enabled {
		return nil, ""
	}
	asked := map[string]int{}
	for _, im := range imgs {
		asked[im.Colour]++
	}
	for _, c := range Colours {
		if asked[c.Word] != 1 {
			f = append(f, "the image check: the run did not ask each of the two colours (red and blue) once, so no answer is shown to depend on the image")
			break
		}
	}
	var parts []string
	for _, im := range imgs {
		what := "the image check, the " + im.Colour + " image"
		other := ""
		for _, c := range Colours {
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
			f = append(f, what+": "+reasoningCutWords)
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
func fingerprintCheck(text Reply) (f []string, fp string) {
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
func kvCheck(o Obs) []string {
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

// throughputCheck: the stream is complete, not cut, and its usage's completion tokens are exactly StreamTokens. Its rate is information.
func throughputCheck(s Stream) []string {
	var f []string
	switch {
	case s.CutBy != "":
		f = append(f, "the throughput stream was cut")
	case !s.Complete:
		f = append(f, "the throughput stream did not finish by its completion rule")
	}
	if s.Tokens != StreamTokens {
		f = append(f, fmt.Sprintf("the throughput stream's usage counts %d completion tokens, want exactly %d", s.Tokens, StreamTokens))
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

// FingerprintOf is the system_fingerprint of the text check's reply, for the readings beside the fingerprint check; "" when the reply cannot be read as a chat
// completion or carries none.
func FingerprintOf(text Reply) string {
	_, fp := fingerprintCheck(text)
	return fp
}

// The checks' names, as they are written in a post and in a report: the one place they are written.
const (
	NameIdentity    = "the deployment ID under its tag"
	NameText        = "the text check"
	NameTool        = "the tool check"
	NameImage       = "the image check"
	NameFingerprint = "the fingerprint check"
	NameKV          = "the KV check"
	NameStream      = "the throughput stream"
	NameAttribution = "attribution"
)

// Options say how Checks judges a run.
type Options struct {
	// Images says the run sent the image requests: the image check is made.
	Images bool
	// Identity, when set, is the identity check as the caller made it. A live row sets it: its check also reads the job's name under its tag, which the
	// cluster holds and no observation here does. When it is nil the identity check is made from the observation's own legs (an attach-mode run's:
	// AttachIdentityChecks).
	Identity *Check
}

// Checks are the run's checks in the order a post lists them: the deployment ID, the text, the tool call, the images when asked, the fingerprint, the KV cache,
// the throughput stream, and attribution. They read the observation alone (the cluster's record of a row's jobs is internal/alpha's).
func Checks(o Obs, opt Options) []Check {
	var cs []Check
	add := func(name string, f []string, facts string) {
		cs = append(cs, Check{Name: name, Failures: f, Facts: facts})
	}
	if opt.Identity != nil {
		cs = append(cs, *opt.Identity)
	} else {
		f, facts := AttachIdentityChecks(o)
		cs = append(cs, Check{Name: NameIdentity, Failures: f, Facts: facts, NotRead: IdentityNotRead})
	}
	f, facts := textCheck(o.Text)
	add(NameText, f, facts)
	f, facts = toolCheck(o.Tool)
	add(NameTool, f, facts)
	if opt.Images {
		f, facts = imageCheck(o.Images, true)
		add(NameImage, f, facts)
	}
	f, _ = fingerprintCheck(o.Text)
	add(NameFingerprint, f, "")
	add(NameKV, kvCheck(o), "")
	add(NameStream, throughputCheck(o.Stream), "")
	add(NameAttribution, attributionChecks(o.Responses, o.Attributed), fmt.Sprintf("%d of %d responses carried it", o.Attributed, o.Responses))
	return cs
}

// IdentityIDChecks is the part of a row's identity check that reads the deployment ID alone: the Instance carries a full deployment ID, its display form in its
// label, and the identity record it names exists for that ID. It needs nothing of the cluster, only the Instance and the record from the API, so an
// attach-mode run makes it, and the rows make it as part of their own identity check, with the same words.
func IdentityIDChecks(o Identity) []string {
	var f []string
	if !FullIDRE.MatchString(o.DeploymentID) {
		f = append(f, "the Instance carries no full deployment ID")
	} else {
		display := o.DeploymentID[:12]
		if o.DisplayLabel != display || o.IdentityRecord != "id-"+display {
			f = append(f, "the Instance's deployment-ID label or identity record is not its ID's display form")
		}
		if o.RecordDisplayLabel != display || o.RecordKind != v1alpha1.RecordIdentity {
			f = append(f, "the identity record the Instance names is missing or not for its deployment ID")
		}
	}
	return f
}

// IdentityNotRead is what an attach-mode run does not read of the identity check: the job's name in the cluster's queue and the Allocation's tag, which are the
// cluster's and the Allocation's. The rest of the check is made from what the API and the replies show (AttachIdentityChecks).
const IdentityNotRead = "the job's name in the cluster's queue and the Allocation's tag, which need the cluster"

// AttachIdentityChecks is the identity check of an attach-mode run: the rows' ID legs (IdentityIDChecks: a full deployment ID, its display form in the
// Instance's label and in the identity record's name, and the record's own labels) over what the API holds, and one more leg that only a run with replies has:
// every reply the run kept names, in its Hpcburst-Deployment-Id header, that same ID. They must all agree, and each must be well formed. The job's name in the
// queue and the Allocation's tag are not read (IdentityNotRead).
func AttachIdentityChecks(o Obs) (f []string, facts string) {
	if !o.Identity.Read {
		return []string{"the Instance's deployment ID was not read"}, ""
	}
	f = IdentityIDChecks(o.Identity)
	display := ""
	if FullIDRE.MatchString(o.Identity.DeploymentID) {
		display = o.Identity.DeploymentID[:12]
	}
	replies := 0
	if o.Attach != nil {
		for _, id := range o.Attach.ReplyIDs {
			replies++
			switch {
			case !DisplayIDRE.MatchString(id):
				f = append(f, "a reply's Hpcburst-Deployment-Id header is missing or is not a deployment ID's display form")
			case display != "" && id != display:
				f = append(f, "a reply's Hpcburst-Deployment-Id header names another deployment ID than the Instance's")
			}
		}
	}
	f = dedupe(f)
	return f, fmt.Sprintf("the Instance's deployment ID, its label, its identity record and the deployment ID of %d replies agree: %t", replies, len(f) == 0)
}

// dedupe keeps the first of each string, in order.
func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
