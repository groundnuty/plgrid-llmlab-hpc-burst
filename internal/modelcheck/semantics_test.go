package modelcheck

// The results of the checks (HBEP-10, Operator checks): ok, fail, unknown, notApplicable and notRead. A check is judged only on the replies of its own requests that got
// an HTTP response other than 401 or 403; no response at all, or a 401 or a 403, makes it unknown, never failed; and a failure judged on a real reply wins over every
// unknown. Each case here changes one thing of a healthy observation and says, by hand, the result of every check it touches; a check that is not named stays ok.

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
)

// chatBody is a chat completion's body as an engine writes it.
func chatBody(finish, content, fingerprint string, calls ...map[string]any) string {
	msg := map[string]any{"role": "assistant", "content": content}
	if len(calls) > 0 {
		msg["tool_calls"] = calls
	}
	body := map[string]any{"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}}}
	if fingerprint != "" {
		body["system_fingerprint"] = fingerprint
	}
	b, _ := json.Marshal(body)
	return string(b)
}

const (
	display = "0123456789ab"
	fullID  = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// healthy is an observation every check of which is ok: five replies attributed, all naming the Instance's ID, a KV cache above the context, a complete stream.
func healthy() Obs {
	kv := int64(266240)
	return Obs{
		Identity: Identity{Read: true, DeploymentID: fullID, DisplayLabel: display, IdentityRecord: "id-" + display, RecordDisplayLabel: display, RecordKind: "identity"},
		Engine:   EngineObs{Name: "vllm", Version: "0.35.0"}, AskedMaxModelLen: 262144,
		Text: Reply{Status: 200, Body: chatBody("stop", "391", "fp-1")},
		Tool: Reply{Status: 200, Body: chatBody("tool_calls", "", "fp-1", dryCall("function", "get_weather", `{"city":"Krakow"}`))},
		Images: []ImageObs{
			{"red", Reply{Status: 200, Body: chatBody("stop", "Red.", "fp-1")}},
			{"blue", Reply{Status: 200, Body: chatBody("stop", "Blue.", "fp-1")}},
		},
		Record:        RecordObs{Read: true, Fingerprint: "fp-1", EngineVersion: "0.35.0", MaxModelLen: 262144},
		KVCacheTokens: &kv,
		Stream:        Stream{Complete: true, Tokens: StreamTokens},
		Responses:     5, Attributed: 5,
		Attach: &AttachObs{ReplyIDs: []string{display, display, display, display, display}, IDRecomputed: true},
	}
}

func resultsOf(o Obs) map[string]Result {
	out := map[string]Result{}
	for _, c := range Checks(o, Options{Images: true, ListNotApplicable: true}) {
		out[c.Name] = c.Result
	}
	return out
}

func TestEachChecksResultFollowsWhatItWasJudgedOn(t *testing.T) {
	cut := func(string) Reply { return Reply{Status: 200, Body: `{"id":"chatcmpl","choices":[{"index":0,"mess`} }
	kv := func(n int64) *int64 { return &n }
	cases := []struct {
		name string
		edit func(o *Obs)
		want map[string]Result // the checks that are not ok
	}{
		{"healthy", func(o *Obs) {}, nil},
		// The text reply: no response or a refused key is unknown (and with it the fingerprint, which reads the same reply); any other response is judged.
		{"the text request got no response", func(o *Obs) { o.Text = Reply{NoAnswer: true} }, map[string]Result{NameText: ResultUnknown, NameFingerprint: ResultUnknown}},
		{"the text request was answered 401", func(o *Obs) { o.Text = Reply{Status: 401, Body: `{"error":{"code":"unauthorized"}}`} },
			map[string]Result{NameText: ResultUnknown, NameFingerprint: ResultUnknown}},
		{"the text request was answered 403", func(o *Obs) { o.Text = Reply{Status: 403} }, map[string]Result{NameText: ResultUnknown, NameFingerprint: ResultUnknown}},
		{"the front answered the text request 503", func(o *Obs) { o.Text = Reply{Status: 503, Body: `{"error":{"code":"no_ready_target"}}`} },
			map[string]Result{NameText: ResultFail, NameFingerprint: ResultFail}},
		{"the text reply got its headers and its body was cut", func(o *Obs) { o.Text = cut("") }, map[string]Result{NameText: ResultFail, NameFingerprint: ResultFail}},
		{"the text answer is wrong", func(o *Obs) { o.Text.Body = chatBody("stop", "392", "fp-1") }, map[string]Result{NameText: ResultFail}},
		{"the text reply was cut at max_tokens", func(o *Obs) { o.Text.Body = chatBody("length", "", "fp-1") }, map[string]Result{NameText: ResultFail}},
		{"the fingerprint is empty", func(o *Obs) { o.Text.Body = chatBody("stop", "391", "") }, map[string]Result{NameFingerprint: ResultFail}},
		// The tool reply.
		{"the tool request got no response", func(o *Obs) { o.Tool = Reply{NoAnswer: true} }, map[string]Result{NameTool: ResultUnknown}},
		{"the tool request was answered 403", func(o *Obs) { o.Tool = Reply{Status: 403} }, map[string]Result{NameTool: ResultUnknown}},
		{"the front answered the tool request 503", func(o *Obs) { o.Tool = Reply{Status: 503} }, map[string]Result{NameTool: ResultFail}},
		{"the tool call is missing", func(o *Obs) { o.Tool.Body = chatBody("stop", "It is fine.", "fp-1") }, map[string]Result{NameTool: ResultFail}},
		{"the tool is not applicable", func(o *Obs) { o.ToolNotApplicable, o.Tool = true, Reply{} }, map[string]Result{NameTool: ResultNotApplicable}},
		// The images: a failure on one reply wins over an unknown on the other.
		{"the red image request got no response", func(o *Obs) { o.Images[0].Reply = Reply{NoAnswer: true} }, map[string]Result{NameImage: ResultUnknown}},
		{"the red image got no response and the blue one names the wrong colour", func(o *Obs) {
			o.Images[0].Reply = Reply{NoAnswer: true}
			o.Images[1].Reply.Body = chatBody("stop", "Red.", "fp-1")
		}, map[string]Result{NameImage: ResultFail}},
		// The stream.
		{"the stream got no response", func(o *Obs) { o.Stream = Stream{NoAnswer: true, Error: "no reply"} }, map[string]Result{NameStream: ResultUnknown}},
		{"the stream was answered 401", func(o *Obs) { o.Stream = Stream{NoAnswer: true} }, map[string]Result{NameStream: ResultUnknown}},
		{"the stream got its headers and broke off", func(o *Obs) { o.Stream = Stream{CutBy: "client", Tokens: 12} }, map[string]Result{NameStream: ResultFail}},
		{"the stream is short", func(o *Obs) { o.Stream.Tokens = 1000 }, map[string]Result{NameStream: ResultFail}},
		// Attribution and the replies' deployment-ID header: a reply that is not judged leaves both unknown; a judged reply that fails wins.
		{"one request got no HTTP response", func(o *Obs) {
			o.Attach.Unjudged, o.Responses, o.Attributed, o.Attach.ReplyIDs = 1, 4, 4, o.Attach.ReplyIDs[:4]
		},
			map[string]Result{NameAttribution: ResultUnknown, NameIdentity: ResultUnknown}},
		{"one request was answered 401, and a judged reply is not attributed", func(o *Obs) {
			o.Attach.Unjudged, o.Responses, o.Attributed, o.Attach.ReplyIDs = 1, 4, 3, o.Attach.ReplyIDs[:4]
		}, map[string]Result{NameAttribution: ResultFail, NameIdentity: ResultUnknown}},
		{"one request was answered 401, and a judged reply names another deployment", func(o *Obs) {
			o.Attach.Unjudged, o.Responses, o.Attributed, o.Attach.ReplyIDs = 1, 4, 4, []string{display, "ffffffffffff", display, display}
		}, map[string]Result{NameAttribution: ResultUnknown, NameIdentity: ResultFail}},
		{"no response at all, judged or not", func(o *Obs) { o.Responses, o.Attributed, o.Attach.ReplyIDs = 0, 0, nil }, map[string]Result{NameAttribution: ResultFail}},
		// The identity: the API's legs fail, and a record that could not be read leaves them unknown.
		{"the Instance's label is another's", func(o *Obs) { o.Identity.DisplayLabel = "ffffffffffff" }, map[string]Result{NameIdentity: ResultFail}},
		{"the identity record is missing", func(o *Obs) { o.Identity.RecordDisplayLabel, o.Identity.RecordKind = "", "" }, map[string]Result{NameIdentity: ResultFail}},
		{"the identity record could not be read", func(o *Obs) { o.Identity.RecordDisplayLabel, o.Identity.RecordKind, o.Identity.Unread = "", "", true },
			map[string]Result{NameIdentity: ResultUnknown}},
		{"the identity record could not be read and the label is another's", func(o *Obs) {
			o.Identity.RecordDisplayLabel, o.Identity.RecordKind, o.Identity.Unread, o.Identity.DisplayLabel = "", "", true, "ffffffffffff"
		}, map[string]Result{NameIdentity: ResultFail}},
		// The KV cache.
		{"status.kvCacheTokens is unset", func(o *Obs) { o.KVCacheTokens = nil }, map[string]Result{NameKV: ResultFail}},
		{"status.kvCacheTokens is unset because the Instance could not be read", func(o *Obs) { o.KVCacheTokens, o.Attach.UnreadKV = nil, true }, map[string]Result{NameKV: ResultUnknown}},
		// Each observation carries whether its OWN read succeeded: a later read that failed (the throughput's) changes nothing of what the KV read showed.
		{"status.kvCacheTokens is unset and only the throughput read failed", func(o *Obs) { o.KVCacheTokens, o.Attach.UnreadThroughput = nil, true }, map[string]Result{NameKV: ResultFail}},
		{"status.kvCacheTokens is below the flag and only the throughput read failed", func(o *Obs) { o.KVCacheTokens, o.Attach.UnreadThroughput = kv(100000), true }, map[string]Result{NameKV: ResultFail}},
		{"the throughput read failed beside a healthy KV cache", func(o *Obs) { o.Attach.UnreadThroughput = true }, nil},
		{"status.kvCacheTokens is below the flag and the record could not be read: the failure wins", func(o *Obs) { o.KVCacheTokens, o.Record, o.Attach.UnreadRecord = kv(100000), RecordObs{}, true },
			map[string]Result{NameKV: ResultFail}},
		{"the verification record could not be read", func(o *Obs) { o.Record, o.Attach.UnreadRecord = RecordObs{}, true }, map[string]Result{NameKV: ResultUnknown}},
		{"the verification record is not there", func(o *Obs) { o.Record = RecordObs{} }, map[string]Result{NameKV: ResultFail}},
		{"the engine's context is lower than the flag", func(o *Obs) { o.Record.MaxModelLen = 32768 }, map[string]Result{NameKV: ResultFail}},
		{"the KV cache is one token short of the flag", func(o *Obs) { o.KVCacheTokens = kv(262143) }, map[string]Result{NameKV: ResultFail}},
		{"the KV cache equals the flag", func(o *Obs) { o.KVCacheTokens = kv(262144) }, nil},
		// No max-model-len flag: the record's maxModelLen is the engine's own context, and the KV cache must hold it.
		{"no flag, the KV cache holds the engine's context", func(o *Obs) { o.NoMaxModelLenFlag, o.AskedMaxModelLen = true, 0 }, nil},
		{"no flag, the KV cache is below the engine's context", func(o *Obs) { o.NoMaxModelLenFlag, o.AskedMaxModelLen, o.KVCacheTokens = true, 0, kv(100000) }, map[string]Result{NameKV: ResultFail}},
		{"no flag, and the record holds no maxModelLen", func(o *Obs) { o.NoMaxModelLenFlag, o.AskedMaxModelLen, o.Record.MaxModelLen = true, 0, 0 }, map[string]Result{NameKV: ResultFail}},
		{"a flag that is not a positive number", func(o *Obs) { o.AskedMaxModelLen = 0 }, map[string]Result{NameKV: ResultFail}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := healthy()
			c.edit(&o)
			got := resultsOf(o)
			for _, name := range []string{NameIdentity, NameText, NameTool, NameImage, NameFingerprint, NameKV, NameStream, NameAttribution} {
				want, ok := c.want[name]
				if !ok {
					want = ResultOK
				}
				if got[name] != want {
					t.Errorf("%s: %q, want %q", name, got[name], want)
				}
			}
		})
	}
}

// A live row made the deployment itself: it counts an unknown as the failure it always was, with the words it always had (the dry dump of its cases is byte-identical to
// before), while the shared package reports the two apart.
func TestALiveRowCountsAnUnknownAsItsOldFailure(t *testing.T) {
	o := healthy()
	o.Text = Reply{NoAnswer: true}
	var problems, failures []string
	for _, c := range Checks(o, Options{Images: true}) {
		problems = append(problems, c.Problems()...)
		failures = append(failures, c.Failures()...)
	}
	want := []string{"the text check: the front gave no answer", "the fingerprint check: the text reply could not be read, so its system_fingerprint is unknown"}
	if !slices.Equal(problems, want) {
		t.Errorf("a row's failures: %q, want %q", problems, want)
	}
	if len(failures) != 0 {
		t.Errorf("the shared package calls them failures: %q", failures)
	}
}

// The verdict: fail when a check failed (and a failure wins over every unknown), unknown when none failed and a check is unknown or a condition decided before any request
// holds, pass when every check is ok, notApplicable or notRead. Unknown is never a pass.
func TestTheVerdictOfAListOfChecks(t *testing.T) {
	mk := func(rs ...Result) []Check {
		var cs []Check
		for i, r := range rs {
			c := Check{Name: fmt.Sprintf("check %d", i), Result: r}
			switch r {
			case ResultFail:
				c.Findings = failing(fmt.Sprintf("check %d failed", i))
			case ResultUnknown:
				c.Findings = []Finding{{Text: fmt.Sprintf("check %d is unknown", i), Unknown: true}}
			}
			cs = append(cs, c)
		}
		return cs
	}
	for _, c := range []struct {
		name    string
		checks  []Check
		pre     []string
		want    Verdict
		reasons []string
	}{
		{"all ok, not applicable or not read", mk(ResultOK, ResultNotApplicable, ResultNotRead, ResultOK), nil, VerdictPass, nil},
		{"one failed", mk(ResultOK, ResultFail), nil, VerdictFail, []string{"check 1 failed"}},
		{"one unknown", mk(ResultOK, ResultUnknown), nil, VerdictUnknown, []string{"check 1 is unknown"}},
		{"a failure wins over an unknown", mk(ResultUnknown, ResultFail, ResultUnknown), nil, VerdictFail, []string{"check 1 failed"}},
		{"a condition decided before any request, and every check ok", mk(ResultOK), []string{"no ready Instance"}, VerdictUnknown, []string{"no ready Instance"}},
		{"a condition and a failure: the failure wins", mk(ResultFail), []string{"no ready Instance"}, VerdictFail, []string{"check 0 failed"}},
		{"no checks and no condition is no pass of anything, but is not unknown either", nil, nil, VerdictPass, nil},
	} {
		v, reasons := JudgeChecks(c.checks, c.pre)
		if v != c.want || !slices.Equal(reasons, c.reasons) {
			t.Errorf("%s: %s %q, want %s %q", c.name, v, reasons, c.want, c.reasons)
		}
	}
}
