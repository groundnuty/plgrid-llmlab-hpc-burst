package alpha

// The model rows' (sanomodel.go) own tests, with no stack and no cluster: the rows as the ruling declares them, the bodies of the flow's requests, the
// markers of a tool call that no parser took out, the verdict's seams, and the first clock that decides what a job that never starts is.
// Every expected value is typed here by hand.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image/png"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A third model is one constructor, a line in SanoModelRows and one in the registry, and the facts typed for the dry run: none of the three is left out unseen.
func TestEverySanoModelRowIsRegisteredAndHasItsTypedFacts(t *testing.T) {
	for _, m := range SanoModelRows() {
		if r, ok := RowByName(m.Name); !ok || !reflect.DeepEqual(r, m) {
			t.Errorf("%s is a model row and not, as it is, a row of the registry", m.Name)
		}
		if _, ok := dryModelFacts[m.Name]; !ok {
			t.Errorf("%s has no typed facts in dryModelFacts (its example's max-model-len and engine version)", m.Name)
		}
		if !m.KeepMaxModelLen || m.Cluster != "sano" || m.PostsTo != "#735" {
			t.Errorf("%s is not built by sanoModelRow: %+v", m.Name, m)
		}
	}
	for _, r := range Rows() {
		if IsSanoModel(r.Name) != (r.KeepMaxModelLen) {
			t.Errorf("%s: IsSanoModel is %t and KeepMaxModelLen %t: the only rows that keep their example's max-model-len are the model rows", r.Name, IsSanoModel(r.Name), r.KeepMaxModelLen)
		}
	}
}

func TestTheModelRowsAreDeclaredAsTheRulingSays(t *testing.T) {
	for _, c := range []struct {
		name, deployment string
		images           bool
	}{
		{"alpha-sano-model-nanbeige", "modeldeployment-sano-nanbeige43-3b.yaml", false},
		{"alpha-sano-model-inkling", "modeldeployment-sano-inkling-2-mini.yaml", true},
	} {
		r, ok := RowByName(c.name)
		if !ok {
			t.Fatalf("no row %s", c.name)
		}
		want := Row{Name: c.name, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: 106 * time.Minute, Budget: 150 * time.Minute, MostJobs: 1, PostsTo: "#735",
			Deployment: c.deployment, ProviderStaging: true, KeepMaxModelLen: true, ImageCheck: c.images}
		if !reflect.DeepEqual(r, want) {
			t.Errorf("%s is\n  %+v\nwant\n  %+v", c.name, r, want)
		}
		if !IsSanoModel(c.name) {
			t.Errorf("IsSanoModel(%q) is false", c.name)
		}
	}
	if IsSanoModel(SanoServeName) || IsSanoModel("alpha-sano-model") {
		t.Error("IsSanoModel takes a row that is not a model row")
	}
}

// The first clock of a model row (one job, a 106-minute lease, no start wait) is cut a minute before the deployment's first end, 106 - 15 - 1 = 90 minutes,
// when the wait asked is longer: the script's default is two hours. The marker of a job that never starts then names that end, which is why the script's
// not_run_verdict lists these rows beside the serve row's (hack/live-checks.sh, first_end_marker).
func TestAModelRowsFirstClockIsCutAtItsDeploymentsFirstEnd(t *testing.T) {
	for _, name := range []string{"alpha-sano-model-nanbeige", "alpha-sano-model-inkling"} {
		row := rowOf(name)
		bound, pastEnd := FirstClock(row, 2*time.Hour, 106*time.Minute, 15*time.Minute)
		if bound != 90*time.Minute || !pastEnd {
			t.Errorf("%s: a 2 h wait is %s, past the end %t; want 1h30m0s, true", name, bound, pastEnd)
		}
		if bound, pastEnd = FirstClock(row, 30*time.Minute, 106*time.Minute, 15*time.Minute); bound != 30*time.Minute || pastEnd {
			t.Errorf("%s: a 30 min wait is %s, past the end %t; want 30m0s, false", name, bound, pastEnd)
		}
		note := NotRunNote(row, 2*time.Hour, &NotStartedError{Bound: 90 * time.Minute, PastEnd: true})
		if !strings.Contains(note, "a minute before the deployment's first end") {
			t.Errorf("%s: the marker of a job still pending at its first end is %q", name, note)
		}
	}
}

func decodeBody(t *testing.T, body string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("the body is not JSON: %v: %s", err, body)
	}
	return m
}

func TestTheFlowsBodiesAreTheRequestsTheRulingAsks(t *testing.T) {
	user := func(m map[string]any) map[string]any {
		msgs := m["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("%d messages, want 1", len(msgs))
		}
		msg := msgs[0].(map[string]any)
		if msg["role"] != "user" {
			t.Errorf("the message's role is %v, want user", msg["role"])
		}
		return msg
	}
	// The text request.
	m := decodeBody(t, TextBody("some/model"))
	if m["model"] != "some/model" || m["max_tokens"] != float64(8192) || user(m)["content"] != "What is 17 times 23? Reply with the number only." {
		t.Errorf("the text body is %v", m)
	}
	if _, has := m["tools"]; has {
		t.Error("the text body offers tools")
	}
	// The tool request: one function with the brief's parameters, tool_choice "auto" and never a named or required choice.
	m = decodeBody(t, ToolBody("some/model"))
	if m["model"] != "some/model" || m["max_tokens"] != float64(8192) || user(m)["content"] != "What is the weather in Krakow right now? Use the tool." {
		t.Errorf("the tool body is %v", m)
	}
	if m["tool_choice"] != "auto" {
		t.Errorf("tool_choice is %v, want the string auto: a named or required choice is guided decoding and bypasses the parser", m["tool_choice"])
	}
	tools := m["tools"].([]any)
	if len(tools) != 1 || tools[0].(map[string]any)["type"] != "function" {
		t.Fatalf("tools is %v, want one function", tools)
	}
	fn := tools[0].(map[string]any)["function"].(map[string]any)
	var params any
	if err := json.Unmarshal([]byte(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`), &params); err != nil {
		t.Fatal(err)
	}
	if fn["name"] != "get_weather" || !reflect.DeepEqual(fn["parameters"], params) {
		t.Errorf("the function is %v", fn)
	}
	// The image requests: the question and the image, as a content-part array; a 64 by 64 PNG of the colour, red (220,20,20) and blue (20,40,220).
	for _, c := range []struct {
		word    string
		r, g, b uint32
	}{{"red", 220, 20, 20}, {"blue", 20, 40, 220}} {
		var colour *ModelColour
		for i := range ModelColours {
			if ModelColours[i].Word == c.word {
				colour = &ModelColours[i]
			}
		}
		if colour == nil {
			t.Fatalf("no colour %s among the row's", c.word)
		}
		m = decodeBody(t, ImageBody("some/model", SolidPNG(colour.RGBA)))
		parts := user(m)["content"].([]any)
		if len(parts) != 2 {
			t.Fatalf("the %s image's content has %d parts, want 2", c.word, len(parts))
		}
		if p := parts[0].(map[string]any); p["type"] != "text" || p["text"] != "What single colour fills this image? Answer with one word." {
			t.Errorf("the question part is %v", p)
		}
		p := parts[1].(map[string]any)
		url, ok := strings.CutPrefix(p["image_url"].(map[string]any)["url"].(string), "data:image/png;base64,")
		if p["type"] != "image_url" || !ok {
			t.Fatalf("the image part is %v, want an image_url that is a base64 PNG data URL", p)
		}
		raw, err := base64.StdEncoding.DecodeString(url)
		if err != nil {
			t.Fatal(err)
		}
		img, err := png.Decode(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if b := img.Bounds(); b.Dx() != 64 || b.Dy() != 64 {
			t.Errorf("the %s image is %dx%d, want 64x64", c.word, b.Dx(), b.Dy())
		}
		for _, xy := range [][2]int{{0, 0}, {32, 32}, {63, 63}, {0, 63}} {
			r, g, b, _ := img.At(xy[0], xy[1]).RGBA()
			if r>>8 != c.r || g>>8 != c.g || b>>8 != c.b {
				t.Errorf("the %s image at %v is (%d,%d,%d), want (%d,%d,%d)", c.word, xy, r>>8, g>>8, b>>8, c.r, c.g, c.b)
			}
		}
		if m["max_tokens"] != float64(8192) {
			t.Errorf("the %s image asks max_tokens %v, want 8192", c.word, m["max_tokens"])
		}
	}
	// The stream: exactly 1024 tokens whatever the model would say, with the usage the front's record counts from.
	m = decodeBody(t, StreamBody("some/model"))
	opts, _ := m["stream_options"].(map[string]any)
	if m["max_tokens"] != float64(1024) || m["min_tokens"] != float64(1024) || m["ignore_eos"] != true || m["stream"] != true || opts["include_usage"] != true {
		t.Errorf("the stream body is %v", m)
	}
}

// The markers are the parsers' own, typed here from vLLM's sources (qwen3_coder's: vllm/parser/qwen3.py:42-50; inkling's: vllm/parser/inkling.py:187-196;
// mistral's: mistral_common's SpecialTokens tool_calls, args and call_id; gemma4's: vllm/parser/gemma4.py:41-43; phi4_mini_json's:
// vllm/tool_parsers/phi4mini_tool_parser.py:52 and :60), and each alone in a content is a tool call the parser did not take out, even beside a call
// that is well formed.
func TestAContentThatHoldsAnyToolCallMarkerFailsTheToolCheck(t *testing.T) {
	typed := []string{
		"<tool_call>", "</tool_call>", "<function=", "</function>", "<parameter=", "</parameter>",
		"<|message_model|>", "<|content_invoke_tool_json|>", "<|content_invoke_tool_text|>", "<|content_tool_error|>", "<|end_message|>",
		"[TOOL_CALLS]", "[ARGS]", "[CALL_ID]", "<|tool_call>", "<tool_call|>", `<|"|>`, "functools[", "<|tool_call|>", "<|/tool_call|>",
	}
	if got := slices.Clone(ToolCallMarkup); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(typed))) {
		t.Errorf("ToolCallMarkup is %q, want %q", got, typed)
	}
	reply := func(content string) ModelReply {
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"finish_reason": "tool_calls", "message": map[string]any{"content": content,
			"tool_calls": []any{dryCall("function", "get_weather", `{"city":"Krakow"}`)}}}}})
		return ModelReply{Status: 200, Body: string(b)}
	}
	for _, m := range typed {
		f, _ := toolCheck(reply("before " + m + " after"))
		if want := `the tool check: message.content holds raw tool-call markup (` + strconv.Quote(m) + `): the parser did not take the call out`; !slices.Equal(f, []string{want}) {
			t.Errorf("marker %q: failures %q, want %q", m, f, want)
		}
	}
	// A bare JSON call needs both its name and its args; one alone is no call.
	for _, c := range []struct {
		content string
		bare    bool
	}{
		{`{"name":"get_weather","args":{"city":"Krakow"}}`, true},
		{`Sure: { "name" : "get_weather" , "args" : {"city":"Krakow"} }`, true},
		{`{"name":"get_weather"}`, false},
		{`{"args":{"city":"Krakow"}}`, false},
		{`my name is "args": none`, false},
		{"", false},
	} {
		f, _ := toolCheck(reply(c.content))
		if got := len(f) == 1 && strings.Contains(f[0], "a bare JSON tool call"); got != c.bare {
			t.Errorf("content %q: failures %q, bare JSON call detected %t, want %t", c.content, f, got, c.bare)
		}
	}
}

// The image check asks both colours, each once. One asked, or the same twice, shows no answer to depend on the image, whatever the answers say.
func TestTheImageCheckAsksEachOfTheTwoColoursOnce(t *testing.T) {
	answer := func(word string) ModelReply {
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"content": word}}}})
		return ModelReply{Status: 200, Body: string(b)}
	}
	const ask = "the image check: the run did not ask each of the two colours (red and blue) once, so no answer is shown to depend on the image"
	inkling := rowOf(SanoModelInklingName)
	for _, c := range []struct {
		name string
		imgs []ModelImageObs
		want []string
	}{
		{"both", []ModelImageObs{{"red", answer("red")}, {"blue", answer("blue")}}, nil},
		{"none", nil, []string{ask}},
		{"red only", []ModelImageObs{{"red", answer("red")}}, []string{ask}},
		{"red twice", []ModelImageObs{{"red", answer("red")}, {"red", answer("red")}}, []string{ask}},
		{"another colour", []ModelImageObs{{"red", answer("red")}, {"green", answer("green")}}, []string{ask}},
	} {
		if f, _ := imageCheck(inkling, c.imgs); !slices.Equal(f, c.want) {
			t.Errorf("%s: failures %q, want %q", c.name, f, c.want)
		}
	}
	// A row without the image check judges no image: Nanbeige takes none.
	if f, facts := imageCheck(rowOf(SanoModelNanbeigeName), nil); len(f) != 0 || facts != "" {
		t.Errorf("a row with no image check fails %q (%q)", f, facts)
	}
}

func TestModelRecordOfReadsTheThreeFactsOfTheRecord(t *testing.T) {
	got := ModelRecordOf([]byte(`{"instance":"x","fingerprint":"fp-1","engineVersion":"0.35.0","maxModelLen":262144,"verdict":"Pass"}`))
	if want := (ModelRecordObs{Read: true, Fingerprint: "fp-1", EngineVersion: "0.35.0", MaxModelLen: 262144}); got != want {
		t.Errorf("read %+v, want %+v", got, want)
	}
	if got := ModelRecordOf([]byte(`{"verdict":"Pass"}`)); got != (ModelRecordObs{Read: true}) {
		t.Errorf("a record with none of them reads %+v, want read with the zero values", got)
	}
	if got := ModelRecordOf([]byte(`not json`)); got.Read {
		t.Errorf("a body that is not JSON reads as %+v", got)
	}
}

// The KV check needs the example's max-model-len: a run that did not read it cannot judge the engine's against it.
func TestTheKVCheckNeedsTheExamplesMaxModelLen(t *testing.T) {
	kv := int64(500000)
	o := ModelServeObs{KVCacheTokens: &kv, Record: ModelRecordObs{Read: true, MaxModelLen: 131072}}
	if f := kvCheck(o); !slices.Equal(f, []string{"the KV check: the example's max-model-len was not read, so the engine's cannot be judged against it"}) {
		t.Errorf("failures %q", f)
	}
	o.AskedMaxModelLen = 131072
	if f := kvCheck(o); len(f) != 0 {
		t.Errorf("a healthy KV check fails %q", f)
	}
}

// A post carries no text the engine or the model wrote: a version, a digest, a fingerprint or a duration of another shape is posted in words.
func TestAPostCarriesValuesOfTheirShapeAlone(t *testing.T) {
	row := rowOf(SanoModelNanbeigeName)
	o := ModelServeObs{Engine: ModelEngineObs{Name: "vllm", Version: "/some/path 1.0", ImageDigest: "not-a-digest"}, Record: ModelRecordObs{EngineVersion: "x y", Fingerprint: "a b/../c"}}
	post := modelServePost(row, o, []string{"x"})
	for _, banned := range []string{"/some/path", "not-a-digest", "x y", "a b/../c"} {
		if strings.Contains(post, banned) {
			t.Errorf("the post carries %q:\n%s", banned, post)
		}
	}
	if !strings.Contains(post, "image digest (present, of a shape that is not posted)") {
		t.Errorf("the post does not say the digest's shape is not posted:\n%s", post)
	}
}

// The tool check reads no tool call's id, so the formats the four study models' parsers give pass alike: the mistral parser's 9 alphanumeric characters
// (vllm/parser/mistral.py, MistralToolCall), an OpenAI-style "chatcmpl-tool-" id, and no id at all. And a content that still holds a Ministral or a Gemma 4
// call in the parsers' own markup fails, as a Qwen3 or Inkling one does.
func TestTheToolCheckTakesAnyToolCallIDAndCatchesMistralAndGemmaMarkup(t *testing.T) {
	reply := func(id any, content string) ModelReply {
		call := map[string]any{"type": "function", "function": map[string]any{"name": "get_weather", "arguments": `{"city":"Krakow"}`}}
		if id != nil {
			call["id"] = id
		}
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"finish_reason": "tool_calls",
			"message": map[string]any{"content": content, "tool_calls": []any{call}}}}})
		return ModelReply{Status: 200, Body: string(b)}
	}
	for _, id := range []any{"aB3dE5gH9", "chatcmpl-tool-0123456789abcdef", nil} {
		if f, _ := toolCheck(reply(id, "")); len(f) != 0 {
			t.Errorf("id %v: failures %q, want none", id, f)
		}
	}
	for content, marker := range map[string]string{
		`[TOOL_CALLS]get_weather[ARGS]{"city":"Krakow"}`:                                      "[TOOL_CALLS]",
		`<|tool_call>call:get_weather{city:<|"|>Krakow<|"|>}<tool_call|>`:                     "<|tool_call>",
		`functools[{"name": "get_weather", "arguments": {"city": "Krakow"}}]`:                 "functools[",
		`<|tool_call|>{"name": "get_weather", "arguments": {"city": "Krakow"}}<|/tool_call|>`: "<|tool_call|>",
		`call:get_weather{city:Krakow}`:                                                       "call:<name>{",
		`Sure. call:get_weather{city:Krakow} done`:                                            "call:<name>{",
	} {
		f, _ := toolCheck(reply("aB3dE5gH9", content))
		if want := `the tool check: message.content holds raw tool-call markup (` + strconv.Quote(marker) + `): the parser did not take the call out`; !slices.Equal(f, []string{want}) {
			t.Errorf("content %q: failures %q, want %q", content, f, want)
		}
	}
}

// Prose that says "call:" is no Gemma call: only "call:" with a function name and "{" at once is (modelBareGemmaCall), so a model that writes about a
// tool call in its content does not fail the check.
func TestProseThatSaysCallIsNoGemmaCall(t *testing.T) {
	for _, content := range []string{"I will make a tool call: get_weather now.", "Next call: tomorrow", "recall:{", "call: get_weather{"} {
		if m, bare := rawMarkup(content); m != "" || bare {
			t.Errorf("content %q: marker %q, bare %t, want none", content, m, bare)
		}
	}
}
