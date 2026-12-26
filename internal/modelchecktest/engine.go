// Package modelchecktest is test support for internal/modelcheck's users: a fake engine, a fake front, the fixtures of a deployment that is served, a fake Hub and
// a fake API with a record of every call it saw. The tests of internal/modelcheck, internal/alpha's attach row and internal/agentcli's command all stand on it, so
// the faults they put to each check are one code and every check fails on its own in each of them.
//
// It is test support, as net/http/httptest is: nothing a binary builds imports it, and it imports nothing of internal/modelcheck (so that modelcheck's own tests can
// import it). The expected values of its fixtures are typed by hand (fixtures.go), never taken from the code under test.
package modelchecktest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image/png"
	"strings"
)

// Reply is the engine's answer to a non-stream chat: its status and body as they came, or NoAnswer for a request that got none.
type Reply struct {
	NoAnswer bool
	Status   int
	Body     string
}

// Engine is the fake engine: it answers the requests the model checks send as a vLLM behind the front would, reading the request it is given, so that a flow that
// sends a wrong body gets a wrong answer. Fault names what it gets wrong: the faults of the model rows' dry cases (text-wrong-answer, tool-http-only, image-wrong-colour,
// fingerprint-empty and the rest), each a failure of one check alone. A nil Fault is a healthy engine.
type Engine struct {
	Fault func(name string) bool
}

func (e Engine) fault(name string) bool { return e.Fault != nil && e.Fault(name) }

// StreamTokens is the completion tokens the engine produces for a streamed request with the given body: 1,024 when the request fixes the length (min_tokens and
// max_tokens both, with ignore_eos and the usage option), else it stops at the end of its text.
func (e Engine) StreamTokens(body string) (int, error) {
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
		return 0, fmt.Errorf("the flow sent a stream body that is not JSON: %w", err)
	}
	if req.Stream && req.Options.Usage && req.IgnoreEOS && req.MinTokens == 1024 && req.MaxTokens == 1024 {
		return 1024, nil
	}
	return 37, nil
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

func (r dryReply) reply() Reply {
	st := r.status
	if st == 0 {
		st = 200
	}
	if r.raw != "" {
		return Reply{Status: st, Body: r.raw}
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
	return Reply{Status: st, Body: string(b)}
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

func (e Engine) Chat(body string) (Reply, error) {
	var req dryRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return Reply{}, fmt.Errorf("the flow sent a body that is not JSON: %w", err)
	}
	fp := str("fp-dry-0001")
	switch {
	case e.fault("fingerprint-empty"):
		fp = str("")
	case e.fault("fingerprint-null"):
		fp = nil
	}
	cut := dryReply{finish: "length", content: str(""), reasoning: "thinking, and thinking", fingerprint: fp}
	switch colour := req.imageColour(); {
	case colour != "":
		return e.imageReply(req, colour, cut, fp), nil
	case len(req.Tools) > 0:
		return e.toolReply(req, cut, fp), nil
	}
	// The text request. A request that leaves a thinking model too few tokens ends at the cap, inside its reasoning.
	if req.MaxTokens < 8192 || e.fault("text-reasoning-cut") {
		return cut.reply(), nil
	}
	ok := dryReply{finish: "stop", content: str("391"), reasoning: "17 times 20 is 340, and 17 times 3 is 51", fingerprint: fp}
	switch {
	case e.fault("text-sentence"):
		ok.content = str("17 x 23 = 391.")
	case e.fault("text-finish-filtered"):
		ok.finish = "content_filter"
	case e.fault("text-wrong-answer"):
		ok.content = str("392")
	case e.fault("text-answer-in-longer-number"):
		ok.content = str("3910")
	case e.fault("text-answer-only-in-reasoning"):
		ok.content = str("")
	case e.fault("text-503"):
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply(), nil
	case e.fault("text-no-answer"):
		return Reply{NoAnswer: true}, nil
	case e.fault("text-not-a-chat-completion"):
		return dryReply{raw: "<html>an upstream's page</html>"}.reply(), nil
	}
	return ok.reply(), nil
}

func (e Engine) toolReply(req dryRequest, cut dryReply, fp *string) Reply {
	// The call comes only to a request that offers get_weather with tool_choice "auto"; a body that does not leaves the model to answer in words.
	offered := len(req.Tools) == 1 && strings.Contains(string(req.Tools[0]), `"name":"get_weather"`) && req.ToolChoice == "auto"
	if req.MaxTokens < 8192 || e.fault("tool-reasoning-cut") {
		return cut.reply()
	}
	call := dryCall("function", "get_weather", `{"city":"Krakow"}`)
	r := dryReply{finish: "tool_calls", content: nil, reasoning: "the user wants the weather", calls: []map[string]any{call}, fingerprint: fp}
	if !offered {
		return dryReply{finish: "stop", content: str("It is probably fine in Krakow."), fingerprint: fp}.reply()
	}
	switch {
	case e.fault("tool-content-name-only"):
		r.content = str(`{"name":"the weather"}`)
	case e.fault("tool-http-only"):
		r = dryReply{finish: "stop", content: str("It is probably fine in Krakow."), fingerprint: fp}
	case e.fault("tool-finish-only"):
		r.calls = nil
	case e.fault("tool-calls-finish-stop"):
		r.finish = "stop"
	case e.fault("tool-wrong-name"):
		r.calls = []map[string]any{dryCall("function", "get_forecast", `{"city":"Krakow"}`)}
	case e.fault("tool-wrong-type"):
		r.calls = []map[string]any{dryCall("custom", "get_weather", `{"city":"Krakow"}`)}
	case e.fault("tool-args-not-json"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{city: Krakow`)}
	case e.fault("tool-args-an-array"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `["Krakow"]`)}
	case e.fault("tool-args-an-object-not-a-string"):
		r.calls = []map[string]any{{"id": "call-dry", "type": "function", "function": map[string]any{"name": "get_weather", "arguments": map[string]any{"city": "Krakow"}}}}
	case e.fault("tool-args-no-city"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{}`)}
	case e.fault("tool-args-city-a-number"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{"city":5}`)}
	case e.fault("tool-args-city-empty"):
		r.calls = []map[string]any{dryCall("function", "get_weather", `{"city":""}`)}
	case e.fault("tool-markup-tool-call"):
		r.content = str("<tool_call>\n<function=get_weather>\n<parameter=city>\nKrakow\n</parameter>\n</function>\n</tool_call>")
	case e.fault("tool-markup-bare-function"):
		r.content = str("<function=get_weather>")
	case e.fault("tool-markup-inkling"):
		r.content = str("<|content_invoke_tool_json|>{}")
	case e.fault("tool-bare-json-with-call"):
		r.content = str(`{"name":"get_weather","args":{"city":"Krakow"}}`)
	case e.fault("tool-bare-json"):
		r = dryReply{finish: "stop", content: str(`{"name":"get_weather","args":{"city":"Krakow"}}`), fingerprint: fp}
	case e.fault("tool-503"):
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply()
	}
	return r.reply()
}

func (e Engine) imageReply(req dryRequest, colour string, cut dryReply, fp *string) Reply {
	if req.MaxTokens < 8192 {
		return cut.reply()
	}
	say := map[string]string{"red": "Red.", "blue": "Blue."}[colour]
	switch {
	case e.fault("image-capitalised"):
	case e.fault("image-word-boundary") && colour == "blue":
		say = "Blue, a coloured square."
	case e.fault("image-wrong-colour") && colour == "red":
		say = "Blue."
	case e.fault("image-fixed-answer"):
		say = "Red."
	case e.fault("image-both-colours"):
		say = "Red or blue."
	case e.fault("image-reasoning-cut") && colour == "red":
		return cut.reply()
	case e.fault("image-503") && colour == "blue":
		return dryReply{status: 503, raw: `{"error":{"code":"no_ready_target"}}`}.reply()
	}
	return dryReply{finish: "stop", content: str(say), reasoning: "the pixels are one colour", fingerprint: fp}.reply()
}
