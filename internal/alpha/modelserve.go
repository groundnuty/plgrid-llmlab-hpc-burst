package alpha

// The model rows' sequencer (sanomodel.go): the order of the flow's steps, and the bodies of its requests, over one small seam. The live run
// (sanomodel_flow_test.go) and the dry run (sanomodel_dry_test.go) both implement the seam, so the bodies the dry run answers and the order it
// follows are the live row's own code and nothing of the flow is written twice (the baseline's precedent, baselineflow.go).

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"time"
)

// The flow's requests (the science agent's ruling on #735, 16 Dec 2026). Every one but the stream asks for ModelMaxTokens, since both models reason before
// they answer: a reasoning trace cut at it is a failure of its own (modelReasoningCutWords), never a wrong answer.
const (
	ModelMaxTokens = 8192
	// ModelStreamTokens is the throughput stream's length: min_tokens and max_tokens both, with ignore_eos, so that the count is exact whatever the model
	// would have said.
	ModelStreamTokens = 1024
	// ModelTextPrompt and ModelTextAnswer: the arithmetic check. The answer is matched as a whole number in message.content (modelAnswerRE).
	ModelTextPrompt = "What is 17 times 23? Reply with the number only."
	// ModelToolPrompt asks for a tool call; the function is ModelToolName.
	ModelToolPrompt = "What is the weather in Krakow right now? Use the tool."
	ModelToolName   = "get_weather"
	// ModelImagePrompt asks the colour of an image that fills the whole image.
	ModelImagePrompt = "What single colour fills this image? Answer with one word."
	// ModelStreamPrompt is the throughput stream's prompt.
	ModelStreamPrompt = "Write a long story about a lighthouse keeper."
	// ModelImageSide is the side of each image in pixels.
	ModelImageSide = 64
)

// ModelColour is one colour the image check asks about: the word the answer must hold and the pixels of the image.
type ModelColour struct {
	Word string
	RGBA color.RGBA
}

// ModelColours are the two images of the image check: red (220,20,20) and blue (20,40,220). Both are asked and each answer must hold its own word and
// not the other's, so that no single fixed answer passes.
var ModelColours = []ModelColour{
	{Word: "red", RGBA: color.RGBA{R: 220, G: 20, B: 20, A: 255}},
	{Word: "blue", RGBA: color.RGBA{R: 20, G: 40, B: 220, A: 255}},
}

// SolidPNG is a ModelImageSide-square PNG of one colour, made with Go's image/png at the time of the run: no image file is committed.
func SolidPNG(c color.RGBA) []byte {
	img := image.NewRGBA(image.Rect(0, 0, ModelImageSide, ModelImageSide))
	for y := 0; y < ModelImageSide; y++ {
		for x := 0; x < ModelImageSide; x++ {
			img.SetRGBA(x, y, c)
		}
	}
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		panic(err) // an in-memory encode of an RGBA image cannot fail
	}
	return b.Bytes()
}

type chatMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // the bodies are made of strings and numbers
	}
	return string(b)
}

// TextBody is the arithmetic request: one non-stream chat.
func TextBody(model string) string {
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: ModelTextPrompt}}, "max_tokens": ModelMaxTokens})
}

// ToolBody is the tool-call request: one function and tool_choice "auto". Never a named or "required" choice: those are guided decoding and bypass the tool
// parser, which is what the row tests.
func ToolBody(model string) string {
	tool := map[string]any{"type": "function", "function": map[string]any{
		"name": ModelToolName, "description": "Get the current weather in a city.",
		"parameters": map[string]any{"type": "object", "properties": map[string]any{"city": map[string]any{"type": "string"}}, "required": []string{"city"}},
	}}
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: ModelToolPrompt}},
		"tools": []any{tool}, "tool_choice": "auto", "max_tokens": ModelMaxTokens})
}

// ImageBody is an image request: a content-part array of the question and the image as a base64 data URL, which a compute node with no internet needs.
func ImageBody(model string, pngBytes []byte) string {
	parts := []any{
		map[string]any{"type": "text", "text": ModelImagePrompt},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)}},
	}
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: parts}}, "max_tokens": ModelMaxTokens})
}

// StreamBody is the throughput stream: ModelStreamTokens tokens exactly (min_tokens and max_tokens both, and ignore_eos), with the usage chunk the
// front's record counts from.
func StreamBody(model string) string {
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: ModelStreamPrompt}},
		"max_tokens": ModelStreamTokens, "min_tokens": ModelStreamTokens, "ignore_eos": true,
		"stream": true, "stream_options": map[string]any{"include_usage": true}})
}

// ModelStarted is what the world shows once the Instance is ready: the model's name as the front takes it, the clock, the deployment as the API held it, the
// deployment ID under its tag, the engine the example pins and the max-model-len the run asked the engine for.
type ModelStarted struct {
	Model               string
	ReadyAt, DrainStart time.Time
	Deployment          DeploymentSpec
	Identity            IdentityObs
	Engine              ModelEngineObs
	AskedMaxModelLen    int64
}

// ModelWorld is the seam of the sequencer: what the row asks of the stack and the cluster. Every request goes through the front.
type ModelWorld interface {
	// Start brings the stack up with the Provider Ready, creates the deployment of the row's example, and waits for the first Instance to be ready and
	// registered at the front. A job that never starts ends it with the first clock's error (NOT RUN).
	Start(ctx context.Context) (ModelStarted, error)
	// Chat sends one non-stream chat through the front and returns the reply as it came; a request with no answer is a reply with NoAnswer.
	Chat(ctx context.Context, body string) ModelReply
	// Stream sends the throughput stream through the front and returns it as the front's usage record and the client's end tell it.
	Stream(ctx context.Context, body string) Stream
	// Record reads the Instance's verification record's data.
	Record(ctx context.Context) ModelRecordObs
	// KVCacheTokens is the Instance's status.kvCacheTokens now; nil when it is unset.
	KVCacheTokens(ctx context.Context) *int64
	// LoggedKV is the engine's logged "GPU KV cache size" in tokens, read from its log; false when it could not be read.
	LoggedKV(ctx context.Context) (int64, bool)
	// InstanceThroughput is the Instance's status.throughput; nil when it is unset.
	InstanceThroughput(ctx context.Context) *ModelThroughputObs
	// Staging is the staging the agent logged for the job, from its own log: information, never judged.
	Staging(ctx context.Context) WarmObs
	// End deletes the deployment and waits until the cluster's record shows its job ended. The release removes the Allocation's directory, the engine's
	// log with it, so nothing reads the directory after it.
	End(ctx context.Context) error
	// Attribution counts the responses the run kept and those that carried HBEP-5's attribution headers.
	Attribution() (responses, attributed int)
}

// ModelSettings are the sequencer's parameters.
type ModelSettings struct {
	// Images says the row sends the two images (Row.ImageCheck).
	Images bool
	Logf   func(format string, args ...any)
}

func (s ModelSettings) logf(f string, a ...any) {
	if s.Logf != nil {
		s.Logf(f, a...)
	}
}

// RunModelServe runs the flow: the Instance ready and its identity; the arithmetic, tool-call and (on a row with the image check) two image requests;
// the verification record; the KV cache size from the Instance's status and from the engine's log; the throughput stream; the staging the agent logged;
// then the deployment's end. It returns what it saw and judges nothing (VerifyModelServe does). An error is a run that did not start or broke; every
// request that gets a bad answer is an observation, so that the deployment is still ended.
func RunModelServe(ctx context.Context, w ModelWorld, s ModelSettings) (ModelServeObs, error) {
	st, err := w.Start(ctx)
	if err != nil {
		return ModelServeObs{}, err
	}
	o := ModelServeObs{Deployment: st.Deployment, ReadyAt: st.ReadyAt, DrainStart: st.DrainStart, Identity: st.Identity, Engine: st.Engine, AskedMaxModelLen: st.AskedMaxModelLen}
	s.logf("the Instance is ready; sending the text request")
	o.Text = w.Chat(ctx, TextBody(st.Model))
	s.logf("sending the tool-call request")
	o.Tool = w.Chat(ctx, ToolBody(st.Model))
	if s.Images {
		for _, c := range ModelColours {
			s.logf("sending the %s image", c.Word)
			o.Images = append(o.Images, ModelImageObs{Colour: c.Word, Reply: w.Chat(ctx, ImageBody(st.Model, SolidPNG(c.RGBA)))})
		}
	}
	o.Record = w.Record(ctx)
	// The Instance's status and the engine's log are read here, while the Instance is up and before the deployment's end: the release removes the
	// Allocation's directory, and with it the engine's log.
	o.KVCacheTokens = w.KVCacheTokens(ctx)
	o.LoggedKV, o.LoggedKVRead = w.LoggedKV(ctx)
	s.logf("sending the throughput stream")
	o.Stream = w.Stream(ctx, StreamBody(st.Model))
	o.InstanceThroughput = w.InstanceThroughput(ctx)
	o.Staging = w.Staging(ctx)
	if err := w.End(ctx); err != nil {
		return o, err
	}
	o.Responses, o.Attributed = w.Attribution()
	return o, nil
}
