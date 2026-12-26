package modelcheck

// The bodies of the requests, one per check, over the seam the live rows and the attach world share (run.go): the live run (internal/alpha's sanomodel_flow_test.go)
// and the dry run (sanomodel_dry_test.go) and the attach world all implement it, so the bodies a dry run answers and the order it follows are the real code's and
// nothing of the flow is written twice.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
)

// The flow's requests (the science agent's ruling on #735, 16 Dec 2026). Every one but the stream asks for MaxTokens, since both models reason before
// they answer: a reasoning trace cut at it is a failure of its own (reasoningCutWords), never a wrong answer.
const (
	MaxTokens = 8192
	// StreamTokens is the throughput stream's length: min_tokens and max_tokens both, with ignore_eos, so that the count is exact whatever the model
	// would have said.
	StreamTokens = 1024
	// TextPrompt and TextAnswer: the arithmetic check. The answer is matched as a whole number in message.content (answerRE).
	TextPrompt = "What is 17 times 23? Reply with the number only."
	// ToolPrompt asks for a tool call; the function is ToolName.
	ToolPrompt = "What is the weather in Krakow right now? Use the tool."
	ToolName   = "get_weather"
	// ImagePrompt asks the colour of an image that fills the whole image.
	ImagePrompt = "What single colour fills this image? Answer with one word."
	// StreamPrompt is the throughput stream's prompt.
	StreamPrompt = "Write a long story about a lighthouse keeper."
	// ImageSide is the side of each image in pixels.
	ImageSide = 64
)

// Colour is one colour the image check asks about: the word the answer must hold and the pixels of the image.
type Colour struct {
	Word string
	RGBA color.RGBA
}

// Colours are the two images of the image check: red (220,20,20) and blue (20,40,220). Both are asked and each answer must hold its own word and
// not the other's, so that no single fixed answer passes.
var Colours = []Colour{
	{Word: "red", RGBA: color.RGBA{R: 220, G: 20, B: 20, A: 255}},
	{Word: "blue", RGBA: color.RGBA{R: 20, G: 40, B: 220, A: 255}},
}

// SolidPNG is a ImageSide-square PNG of one colour, made with Go's image/png at the time of the run: no image file is committed.
func SolidPNG(c color.RGBA) []byte {
	img := image.NewRGBA(image.Rect(0, 0, ImageSide, ImageSide))
	for y := 0; y < ImageSide; y++ {
		for x := 0; x < ImageSide; x++ {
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
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: TextPrompt}}, "max_tokens": MaxTokens})
}

// ToolBody is the tool-call request: one function and tool_choice "auto". Never a named or "required" choice: those are guided decoding and bypass the tool
// parser, which is what the row tests.
func ToolBody(model string) string {
	tool := map[string]any{"type": "function", "function": map[string]any{
		"name": ToolName, "description": "Get the current weather in a city.",
		"parameters": map[string]any{"type": "object", "properties": map[string]any{"city": map[string]any{"type": "string"}}, "required": []string{"city"}},
	}}
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: ToolPrompt}},
		"tools": []any{tool}, "tool_choice": "auto", "max_tokens": MaxTokens})
}

// ImageBody is an image request: a content-part array of the question and the image as a base64 data URL, which a compute node with no internet needs.
func ImageBody(model string, pngBytes []byte) string {
	parts := []any{
		map[string]any{"type": "text", "text": ImagePrompt},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)}},
	}
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: parts}}, "max_tokens": MaxTokens})
}

// StreamBody is the throughput stream: StreamTokens tokens exactly (min_tokens and max_tokens both, and ignore_eos), with the usage chunk the
// front's record counts from.
func StreamBody(model string) string {
	return mustJSON(map[string]any{"model": model, "messages": []chatMessage{{Role: "user", Content: StreamPrompt}},
		"max_tokens": StreamTokens, "min_tokens": StreamTokens, "ignore_eos": true,
		"stream": true, "stream_options": map[string]any{"include_usage": true}})
}
