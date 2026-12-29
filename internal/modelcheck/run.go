package modelcheck

// The sequencer: the order of the flow's steps over one small seam. The live rows' world (internal/alpha), their dry world and the attach world (attach.go)
// implement the seam, so the order is one code and nothing of the flow is written twice (the baseline's precedent, internal/alpha's baselineflow.go).

import (
	"context"
	"time"
)

// Started is what the world shows once the Instance is ready: the model's name as the front takes it, the clock, the deployment ID as the API holds it, the
// engine the deployment pins and the max-model-len the run asked the engine for.
type Started struct {
	Model            string
	ReadyAt          time.Time
	Identity         Identity
	Engine           EngineObs
	AskedMaxModelLen int64
	// ToolNotApplicable says the deployment's flags do not turn on auto tool choice: no tool request is sent, and the tool check is notApplicable. A live row's
	// world leaves it false, whatever it is: the rows' examples all turn it on, and their verdicts do not change.
	ToolNotApplicable bool
	// NoMaxModelLenFlag says the deployment has no max-model-len flag at all.
	NoMaxModelLenFlag bool
}

// World is the seam of the sequencer: what a run asks of the stack and the cluster. Every request goes through the front.
type World interface {
	// Start brings the Instance to ready and returns what the run needs of it: a live row brings the stack up with the Provider Ready, creates the
	// deployment of the row's example, and waits for the first Instance to be ready and registered at the front (a job that never starts ends it with the
	// first clock's error, NOT RUN); the attach world reads the deployment and its one ready Instance and creates nothing.
	Start(ctx context.Context) (Started, error)
	// Chat sends one non-stream chat through the front and returns the reply as it came; a request with no answer is a reply with NoAnswer.
	Chat(ctx context.Context, body string) Reply
	// Stream sends the throughput stream through the front and returns it as the front's usage record and the client's end tell it.
	Stream(ctx context.Context, body string) Stream
	// Record reads the Instance's verification record's data.
	Record(ctx context.Context) RecordObs
	// KVCacheTokens is the Instance's status.kvCacheTokens now; nil when it is unset.
	KVCacheTokens(ctx context.Context) *int64
	// LoggedKV is the engine's logged "GPU KV cache size" in tokens, read from its log; false when it could not be read.
	LoggedKV(ctx context.Context) (int64, bool)
	// InstanceThroughput is the Instance's status.throughput; nil when it is unset.
	InstanceThroughput(ctx context.Context) *ThroughputObs
	// End is the world's last step, taken while no request is open: a live row reads the staging the agent logged, deletes its deployment and waits until the
	// cluster's record shows its job ended (the release removes the Allocation's directory, the engine's log with it, so nothing reads the directory after it);
	// the attach world does nothing, since the deployment is the service's and it stays.
	End(ctx context.Context) error
	// Attribution counts the responses the run kept and those that carried HBEP-5's attribution headers.
	Attribution() (responses, attributed int)
}

// Settings are the sequencer's parameters.
type Settings struct {
	// Images says the run sends the two images (the row's image check).
	Images bool
	Logf   func(format string, args ...any)
}

func (s Settings) logf(f string, a ...any) {
	if s.Logf != nil {
		s.Logf(f, a...)
	}
}

// Run runs the flow: the Instance ready and its deployment ID; the arithmetic, tool-call and (with Settings.Images) two image requests; the verification record;
// the KV cache size from the Instance's status and from the engine's log; the throughput stream; then the world's end. It returns what it saw and judges nothing
// (Checks do). An error is a run that did not start or broke; every request that gets a bad answer is an observation, so that the deployment is still ended.
func Run(ctx context.Context, w World, s Settings) (Obs, error) {
	st, err := w.Start(ctx)
	if err != nil {
		return Obs{}, err
	}
	return runStarted(ctx, w, st, s)
}

// runStarted is Run's flow once the world has started: the command's report starts the attach world itself, since a deployment with more than one ready Instance
// takes the spread run (attach_spread.go) in its place.
func runStarted(ctx context.Context, w World, st Started, s Settings) (Obs, error) {
	o := Obs{ReadyAt: st.ReadyAt, Identity: st.Identity, Engine: st.Engine, AskedMaxModelLen: st.AskedMaxModelLen, ToolNotApplicable: st.ToolNotApplicable,
		NoMaxModelLenFlag: st.NoMaxModelLenFlag}
	s.logf("the Instance is ready; sending the text request")
	o.Text = w.Chat(ctx, TextBody(st.Model))
	if !st.ToolNotApplicable {
		s.logf("sending the tool-call request")
		o.Tool = w.Chat(ctx, ToolBody(st.Model))
	}
	if s.Images {
		for _, c := range Colours {
			s.logf("sending the %s image", c.Word)
			o.Images = append(o.Images, ImageObs{Colour: c.Word, Reply: w.Chat(ctx, ImageBody(st.Model, SolidPNG(c.RGBA)))})
		}
	}
	o.Record = w.Record(ctx)
	// The Instance's status and the engine's log are read here, while the Instance is up and before the world's end: the release removes the Allocation's
	// directory, and with it the engine's log.
	o.KVCacheTokens = w.KVCacheTokens(ctx)
	o.LoggedKV, o.LoggedKVRead = w.LoggedKV(ctx)
	s.logf("sending the throughput stream")
	o.Stream = w.Stream(ctx, StreamBody(st.Model))
	o.InstanceThroughput = w.InstanceThroughput(ctx)
	if err := w.End(ctx); err != nil {
		return o, err
	}
	o.Responses, o.Attributed = w.Attribution()
	return o, nil
}
