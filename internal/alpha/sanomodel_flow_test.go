package alpha

// The model rows' live world (sanomodel.go): the seam of RunModelServe over the stack liveRun started and the real cluster. Nothing here orders the steps or
// judges: RunModelServe and VerifyModelServe do. Every request goes through the front.

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// modelKVWait bounds the wait for status.kvCacheTokens to be set once the requests are done: the agent reports it with the worker's health, long since by
// then, so this is a margin and not a wait the run expects to make. A value still unset after it is the verdict's to fail, never a failed step.
const modelKVWait = time.Minute

// liveModel is RunModelServe's world over a liveRun.
type liveModel struct {
	r  *liveRun
	p  Plan
	in v1alpha1.Instance // the Instance, once ready
	// files are the checkpoint files the Instance's identity record lists, for the staging the agent logged.
	files []agentapi.FileDigest
	// key is the conversation key the front's ring maps to the Instance.
	key string
}

// ModelServe is a model row: the flow of RunModelServe over the live stack.
func (r *liveRun) ModelServe(ctx context.Context, p Plan) (ModelServeObs, error) {
	w := &liveModel{r: r, p: p}
	o, err := RunModelServe(ctx, w, ModelSettings{Images: p.Row.ImageCheck, Logf: p.Logf})
	if err != nil {
		return ModelServeObs{}, err
	}
	if o.Tags, err = r.runTags(); err != nil {
		return ModelServeObs{}, err
	}
	return o, nil
}

func (b *liveModel) Start(ctx context.Context) (ModelStarted, error) {
	r := b.r
	r.start(b.p)
	in, err := r.firstReady(b.p)
	if err != nil {
		return ModelStarted{}, err
	}
	b.in = in
	st := ModelStarted{Model: r.fc.Model, Deployment: r.observedDeployment()}
	if in.Status.ReadyTime != nil {
		st.ReadyAt = in.Status.ReadyTime.Time
	}
	ds, ok := DrainStartOf(&in, r.dw)
	if !ok {
		r.t.Fatal("the Instance has no lease end")
	}
	st.DrainStart = ds
	st.Identity, b.files = r.identityOf(ctx, in)
	if served := r.w.md.Spec.Source.Served; served != nil {
		st.Engine = ModelEngineObs{Name: served.Engine.Name, Version: served.Engine.Version, ImageDigest: served.Engine.ImageDigest}
	}
	// The max-model-len the run's deployment asked the engine for, which a model row leaves as its example has it (Row.KeepMaxModelLen).
	if n, err := r.maxModelLen(); err != nil {
		r.t.Logf("the max-model-len the deployment asks for could not be read: %v", err)
	} else {
		st.AskedMaxModelLen = int64(n)
	}
	b.key = r.fc.KeyFor(&in)
	return st, nil
}

// Chat sends one non-stream chat. Every reply is kept for the attribution count.
func (b *liveModel) Chat(_ context.Context, body string) ModelReply {
	rp := b.r.fc.Send("/v1/chat/completions", body, b.key)
	if rp.Header != nil {
		b.r.keep(rp.Header)
	}
	if rp.Err != nil || rp.Status == 0 {
		b.r.t.Logf("a request to the front got no answer")
		return ModelReply{NoAnswer: true}
	}
	return ModelReply{Status: rp.Status, Body: string(rp.Body)}
}

// Stream sends the throughput stream and observes it as the other rows' streams are: the front's usage record and the end the client read.
func (b *liveModel) Stream(_ context.Context, body string) Stream {
	first, done := b.r.fc.StartStream(body, b.key)
	return b.r.finish(stream{first: first, done: done})
}

// Record reads the Instance's latest verification record, by the name its status holds.
func (b *liveModel) Record(context.Context) ModelRecordObs {
	r := b.r
	x := r.current(b.in)
	if x.Status.VerificationRecord == "" {
		r.t.Logf("the Instance names no verification record")
		return ModelRecordObs{}
	}
	var rec appsv1.ControllerRevision
	cctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(cctx, client.ObjectKey{Name: x.Status.VerificationRecord, Namespace: x.Namespace}, &rec); err != nil {
		r.t.Logf("the verification record could not be read: %v", err)
		return ModelRecordObs{}
	}
	return ModelRecordOf(rec.Data.Raw)
}

// KVCacheTokens is the Instance's status.kvCacheTokens, waited for up to modelKVWait: it is set once the agent has reported it with the worker's health.
func (b *liveModel) KVCacheTokens(context.Context) *int64 {
	r := b.r
	deadline, _ := stack.BoundedDeadline(r.t, modelKVWait)
	for {
		if kv := r.current(b.in).Status.KVCacheTokens; kv != nil {
			return kv
		}
		if !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(time.Second)
	}
}

func (b *liveModel) LoggedKV(ctx context.Context) (int64, bool) { return b.r.loggedKV(ctx, b.in) }

func (b *liveModel) InstanceThroughput(context.Context) *ModelThroughputObs {
	t := b.r.current(b.in).Status.Throughput
	if t == nil {
		return nil
	}
	return &ModelThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
}

// Staging is the agent's own log of the job (liveRun.warmOf), read whole up to agentLogMax bytes, with the checkpoint files the identity record lists.
func (b *liveModel) Staging(ctx context.Context) WarmObs { return b.r.warmOf(ctx, b.in, b.files) }

// End is the run's end: the deployment goes, and the cluster's record shows its job ended (liveRun.endDeployment).
func (b *liveModel) End(ctx context.Context) error {
	b.r.endDeployment(ctx, b.p)
	return nil
}

func (b *liveModel) Attribution() (int, int) { return b.r.attribution() }
