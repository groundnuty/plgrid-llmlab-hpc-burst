package alpha

// The model rows' live world (sanomodel.go): the seam of modelcheck.Run over the stack liveRun started and the real cluster. Nothing here orders the steps or
// judges: modelcheck.Run and VerifyModelServe do. Every request goes through the front.

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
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
	// What the row keeps beside the checks' seam (Row).
	deployment DeploymentSpec
	drainStart time.Time
	identity   IdentityObs
	staging    WarmObs
}

// ModelServe is a model row: the flow of RunModelServe over the live stack.
func (r *liveRun) ModelServe(ctx context.Context, p Plan) (ModelServeObs, error) {
	w := &liveModel{r: r, p: p}
	o, err := RunModelServe(ctx, w, modelcheck.Settings{Images: p.Row.ImageCheck, Logf: p.Logf})
	if err != nil {
		return ModelServeObs{}, err
	}
	if o.Tags, err = r.runTags(); err != nil {
		return ModelServeObs{}, err
	}
	return o, nil
}

func (b *liveModel) Start(ctx context.Context) (modelcheck.Started, error) {
	r := b.r
	r.start(b.p)
	in, err := r.firstReady(b.p)
	if err != nil {
		return modelcheck.Started{}, err
	}
	b.in = in
	b.deployment = r.observedDeployment()
	st := modelcheck.Started{Model: r.fc.Model}
	if in.Status.ReadyTime != nil {
		st.ReadyAt = in.Status.ReadyTime.Time
	}
	ds, ok := DrainStartOf(&in, r.dw)
	if !ok {
		r.t.Fatal("the Instance has no lease end")
	}
	b.drainStart = ds
	b.identity, b.files = r.identityOf(ctx, in)
	st.Identity = b.identity.core()
	if served := r.w.md.Spec.Source.Served; served != nil {
		st.Engine = modelcheck.EngineObs{Name: served.Engine.Name, Version: served.Engine.Version, ImageDigest: served.Engine.ImageDigest}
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
func (b *liveModel) Chat(_ context.Context, body string) modelcheck.Reply {
	rp := b.r.fc.Send("/v1/chat/completions", body, b.key)
	if rp.Header != nil {
		b.r.keep(rp.Header)
	}
	if rp.Err != nil || rp.Status == 0 {
		b.r.t.Logf("a request to the front got no answer")
		return modelcheck.Reply{NoAnswer: true}
	}
	return modelcheck.Reply{Status: rp.Status, Body: string(rp.Body)}
}

// Stream sends the throughput stream and observes it as the other rows' streams are: the front's usage record and the end the client read.
func (b *liveModel) Stream(_ context.Context, body string) modelcheck.Stream {
	first, done := b.r.fc.StartStream(body, b.key)
	s := b.r.finish(stream{first: first, done: done})
	return modelcheck.Stream{ID: s.ID, Opened: s.Opened, Ended: s.Ended, Complete: s.Complete, CutBy: s.CutBy, Error: s.Error, Tokens: s.Tokens}
}

// Record reads the Instance's latest verification record, by the name its status holds.
func (b *liveModel) Record(context.Context) modelcheck.RecordObs {
	r := b.r
	x := r.current(b.in)
	if x.Status.VerificationRecord == "" {
		r.t.Logf("the Instance names no verification record")
		return modelcheck.RecordObs{}
	}
	var rec appsv1.ControllerRevision
	cctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(cctx, client.ObjectKey{Name: x.Status.VerificationRecord, Namespace: x.Namespace}, &rec); err != nil {
		r.t.Logf("the verification record could not be read: %v", err)
		return modelcheck.RecordObs{}
	}
	return modelcheck.RecordOf(rec.Data.Raw)
}

// KVCacheTokens is the Instance's status.kvCacheTokens, waited for up to modelKVWait: it is set once the agent has reported it with the worker's health.
func (b *liveModel) KVCacheTokens(context.Context) *int64 { return b.r.kvCacheTokensOf(b.in) }

// kvCacheTokensOf is an Instance's status.kvCacheTokens, waited for up to modelKVWait; nil when it is still unset then. The model rows and the
// shared-GPU row's members read it alike (sharedgpu_flow_test.go).
func (r *liveRun) kvCacheTokensOf(in v1alpha1.Instance) *int64 {
	deadline, _ := stack.BoundedDeadline(r.t, modelKVWait)
	for {
		if kv := r.current(in).Status.KVCacheTokens; kv != nil {
			return kv
		}
		if !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(time.Second)
	}
}

func (b *liveModel) LoggedKV(ctx context.Context) (int64, bool) { return b.r.loggedKV(ctx, b.in) }

func (b *liveModel) InstanceThroughput(context.Context) *modelcheck.ThroughputObs {
	t := b.r.current(b.in).Status.Throughput
	if t == nil {
		return nil
	}
	return &modelcheck.ThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
}

// End is the run's end: the staging the agent logged is read first (liveRun.warmOf: the agent's own log of the job, read whole up to agentLogMax bytes, with the
// checkpoint files the identity record lists), since the release removes the Allocation's directory and the log with it; then the deployment goes, and the
// cluster's record shows its job ended (liveRun.endDeployment).
func (b *liveModel) End(ctx context.Context) error {
	b.staging = b.r.warmOf(ctx, b.in, b.files)
	b.r.endDeployment(ctx, b.p)
	return nil
}

// Row is what the live world kept beside the checks' seam.
func (b *liveModel) Row() ModelRowObs {
	return ModelRowObs{Deployment: b.deployment, DrainStart: b.drainStart, Identity: b.identity, Staging: b.staging}
}

func (b *liveModel) Attribution() (int, int) { return b.r.attribution() }
