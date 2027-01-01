package alpha

// The shared-GPU row's live steps (sharedgpu.go). They observe and judge nothing: the members' Instances, the shared Allocation and its share record,
// the verification records, each member's modelserve flow, the kill and what followed it, and the run's objects go into SharedGPUObs, which
// VerifySharedGPU judges. Every request goes through the front, and every wait is on state; none is a fixed sleep.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
)

// sharedMember is one member of the group over the live run: its deployment as created, its first Instance once ready, the client of the front for
// its model, and the conversation key the front's ring maps to its Instance. It is modelcheck's world for the member's flow, whose Start reads what
// the run already has and whose End does nothing: the group ends together, after the kill.
type sharedMember struct {
	r        *liveRun
	want     SharedMember
	md       *v1alpha1.ModelDeployment
	in       v1alpha1.Instance
	fc       *stack.Client
	key      string
	identity IdentityObs
}

// SharedGPU is the row: the group created, both Instances ready, the Allocation and the caps read, each member's modelserve flow, the kill of the
// victim's engine with the survivor answering until the victim is back, then the group's end and the run's objects counted.
func (r *liveRun) SharedGPU(ctx context.Context, p Plan) (SharedGPUObs, error) {
	r.startStack(p)
	mds := r.createGroup(p)
	ins, err := r.groupReady(p, mds)
	if err != nil {
		return SharedGPUObs{}, err
	}
	wants := SanoSharedMembers()
	members := make([]*sharedMember, len(mds))
	o := SharedGPUObs{InstancesOf: map[string]int{}}
	for i, md := range mds {
		m := &sharedMember{r: r, want: wants[i], md: md, in: ins[i],
			fc: &stack.Client{T: r.t, H: r.h, Model: md.Spec.Model, MaxRequest: r.tm.MaxRequestDuration}}
		members[i] = m
		mo := SharedMemberObs{Name: md.Name, Model: md.Spec.Model, InstanceUID: string(m.in.UID), InstanceName: m.in.Name, Allocation: m.in.Spec.AllocationRef.Name,
			Deployment: r.observedDeploymentOf(md.Name)}
		if m.in.Status.ReadyTime != nil {
			mo.ReadyAt = m.in.Status.ReadyTime.Time
		}
		mo.Record = r.capRecordOf(r.current(m.in))
		o.Members = append(o.Members, mo)
	}
	o.Allocation = members[SharedVictim].in.Spec.AllocationRef.Name
	o.Shareable, o.ClaimsRead, o.Claims = r.shareRecordOf(o.Allocation)
	for i, m := range members {
		p.Logf("%s: the modelserve flow of %s", p.Row.Name, m.md.Spec.Model)
		obs, err := modelcheck.Run(ctx, m, modelcheck.Settings{Images: m.want.Images, Logf: p.Logf})
		if err != nil {
			return SharedGPUObs{}, err
		}
		o.Members[i].Checks, o.Members[i].Identity = obs, m.identity
	}
	o.Kill = r.sharedKill(ctx, p, members[SharedVictim], members[SharedSurvivor], o.Allocation)
	// The run is over: both deployments go together, and the cluster's record shows the job ended.
	names := make([]string, len(mds))
	for i, md := range mds {
		names[i] = md.Name
	}
	r.endDeployments(ctx, p, names...)
	o.JobEnded = true
	// Every Instance and Allocation of the run, from the watch, which records every version it saw, once it has caught up, with the API's.
	if err := r.syncWatch(ctx, stack.KindAllocations|stack.KindInstances, "the run's objects at its end"); err != nil {
		r.t.Fatalf("the watch could not catch up at the run's end: %v", err)
	}
	allocs, insts := r.opSeen()
	o.Allocations, o.Instances = len(allocs), len(insts)
	for _, x := range r.watch.Last() {
		for _, md := range mds {
			if x.Labels[v1alpha1.LabelModelDeployment] == v1alpha1.LabelValue(md.Name) {
				o.InstancesOf[md.Name]++
			}
		}
	}
	if o.Tags, err = r.runTags(); err != nil {
		return SharedGPUObs{}, err
	}
	o.Responses, o.Attributed = r.attribution()
	return o, nil
}

// createGroup creates the group's deployments back to back, in the example's order, each with the row's plan applied (applyPlan: the run's Provider,
// the lease, the request deadline) and the end that keeps the row to one job, from the cluster's clock read once before the first (FirstEndOfOne),
// and the front's client of the first member's model, so that the first clock starts here. The members keep the example's names, so each
// share.with names the other; the stack is the run's own, so the names meet nothing else.
func (r *liveRun) createGroup(p Plan) []*v1alpha1.ModelDeployment {
	t := r.t
	t.Helper()
	if len(r.w.group) != len(SanoSharedMembers()) {
		t.Fatalf("%s: the world has %d group members, want %d", p.Row.Name, len(r.w.group), len(SanoSharedMembers()))
	}
	ctx, cancel := stack.CallCtx(t)
	now, err := r.clusterNow(ctx)
	cancel()
	if err != nil {
		t.Fatalf("the cluster's clock before the deployments: %v", err)
	}
	r.clusterAtCreate = now
	end := FirstEndOfOne(now, r.limit, r.dw)
	var mds []*v1alpha1.ModelDeployment
	var objs []client.Object
	for _, base := range r.w.group {
		md := applyPlan(base, p.Row, r.w.provider)
		e := metav1.NewTime(end)
		md.Spec.EndTime = &e
		mds = append(mds, md)
		objs = append(objs, md)
	}
	p.Logf("%s: the deployments' first end is %s after the cluster's clock read before their creation", p.Row.Name, end.Sub(now).Round(time.Second))
	r.created = time.Now()
	stack.Create(t, r.c, objs...)
	r.fc = &stack.Client{T: t, H: r.h, Model: mds[0].Spec.Model, MaxRequest: r.tm.MaxRequestDuration}
	return mds
}

// groupReady waits for the run's job to start (the first clock: NOT RUN past it), moves both ends to a minute before the Instances' drain start once a
// lease end is known (oneJob's rule, for each member), then waits for each member's first Instance to be ready and registered at the front. The engines
// start one at a time, so the second is ready after the first.
func (r *liveRun) groupReady(p Plan, mds []*v1alpha1.ModelDeployment) ([]v1alpha1.Instance, error) {
	if err := r.firstJobStarted(p); err != nil {
		return nil, err
	}
	var first v1alpha1.Instance
	r.waitFor(stack.WaitDeadline, "a member's first Instance's lease end", func() bool {
		for _, x := range r.instances() {
			if x.Annotations[v1alpha1.AnnotationPredecessor] == "" && x.Status.LeaseEnd != nil {
				first = x
				return true
			}
		}
		return false
	})
	ds, ok := DrainStartOf(&first, r.dw)
	if !ok {
		r.t.Fatal("the first Instance has no lease end")
	}
	for _, md := range mds {
		end, err := r.endAtOf(md.Name, EndOfOne(ds))
		if err != nil {
			r.t.Fatal(err)
		}
		r.oneEnd = end
	}
	ins := make([]v1alpha1.Instance, len(mds))
	r.waitFor(r.readyWait(), "each member's first Instance to be ready and registered at the front", func() bool {
		found := 0
		for i, md := range mds {
			for _, x := range r.instances() {
				if x.Labels[v1alpha1.LabelModelDeployment] != v1alpha1.LabelValue(md.Name) || x.Annotations[v1alpha1.AnnotationPredecessor] != "" ||
					x.Status.Phase != v1alpha1.InstanceReady {
					continue
				}
				if reg, known := stack.Registered(r.h.Ports, &x); known && reg {
					ins[i] = x
					found++
					break
				}
			}
		}
		return found == len(mds)
	})
	p.Logf("%s: both members' Instances are ready", p.Row.Name)
	return ins, nil
}

// observedDeploymentOf is what the API holds for one of the run's deployments.
func (r *liveRun) observedDeploymentOf(name string) DeploymentSpec {
	var md v1alpha1.ModelDeployment
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(ctx, client.ObjectKey{Name: name, Namespace: r.w.md.Namespace}, &md); err != nil {
		r.t.Fatalf("the run's deployment %s: %v", name, err)
	}
	d, err := DeploymentSpecOf(&md, map[string]string{r.w.provider: r.w.cluster})
	if err != nil {
		r.t.Fatalf("the run's deployment %s: %v", name, err)
	}
	return d
}

// capRecordOf reads the Instance's latest verification record, by the name its status holds, for what it says of the engine's cap. A record that
// can't be read is not Read, which the verdict fails.
func (r *liveRun) capRecordOf(in v1alpha1.Instance) CapRecordObs {
	rec := CapRecordObs{Name: in.Status.VerificationRecord}
	if rec.Name == "" {
		r.t.Logf("Instance %s names no verification record", in.Name)
		return rec
	}
	var cr appsv1.ControllerRevision
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(ctx, client.ObjectKey{Name: rec.Name, Namespace: in.Namespace}, &cr); err != nil {
		r.t.Logf("the verification record of Instance %s could not be read: %v", in.Name, err)
		return rec
	}
	var d struct {
		Restart  string            `json:"restart"`
		Share    string            `json:"share"`
		Cap      string            `json:"cap"`
		Settings map[string]string `json:"settings"`
		Verdict  string            `json:"verdict"`
	}
	if err := json.Unmarshal(cr.Data.Raw, &d); err != nil {
		r.t.Logf("the verification record of Instance %s does not decode: %v", in.Name, err)
		return rec
	}
	rec.Read, rec.Restart, rec.Share, rec.Cap, rec.Reported, rec.Verdict = true, d.Restart, d.Share, d.Cap, d.Settings["gpu-memory-utilization"], d.Verdict
	return rec
}

// shareRecordOf reads the Allocation's shareable mark and its share record. A record that can't be read or decoded is not read, which the verdict
// fails.
func (r *liveRun) shareRecordOf(name string) (shareable, read bool, claims []ShareClaimObs) {
	var a v1alpha1.Allocation
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(ctx, client.ObjectKey{Name: name, Namespace: r.w.md.Namespace}, &a); err != nil {
		r.t.Logf("the shared Allocation could not be read: %v", err)
		return false, false, nil
	}
	_, shareable = a.Annotations[v1alpha1.AnnotationShareable]
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		r.t.Logf("the shared Allocation's share record does not decode: %v", err)
		return shareable, false, nil
	}
	for _, e := range entries {
		claims = append(claims, ShareClaimObs{Deployment: e.Deployment, Instance: e.Instance, UID: string(e.UID), GPUIndex: e.GPUIndex, GPUMemory: e.GPUMemory.String()})
	}
	return shareable, true, claims
}

// sharedKill is the kill: the victim's engine, found as exactly one process of the job running its launch's command with its cap as the last argument
// (the agent appends it: HBEP-259, phase 1, The cap), killed through its pidfd (FindEngine, KillEngine, as the serve row's worker fault). Until the
// victim is back, ready with its restart recorded and answering through the front under its own UID, a chat goes to the survivor through the front at
// every look, noting whether the victim was down when it was sent.
func (r *liveRun) sharedKill(ctx context.Context, p Plan, victim, survivor *sharedMember, alloc string) SharedKillObs {
	t := r.t
	t.Helper()
	var k SharedKillObs
	vin, sin := r.current(victim.in), r.current(survivor.in)
	k.RestartsBefore, k.SurvivorRestartsBefore = len(vin.Status.Restarts), len(sin.Status.Restarts)
	jobID := r.ourJob(ctx, vin)
	command := append(slices.Clone(vin.Spec.Launch.Command), "--gpu-memory-utilization="+victim.want.Cap)
	eng, shape, err := FindEngine(ctx, r.tr, jobID, command, r.w.matchEngine, srunTimeout)
	p.Logf("%s: the kill: %s", p.Row.Name, shape)
	if err != nil {
		t.Logf("the kill: the victim's engine: %v", err)
		return k
	}
	k.Found = true
	r.ourJob(ctx, vin) // again, right before the kill
	if err := KillEngine(ctx, r.tr, jobID, eng, srunTimeout); err != nil {
		t.Fatalf("the kill: %v", err)
	}
	k.Killed = time.Now()
	p.Logf("%s: killed the victim's engine by its PID (command digest %s)", p.Row.Name, CommandDigest(eng.Argv))
	body := stack.ChatBody(survivor.fc.Model, 1, 0, false, "")
	r.waitFor(r.tm.StartTimeout+5*time.Minute, "the victim back and answering, the survivor answering throughout", func() bool {
		now, ok := r.lookup(vin)
		if !ok || workerRestartFailure(now, false) != "" {
			// The victim's Instance is gone or ended: it did not restart at its worker rung, and it does not come back here. A move places it on
			// another Allocation, a second GPU job, which this one-job row must not make: the end is recorded for the verdict and the post, and the
			// row goes on to its end, so that its record and its text are written.
			last := r.whyGone(ctx, vin, k.Killed)
			if ok {
				last = now
			}
			k.Ended, k.EndReason = true, last.Status.EndReason
			t.Logf("the kill: %s", workerRestartFailure(last, !ok))
			return true
		}
		down := now.Status.Phase != v1alpha1.InstanceReady || len(now.Status.Restarts) <= k.RestartsBefore
		c := SurvivorChat{At: time.Now(), VictimDown: down}
		rp := survivor.fc.Send("/v1/chat/completions", body, survivor.key)
		if rp.Header != nil {
			r.keep(rp.Header)
			c.InstanceUID = rp.Header.Get("Hpcburst-Instance-Uid")
		}
		if rp.Err == nil {
			c.Status = rp.Status
		}
		k.Chats = append(k.Chats, c)
		if down {
			return false
		}
		back := victim.fc.Send("/v1/chat/completions", stack.ChatBody(victim.fc.Model, 1, 0, false, ""), victim.key)
		if back.Header != nil {
			r.keep(back.Header)
		}
		if back.Err != nil || back.Status != http.StatusOK || back.Header.Get("Hpcburst-Instance-Uid") != string(vin.UID) {
			return false
		}
		k.Back, k.ServedAgainAt = true, time.Now()
		k.BackUID, k.BackAllocation, k.RestartsAfter = string(now.UID), now.Spec.AllocationRef.Name, len(now.Status.Restarts)
		for _, x := range now.Status.Restarts[k.RestartsBefore:] {
			k.NewParts = append(k.NewParts, x.Part)
		}
		return true
	})
	// The victim's verification for its restart (a worker restart's checks run again: internal/lifecycle, health.go) is read once it is written, or
	// after the API's deadline, whatever the record says then: a record still the start's is the verdict's to fail, never a failed step.
	deadline, _ := stack.BoundedDeadline(t, stack.WaitDeadline)
	for k.Back {
		if k.Record = r.capRecordOf(r.current(vin)); k.Record.Restart == "worker" || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	k.SurvivorRestartsAfter = len(r.current(sin).Status.Restarts)
	// The survivor's versions between the kill and the victim's return, from the watch once it has caught up: one not ready between two looks counts.
	if err := r.syncWatch(ctx, stack.KindInstances, "the survivor's versions across the kill"); err != nil {
		t.Errorf("%v", err)
	}
	until := k.ServedAgainAt
	if until.IsZero() {
		until = time.Now()
	}
	for _, ob := range r.watch.Between(sin.UID, k.Killed, until) {
		if ob.Phase != v1alpha1.InstanceReady {
			k.SurvivorNotReady = true
		}
	}
	if k.Ended {
		p.Logf("%s: the kill: the victim's Instance ended (reason %q) instead of restarting at its worker rung; %d chats to the survivor on %s", p.Row.Name, k.EndReason, len(k.Chats), alloc)
		return k
	}
	p.Logf("%s: the kill: the victim back %s after it; %d chats to the survivor on %s", p.Row.Name, k.ServedAgainAt.Sub(k.Killed).Round(time.Second), len(k.Chats), alloc)
	return k
}

func (m *sharedMember) Start(ctx context.Context) (modelcheck.Started, error) {
	r := m.r
	st := modelcheck.Started{Model: m.fc.Model}
	if m.in.Status.ReadyTime != nil {
		st.ReadyAt = m.in.Status.ReadyTime.Time
	}
	m.identity, _ = r.identityOf(ctx, m.in)
	st.Identity = m.identity.core()
	if served := m.md.Spec.Source.Served; served != nil {
		st.Engine = modelcheck.EngineObs{Name: served.Engine.Name, Version: served.Engine.Version, ImageDigest: served.Engine.ImageDigest}
		for _, f := range served.Flags {
			if f.Name == "max-model-len" {
				if n, err := parseMaxModelLen(f.Value); err == nil {
					st.AskedMaxModelLen = n
				} else {
					r.t.Logf("%s: %v", m.md.Name, err)
				}
			}
		}
	}
	m.key = m.fc.KeyFor(&m.in)
	return st, nil
}

// parseMaxModelLen reads a max-model-len flag's value: a positive whole number.
func parseMaxModelLen(v string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("the max-model-len %q is not a positive number", v)
	}
	return n, nil
}

// Chat sends one non-stream chat through the front. Every reply is kept for the attribution count.
func (m *sharedMember) Chat(_ context.Context, body string) modelcheck.Reply {
	rp := m.fc.Send("/v1/chat/completions", body, m.key)
	if rp.Header != nil {
		m.r.keep(rp.Header)
	}
	if rp.Err != nil || rp.Status == 0 {
		m.r.t.Logf("a request to the front for %s got no answer", m.fc.Model)
		return modelcheck.Reply{NoAnswer: true}
	}
	return modelcheck.Reply{Status: rp.Status, Body: string(rp.Body)}
}

// Stream sends the throughput stream and observes it as the model rows do: the front's usage record and the end the client read.
func (m *sharedMember) Stream(_ context.Context, body string) modelcheck.Stream {
	first, done := m.fc.StartStream(body, m.key)
	s := m.r.finish(stream{first: first, done: done})
	return modelcheck.Stream{ID: s.ID, Opened: s.Opened, Ended: s.Ended, Complete: s.Complete, CutBy: s.CutBy, Error: s.Error, Tokens: s.Tokens}
}

// Record reads the Instance's latest verification record.
func (m *sharedMember) Record(context.Context) modelcheck.RecordObs {
	r := m.r
	x := r.current(m.in)
	if x.Status.VerificationRecord == "" {
		return modelcheck.RecordObs{}
	}
	var rec appsv1.ControllerRevision
	ctx, cancel := stack.CallCtx(r.t)
	defer cancel()
	if err := r.c.Get(ctx, client.ObjectKey{Name: x.Status.VerificationRecord, Namespace: x.Namespace}, &rec); err != nil {
		r.t.Logf("the verification record could not be read: %v", err)
		return modelcheck.RecordObs{}
	}
	return modelcheck.RecordOf(rec.Data.Raw)
}

// KVCacheTokens is the Instance's status.kvCacheTokens, waited for up to modelKVWait (kvCacheTokensOf, the model rows' read).
func (m *sharedMember) KVCacheTokens(context.Context) *int64 { return m.r.kvCacheTokensOf(m.in) }

// LoggedKV reads the engine's logged KV cache size from its log in its own directory: a listed Instance's engine logs under the Allocation directory's
// <instance UID>/ (HBEP-259, phase 1, The agent: Its own namespace).
func (m *sharedMember) LoggedKV(ctx context.Context) (int64, bool) {
	return m.r.loggedKVIn(ctx, m.in, string(m.in.UID)+"/")
}

func (m *sharedMember) InstanceThroughput(context.Context) *modelcheck.ThroughputObs {
	t := m.r.current(m.in).Status.Throughput
	if t == nil {
		return nil
	}
	return &modelcheck.ThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
}

// End does nothing: the group ends together, after the kill (SharedGPU).
func (m *sharedMember) End(context.Context) error { return nil }

func (m *sharedMember) Attribution() (int, int) { return m.r.attribution() }
