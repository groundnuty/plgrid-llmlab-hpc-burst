package alpha

// The shared-GPU row's dry stand-in (sharedgpu.go): one tagged job on the fake cluster, started and ended, each member's modelserve flow over the
// fake engine of internal/modelchecktest, and the observation a healthy run makes, which each fault breaks as a wrong run would. Each verification
// the row forbids has a fault that a run judged only that way would pass. The stand-in makes no API object, so the share's admission rules and the
// controller's placement are not exercised here: the example's admission is api/v1alpha1/e2e's, and the placement internal/lifecycle's.

import (
	"context"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

const (
	nanbeigeModel = "Nanbeige/Nanbeige4.3-3B"
	inklingModel  = "thinkingmachines/Inkling-2-Mini"
)

// sgDryCases are the row's dry cases: the healthy run, and each fault with a substring of the failure it must raise ("" for a fault that passes).
var sgDryCases = []dryCase{
	{"", ""},
	{"member-missing", "the run observed 1 members, want 2"},
	{"member-not-ready", inklingModel + ": its Instance was not seen ready"},
	{"two-allocations", inklingModel + ": its Instance is not on the shared Allocation: the two are not on one Allocation"},
	{"not-shareable", "the shared Allocation is not marked shareable"},
	{"share-record-unread", "the Allocation's share record was not read"},
	{"claim-missing", "the Allocation's share record holds 1 claims, want 2, one per member"},
	{"claim-unconfirmed", inklingModel + ": its claim is not confirmed for its Instance"},
	{"claim-wrong-gpu", nanbeigeModel + ": its claim is at GPU position 1, want 0"},
	{"claim-wrong-share", nanbeigeModel + `: its claim's gpuMemory is "48Gi", want 24Gi`},
	{"cap-unrecorded", nanbeigeModel + ": its verification record was not read"},
	{"cap-share-wrong", nanbeigeModel + `: its verification record's share is "24G", want 24Gi`},
	{"cap-wrong", nanbeigeModel + `: its verification record's cap is "0.2999", want 0.3`},
	{"cap-reported-differs", inklingModel + `: its engine reported gpu-memory-utilization "0.92", want the cap 0.6`},
	{"cap-reported-absent", inklingModel + `: its engine reported gpu-memory-utilization "", want the cap 0.6`},
	// The reported cap is compared as a number: 0.60 is the cap 0.6.
	{"cap-reported-as-number", ""},
	{"verification-failed", inklingModel + `: its verification's verdict is "fail", want pass`},
	// A member's modelserve check is the model rows' own, named with its model.
	{"text-503", nanbeigeModel + ": the text check: HTTP status 503, want 200"},
	{"not-found", nanbeigeModel + ": its engine was not found as exactly one process of the job running its launch's command with its cap, so nothing was killed"},
	{"survivor-503", inklingModel + ": a chat sent while waiting for the victim was answered 503, want 200"},
	{"survivor-unanswered", inklingModel + ": a chat sent while waiting for the victim was answered 0, want 200"},
	{"survivor-wrong-instance", inklingModel + ": a chat sent while waiting for the victim was answered by another Instance than the survivor's"},
	{"no-chat-while-down", inklingModel + ": no chat was sent while the victim was down, so its serving on is not shown"},
	{"survivor-restarted", inklingModel + ": restarted 1 time(s) across the victim's kill, want none"},
	{"survivor-not-ready", inklingModel + ": its Instance was seen not ready between the victim's kill and its return"},
	{"victim-not-back", nanbeigeModel + ": did not come back ready and answering through the front after its kill"},
	// A move (rung 3) ends the killed Instance and places it on another Allocation, a second GPU job: the row records the end and fails, saying why.
	{"victim-ended", nanbeigeModel + `: its Instance ended after its kill (reason "RestartLoop") instead of restarting at the worker rung: a move to another Allocation is a second GPU job`},
	{"victim-new-instance", nanbeigeModel + ": came back as another Instance than the one killed"},
	{"victim-moved", nanbeigeModel + ": came back on another Allocation than the shared one (a move)"},
	{"victim-two-restarts", nanbeigeModel + ": 2 restart(s) after its kill, of parts [worker-0 worker-0]; want one, at the worker rung"},
	{"victim-instance-rung", nanbeigeModel + ": 1 restart(s) after its kill, of parts [instance]; want one, at the worker rung"},
	{"victim-unverified", nanbeigeModel + ` after its restart: its latest verification record was written for "start", want "worker"`},
	{"victim-cap-after", nanbeigeModel + ` after its restart: its engine reported gpu-memory-utilization "0.92", want the cap 0.3`},
	{"second-allocation", "2 Allocations were seen across the run, want exactly one"},
	{"third-instance", "3 Instances were seen across the run, want 2, one per member"},
	{"job-lingers", "the run's job was not seen ended once both deployments were deleted"},
	{"untagged", "a job tag was not written down before its submission"},
}

func init() {
	var names []string
	for _, c := range sgDryCases {
		if c.fault != "" {
			names = append(names, c.fault)
		}
	}
	dryFaults["sharedgpu"] = append(names, "pend-past-bound")
	dryCases[SanoSharedGPUName] = sgDryCases
}

// dryMember is a member's modelserve world over the fake engine: its Start reads what the stand-in made, its End does nothing.
type dryMember struct {
	d         *drySteps
	want      SharedMember
	ready     time.Time
	identity  IdentityObs
	responses *int
}

func (w *dryMember) Start(context.Context) (modelcheck.Started, error) {
	return modelcheck.Started{Model: w.want.Model, ReadyAt: w.ready, Identity: w.identity.core(),
		Engine:           modelcheck.EngineObs{Name: "vllm", Version: "0.35.0", ImageDigest: dryModelDigest},
		AskedMaxModelLen: 32768}, nil
}

func (w *dryMember) Chat(_ context.Context, body string) modelcheck.Reply {
	*w.responses++
	r, err := modelchecktest.Engine{Fault: w.d.fault}.Chat(body)
	if err != nil {
		w.d.t.Fatalf("%v", err)
	}
	return modelcheck.Reply{NoAnswer: r.NoAnswer, Status: r.Status, Body: r.Body}
}

func (w *dryMember) Stream(_ context.Context, body string) modelcheck.Stream {
	*w.responses++
	tokens, err := modelchecktest.Engine{}.StreamTokens(body)
	if err != nil {
		w.d.t.Fatalf("%v", err)
	}
	opened := w.d.now()
	w.d.tick(20 * time.Second)
	return modelcheck.Stream{ID: "stream-" + w.want.Name, Opened: opened, Ended: w.d.now(), Complete: true, Tokens: tokens}
}

func (w *dryMember) Record(context.Context) modelcheck.RecordObs {
	return modelcheck.RecordObs{Read: true, Fingerprint: "fp-dry-0001", EngineVersion: "0.35.0", MaxModelLen: 32768}
}

func (w *dryMember) KVCacheTokens(context.Context) *int64 {
	kv := int64(32768 + 4096)
	return &kv
}

func (w *dryMember) LoggedKV(context.Context) (int64, bool) { return 32768 + 4096, true }

func (w *dryMember) InstanceThroughput(context.Context) *modelcheck.ThroughputObs {
	return &modelcheck.ThroughputObs{TimePerOutputToken: "21ms", TimeToFirstToken: "310ms", TargetSessions: 8}
}

func (w *dryMember) End(context.Context) error { return nil }

func (w *dryMember) Attribution() (int, int) { return *w.responses, *w.responses }

// SharedGPU is the stand-in: the run's one job submitted with its tag, started, both members' flows, a healthy run's kill and return, then the job
// ended.
func (d *drySteps) SharedGPU(ctx context.Context, p Plan) (SharedGPUObs, error) {
	if d.fault("pend-past-bound") {
		return SharedGPUObs{}, d.pendPastBound(p)
	}
	tag := d.tag(p, "shared")
	n, id := d.submit(tag, d.partitionFor(true), d.cfg.Row.QOS)
	j := d.running(id)
	d.tick(10 * time.Minute) // the two engines start in turn
	const alloc = "dry-shared"
	full := strings.Repeat("0123456789abcdef", 4)
	members := SanoSharedMembers()
	responses := 0
	o := SharedGPUObs{Allocation: alloc, Shareable: true, ClaimsRead: true, InstancesOf: map[string]int{}}
	for i, m := range members {
		uid := "00000000-0000-4000-8000-00000000010" + string(rune('1'+i))
		ready := d.now().Add(time.Duration(i) * 3 * time.Minute)
		// Both Instances run under the one job's tag: the shared Allocation's.
		identity := IdentityObs{Read: true, Tag: tag, JobName: j.Name, ExternalName: tag, ObservedTag: tag,
			DeploymentID: full, DisplayLabel: full[:12], IdentityRecord: "id-" + full[:12], RecordDisplayLabel: full[:12], RecordKind: v1alpha1.RecordIdentity}
		w := &dryMember{d: d, want: m, ready: ready, identity: identity, responses: &responses}
		obs, err := modelcheck.Run(ctx, w, modelcheck.Settings{Images: m.Images, Logf: p.Logf})
		if err != nil {
			return SharedGPUObs{}, err
		}
		o.Members = append(o.Members, SharedMemberObs{Name: m.Name, Model: m.Model, InstanceUID: uid, InstanceName: m.Name + "-x7k2p", Allocation: alloc,
			ReadyAt: ready, Deployment: d.deployment(), Checks: obs, Identity: identity,
			Record: CapRecordObs{Read: true, Name: "ver-" + uid + "-1", Restart: "start", Share: m.Share, Cap: m.Cap, Reported: m.Cap, Verdict: string(v1alpha1.VerdictPass)}})
		o.Claims = append(o.Claims, ShareClaimObs{Deployment: m.Name, Instance: m.Name + "-x7k2p", UID: uid, GPUIndex: 0, GPUMemory: m.Share})
		o.InstancesOf[m.Name] = 1
	}
	victim, survivor := o.Members[SharedVictim], o.Members[SharedSurvivor]
	killed := d.now()
	d.tick(4 * time.Minute) // the victim's worker restarts beside the survivor
	back := d.now()
	o.Kill = SharedKillObs{Found: true, Killed: killed,
		Chats: []SurvivorChat{
			{At: killed.Add(time.Second), Status: 200, InstanceUID: survivor.InstanceUID, VictimDown: true},
			{At: killed.Add(2 * time.Minute), Status: 200, InstanceUID: survivor.InstanceUID, VictimDown: true},
			{At: back, Status: 200, InstanceUID: survivor.InstanceUID},
		},
		Back: true, BackUID: victim.InstanceUID, BackAllocation: alloc, RestartsBefore: 0, RestartsAfter: 1, NewParts: []string{"worker-0"}, ServedAgainAt: back,
		Record: CapRecordObs{Read: true, Name: "ver-" + victim.InstanceUID + "-2", Restart: "worker", Share: members[SharedVictim].Share, Cap: members[SharedVictim].Cap,
			Reported: members[SharedVictim].Cap, Verdict: string(v1alpha1.VerdictPass)}}
	o.Allocations, o.Instances, o.JobEnded = 1, len(members), true
	switch {
	case d.fault("member-missing"):
		o.Members = o.Members[:1]
	case d.fault("member-not-ready"):
		o.Members[1].ReadyAt = time.Time{}
	case d.fault("two-allocations"):
		o.Members[1].Allocation, o.Allocations = "dry-shared-2", 2
	case d.fault("not-shareable"):
		o.Shareable = false
	case d.fault("share-record-unread"):
		o.ClaimsRead, o.Claims = false, nil
	case d.fault("claim-missing"):
		o.Claims = o.Claims[:1]
	case d.fault("claim-unconfirmed"):
		o.Claims[1].UID = ""
	case d.fault("claim-wrong-gpu"):
		o.Claims[0].GPUIndex = 1
	case d.fault("claim-wrong-share"):
		o.Claims[0].GPUMemory = "48Gi"
	case d.fault("cap-unrecorded"):
		o.Members[0].Record = CapRecordObs{}
	case d.fault("cap-share-wrong"):
		o.Members[0].Record.Share = "24G"
	case d.fault("cap-wrong"):
		o.Members[0].Record.Cap = "0.2999"
	case d.fault("cap-reported-differs"):
		o.Members[1].Record.Reported = "0.92"
	case d.fault("cap-reported-absent"):
		o.Members[1].Record.Reported = ""
	case d.fault("cap-reported-as-number"):
		o.Members[1].Record.Reported = "0.60"
	case d.fault("verification-failed"):
		o.Members[1].Record.Verdict = "fail"
	case d.fault("not-found"):
		o.Kill = SharedKillObs{}
	case d.fault("survivor-503"):
		o.Kill.Chats[1].Status = 503
	case d.fault("survivor-unanswered"):
		o.Kill.Chats[0].Status = 0
	case d.fault("survivor-wrong-instance"):
		o.Kill.Chats[1].InstanceUID = victim.InstanceUID
	case d.fault("no-chat-while-down"):
		o.Kill.Chats = o.Kill.Chats[2:]
	case d.fault("survivor-restarted"):
		o.Kill.SurvivorRestartsAfter = 1
	case d.fault("survivor-not-ready"):
		o.Kill.SurvivorNotReady = true
	case d.fault("victim-not-back"):
		o.Kill.Back, o.Kill.ServedAgainAt = false, time.Time{}
	case d.fault("victim-ended"):
		o.Kill.Back, o.Kill.ServedAgainAt, o.Kill.Ended, o.Kill.EndReason = false, time.Time{}, true, v1alpha1.ReasonRestartLoop
	case d.fault("victim-new-instance"):
		o.Kill.BackUID = "00000000-0000-4000-8000-000000000199"
	case d.fault("victim-moved"):
		o.Kill.BackAllocation = "dry-shared-2"
	case d.fault("victim-two-restarts"):
		o.Kill.RestartsAfter, o.Kill.NewParts = 2, []string{"worker-0", "worker-0"}
	case d.fault("victim-instance-rung"):
		o.Kill.NewParts = []string{v1alpha1.PartInstance}
	case d.fault("victim-unverified"):
		o.Kill.Record = o.Members[SharedVictim].Record
	case d.fault("victim-cap-after"):
		o.Kill.Record.Reported = "0.92"
	case d.fault("second-allocation"):
		o.Allocations = 2
	case d.fault("third-instance"):
		o.Instances, o.InstancesOf[members[SharedVictim].Name] = 3, 2
	case d.fault("job-lingers"):
		o.JobEnded = false
	}
	d.tick(time.Minute)
	d.end(n, id)
	o.Tags = append([]string(nil), d.tags...)
	o.Responses, o.Attributed = responses, responses
	return o, nil
}
