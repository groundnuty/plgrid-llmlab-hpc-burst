package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// signalVerifyRead and signalStaging are the restart signals of a verification
// the agent could not complete and of a failed staging.
const (
	signalVerifyRead = "VerifyReadFailed"
	signalStaging    = "StagingFailed"
)

// starting advances a starting or verifying Instance (HBEP-7, Instance start):
// starting until its worker runs at the current generations, then verifying,
// with verification, qualification and warm-up judged from the agent's
// reports, then ready. A part that exits, or a start that outlasts
// health.startTimeout, is a malfunction.
func (p *pass) starting(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, av agentView, st settings) error {
	if acted, err := p.resumeGateFailure(in, alloc); acted || err != nil {
		return err
	}
	if acted, err := p.resumeCheckFailure(in, alloc); acted || err != nil {
		return err
	}
	if several(in) {
		return p.startingWorkers(in, alloc, av, st)
	}
	// A listed Instance's deadline allows for the time it waited on a co-tenant (HBEP-259, phase 1, A waiting Instance
	// says why; cotenancy.go): 0 for any other.
	allow, err := p.coTenantAllowance(in, av)
	if err != nil {
		return err
	}
	if signal := p.startSignal(in, av, st, allow); signal != "" {
		if signal == v1alpha1.ReasonPartExited && p.coTenantCrash(in, alloc, av) {
			signal = signalCoTenantCrash // restarted by its ladder, recorded as such (Crashes are correlated)
		}
		return p.malfunction(in, alloc, signal, st)
	}
	ir := av.report
	if ir == nil || av.unreachable {
		return nil
	}
	// A staging in progress is named on the deployment's Progressing (stagingnote.go).
	p.noteStaging(in, av, st)
	// A failed staging is tried again only when the Instance generation rises
	// (the agent's contract), so it takes the whole-Instance rung at once
	// rather than waiting for health.startTimeout.
	if st2 := ir.Staging; st2 != nil && st2.Phase == agentapi.StagingFailed && ir.Generation == restartGeneration(in, v1alpha1.PartInstance) {
		// On a shared Allocation, a build the agent refused beside a loaded co-tenant takes the Instance to rung 3: it ends
		// with BuildBesideLoadedCoTenant, a failed end that holds no deployment ID and counts toward the loop pause, and
		// ends alone while a co-tenant lives (HBEP-259, phase 1, A restage that needs a build).
		if st2.Reason == agentapi.StagingReasonBuildBesideLoadedCoTenant && hasShareRecord(alloc) {
			return p.failNoted(in, alloc, v1alpha1.ReasonBuildBesideLoadedCoTenant,
				fmt.Sprintf("its whole-Instance restart needs its image built again, and the agent refused to build it beside a loaded co-tenant on Allocation %s: %s", alloc.Name, st2.Message),
				fmt.Sprintf("the agent refused the image build of the Instance's restage beside a loaded co-tenant on Allocation %s; the Instance moves to another Allocation", alloc.Name))
		}
		return p.restart(in, alloc, signalStaging, v1alpha1.PartInstance, st, stagingFailedNote)
	}
	if in.Status.Phase == v1alpha1.InstanceStarting && workerRunning(ir, in) {
		if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) { s.Phase = v1alpha1.InstanceVerifying }); err != nil {
			return err
		}
	}
	c := ir.Checks
	if c == nil || c.VerificationGeneration != verificationGeneration(in) {
		return nil
	}
	now := metav1.NewTime(p.now)
	if !isTrue(in.Status.Conditions, v1alpha1.ConditionVerified) {
		if c.Verify == nil || !c.Verify.Done {
			return nil
		}
		return p.verified(in, alloc, c.Verify, st)
	}
	sh, ok := p.shapesOf(in)
	if !ok {
		return nil
	}
	if !isTrue(in.Status.Conditions, v1alpha1.ConditionQualified) {
		if c.Qualify == nil || !c.Qualify.Done {
			return nil
		}
		pass, msg := judgeQualify(c.Qualify, sh, p.modelName(in))
		if !pass {
			return p.failCheck(in, alloc, v1alpha1.ConditionQualified, msg)
		}
		if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
			cond(&s.Conditions, v1alpha1.ConditionQualified, metav1.ConditionTrue, v1alpha1.ReasonPassed, qualifiedMessage(in, msg), in.Generation, now)
		}); err != nil {
			return err
		}
	}
	if !isTrue(in.Status.Conditions, v1alpha1.ConditionWarmedUp) {
		if c.WarmUp == nil {
			return nil
		}
		// A listed Instance's warm-up ran at its share, at most, and is judged, and keyed by the gate, at it (warmUpShare;
		// HBEP-259, phase 1, The agent: Several Instances): the qualification above judged its full targetSessions. The
		// share is the one its verification record keeps, the one the Backend sent (warmUpSessions).
		warm := sh
		if shareable(alloc) {
			d, found, err := p.r.readVerification(p.ctx, in.Namespace, in.Status.VerificationRecord)
			if err != nil {
				return err
			}
			if !found {
				return nil // the record its Verified condition names is read again by a later pass
			}
			warm.targetSessions = warmUpSessions(d, sh.targetSessions, alloc)
		}
		state, msg, tp := judgeWarmUp(c.WarmUp, warm.targetSessions)
		switch state {
		case warmUpFailed:
			return p.failCheck(in, alloc, v1alpha1.ConditionWarmedUp, msg)
		case warmUpRunning:
			return nil
		}
		// The throughput gate judges the settled round before the Instance is warmed up, the tunnel, the
		// router and ready (HBEP-7, The throughput gate): a first miss restarts the worker, which measures
		// again, and a second fails the Instance. Otherwise its verdict is recorded in the write that
		// records the warm-up. It gives no work once the gate has given its verdict, which no later warm-up
		// changes.
		work, err := p.gateJudge(in, warm, []gateWorker{{name: v1alpha1.WorkerName(0), tp: tp, warm: c.WarmUp, record: in.Status.VerificationRecord}})
		if err != nil {
			return err
		}
		// A Passed or Missed verdict counts toward its entry's suspension before the Instance's own write.
		if err := p.recordVerdict(in, alloc, work); err != nil {
			return err
		}
		switch {
		case work.fail != nil:
			return p.failGate(in, alloc, work.fail)
		case work.restart != nil:
			return p.restartForGate(in, alloc, work.restart, st)
		}
		if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
			cond(&s.Conditions, v1alpha1.ConditionWarmedUp, metav1.ConditionTrue, v1alpha1.ReasonPassed, msg, in.Generation, now)
			if tp != nil {
				s.Throughput = tp
			}
			if work.record != nil {
				work.record(s)
			}
		}); err != nil {
			return err
		}
	}
	// Warm-up gates ready: the desired state stops asking for rounds once the
	// controller has judged them, and the Instance is ready only when the
	// agent reports the warm-up done for this verification generation (the
	// contract of InstanceStatus.ReadyTime).
	if c.WarmUp == nil || !c.WarmUp.Done {
		return nil
	}
	// The tunnel gates the first entry to ready: an Instance that has never been
	// ready becomes ready only with TunnelConnected True, also while the
	// condition is absent, before the path-state writer's first read of frps's
	// list (HBEP-6, Path state; HBEP-7, Instance start and ready). One held here
	// fails at health.startTimeout, with TunnelNotConnected when the condition is
	// present and not True, else StartTimeout (malfunction, startTimeoutReason;
	// `@hpc-burst-science-agent`, 1 Nov 2026), and is never counted as capacity
	// (HBEP-6, Key restriction). ReadyTime is the test of the first entry: becomeReady
	// sets it once, and a restart of either rung leaves it, so it is nil exactly
	// until the Instance has been ready.
	//
	// The gate does not apply after the Instance has been ready
	// (`@hpc-burst-science-agent`, 1 Nov 2026, 17:29Z): a restarted Instance
	// returns to ready once its checks pass, whatever its TunnelConnected, and
	// with the tunnel down it is ready and not eligible at the front, the same
	// state as a ready Instance whose tunnel dropped. The controller restarts,
	// ends and releases nothing on the tunnel's account (HBEP-6, The front's
	// half); the front routes on its own probe, not on the condition.
	if in.Status.ReadyTime == nil && !isTrue(in.Status.Conditions, v1alpha1.ConditionTunnelConnected) {
		return nil
	}
	// Behind a router, the first entry to ready also waits for the agent's probe through the router to
	// pass, at the desired router generation (HBEP-7, Several workers, Becoming ready).
	if in.Status.ReadyTime == nil && routed(in) && !routerProbePasses(in, av) {
		return nil
	}
	// Behind a router, every entry to ready, a return after a worker restart too, waits for the router
	// to hold the worker healthy (routerAdmitsReady): the failures Envoy counted while it was not yet
	// verified end there, so none of them is judged against it once it is (#455's review).
	if routed(in) && !routerAdmitsReady(in, av) {
		return nil
	}
	// The ranking point: a chosen Instance becomes ready here, a surplus one waits or is ranked (rank.go).
	return p.enterReady(in, alloc, func() error { return p.becomeReady(in, alloc) })
}

// startSignal returns the malfunction of an Instance that is not ready yet: a
// part that exited at the current generation (a clean exit too; L-2.9), or a
// start past health.startTimeout from its start instruction, or from its last
// restart.
func (p *pass) startSignal(in *v1alpha1.Instance, av agentView, st settings, allow time.Duration) string {
	if av.report != nil && !av.unreachable && workerExited(av.report, in) {
		return v1alpha1.ReasonPartExited
	}
	from := in.Status.StartInstructionTime
	if from == nil {
		return ""
	}
	start := from.Time
	if r := in.Status.Restarts; len(r) > 0 && r[len(r)-1].Time.After(start) {
		start = r[len(r)-1].Time.Time
	}
	// allow: the time a listed Instance waited on a co-tenant since that start (coTenantAllowance).
	deadline := start.Add(st.startTimeout + allow)
	if p.now.Before(deadline) {
		p.at(deadline)
		return ""
	}
	if p.waitingAtRankingPoint(in) || p.readyThisPass(in, av) {
		// A surplus Instance that passed waits for its ranking, which health.startTimeout does not judge, and one that
		// passed and is chosen becomes ready in this pass, whatever its deadline (readyThisPass).
		return ""
	}
	return v1alpha1.ReasonStartTimeout
}

// malfunction handles a failure of an Instance that has not become ready yet:
// a start that times out fails the Instance when it never was ready and either
// it is on its first start or its tunnel is down (HBEP-7, Instance start);
// anything else climbs the restart ladder.
//
// The second condition is for an Instance restarted before it was ever ready (a
// part exited during the start, say). The tunnel gate still holds it, since it
// has never been ready, and its deadline now runs from the restart. With the
// tunnel present and not True it is the tunnel that holds it, so it ends with
// TunnelNotConnected at that deadline, as on a first start, and is not sent up
// the ladder: the controller restarts nothing on the tunnel's account (HBEP-6,
// The front's half), and a tunnel that never connects must not make ready
// capacity (HBEP-6, Key restriction). When the tunnel is True or absent after
// a restart, a missed deadline is the engine's checks not finishing, and the
// ladder climbs as it always did. After a restart of an Instance that has been
// ready the gate is off, so startTimeout bounds the checks only and this never
// applies.
func (p *pass) malfunction(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, signal string, st settings) error {
	if signal == v1alpha1.ReasonStartTimeout && in.Status.ReadyTime == nil && (verificationGeneration(in) == 1 || tunnelDown(in)) {
		reason, msg := startTimeoutReason(in, st)
		return p.fail(in, alloc, reason, msg)
	}
	return p.restart(in, alloc, signal, "", st)
}

// tunnelDown reports whether the Instance's TunnelConnected condition is there
// and not True (False or Unknown).
func tunnelDown(in *v1alpha1.Instance) bool {
	c := apimeta.FindStatusCondition(in.Status.Conditions, v1alpha1.ConditionTunnelConnected)
	return c != nil && c.Status != metav1.ConditionTrue
}

// startTimeoutReason is the end reason of an Instance that never was ready and timed out: when
// the Instance's TunnelConnected condition is there and not True (False,
// ProxyOffline, or Unknown, ProxyListUnreadable) it is TunnelNotConnected,
// otherwise StartTimeout (HBEP-7, Instance start). An absent condition keeps
// StartTimeout until the controller writes it from frps's proxy list (#90)
// (`@hpc-burst-science-agent`, 31 Oct 2026, for #111).
func startTimeoutReason(in *v1alpha1.Instance, st settings) (string, string) {
	if tunnelDown(in) {
		c := apimeta.FindStatusCondition(in.Status.Conditions, v1alpha1.ConditionTunnelConnected)
		return v1alpha1.ReasonTunnelNotConnected, fmt.Sprintf("not ready within %s of its start instruction or its last restart, and its tunnel is not connected (TunnelConnected %s, %s)", st.startTimeout, c.Status, c.Reason)
	}
	return v1alpha1.ReasonStartTimeout, fmt.Sprintf("not ready within %s of its start instruction", st.startTimeout)
}

// workerRunning reports whether the agent runs worker-0 at the current
// restart generations of the worker and the whole Instance.
func workerRunning(ir *agentapi.InstanceReport, in *v1alpha1.Instance) bool {
	w := worker0(ir)
	return w != nil && ir.Generation == restartGeneration(in, v1alpha1.PartInstance) &&
		w.Generation == restartGeneration(in, v1alpha1.WorkerName(0)) && w.Phase == agentapi.PartRunning
}

// workerExited reports whether worker-0 exited without being told to, at the
// current generations.
func workerExited(ir *agentapi.InstanceReport, in *v1alpha1.Instance) bool {
	w := worker0(ir)
	return w != nil && ir.Generation == restartGeneration(in, v1alpha1.PartInstance) &&
		w.Generation == restartGeneration(in, v1alpha1.WorkerName(0)) && w.Phase == agentapi.PartExited
}

func worker0(ir *agentapi.InstanceReport) *agentapi.WorkerReport {
	for i := range ir.Workers {
		if ir.Workers[i].Name == agentapi.WorkerName(0) {
			return &ir.Workers[i]
		}
	}
	return nil
}

func (p *pass) modelName(in *v1alpha1.Instance) string {
	if p.md != nil {
		return p.md.Spec.Model
	}
	return ""
}

// shapesOf returns the shapes of the Instance's deployment as declared now.
func (p *pass) shapesOf(in *v1alpha1.Instance) (shapes, bool) {
	if p.md == nil || p.md.Spec.Workload == nil || p.md.Spec.Source.Served == nil {
		return shapes{}, false
	}
	return resolveShapes(p.md), true
}

// verified judges a verification and writes its record (HBEP-7, Instance
// start: one record per verification, written before the Instance can become
// ready; an existing record is read, never rewritten).
func (p *pass) verified(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, v *agentapi.VerifyResult, st settings) error {
	gen := verificationGeneration(in)
	name, err := v1alpha1.VerificationRecordName(in.UID, gen)
	if err != nil {
		return err
	}
	data, found, err := p.r.readVerification(p.ctx, in.Namespace, name)
	if err != nil {
		return err
	}
	if !found {
		sh, ok := p.shapesOf(in)
		if !ok {
			return nil
		}
		var idrec appsv1.ControllerRevision
		if err := p.r.Reader.Get(p.ctx, client.ObjectKey{Namespace: in.Namespace, Name: in.Spec.IdentityRecord}, &idrec); err != nil {
			return fmt.Errorf("read identity record %s: %w", in.Spec.IdentityRecord, err)
		}
		d, err := declaredOf(&idrec)
		if err != nil {
			return err
		}
		rehash := !isTrue(in.Status.Conditions, v1alpha1.ConditionQualified) // a worker restart keeps Qualified and skips the rehash
		data = judgeVerify(d, v, rehash, sh)
		// A shared Instance's record carries its share and injected cap, and its engine's cap is judged against it
		// (HBEP-259, phase 1); an unshared Instance's is as before.
		var wait bool
		if data, wait, err = p.shareVerification(in, alloc, data, v); err != nil || wait {
			return err
		}
		// The warm-up this verification's Instance asks and is judged at, kept with it (warmUpSessions), and its device's
		// co-tenancy, which the gate keys it at (keyShare).
		if shareable(alloc) {
			data.WarmUpSessions = warmUpShare(sh.targetSessions, alloc)
			if s, found, err := shareOf(in, alloc); err != nil {
				return err
			} else if found {
				data.CoTenancy = s.coTenancy
			}
		}
		data.Instance, data.DeploymentID, data.Generation = in.Name, string(in.Spec.DeploymentID), gen
		data.Restart = restartKind(in)
		data.GPUType = p.gpuType(alloc)
		if err := p.r.writeVerification(p.ctx, p.mdName(in), in, gen, data); err != nil {
			return err
		}
	}
	now := metav1.NewTime(p.now)
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		s.VerificationRecord, s.Verdict = name, data.Verdict
		if data.Verdict == v1alpha1.VerdictPass {
			cond(&s.Conditions, v1alpha1.ConditionVerified, metav1.ConditionTrue, v1alpha1.ReasonPassed, "verification record "+name+" passed", in.Generation, now)
		} else {
			cond(&s.Conditions, v1alpha1.ConditionVerified, metav1.ConditionFalse, v1alpha1.ReasonFailed, data.Message, in.Generation, now)
		}
	}); err != nil {
		return err
	}
	if data.Verdict == v1alpha1.VerdictPass {
		return nil
	}
	return p.failedVerification(in, alloc, name, data, st,
		func() (bool, error) { return p.r.earlierRehashFailure(p.ctx, in, gen) },
		func(signal string) error { return p.restart(in, alloc, signal, "", st, verificationNote(data.Cause)) })
}

// failedVerification acts on a failed verification record: a failed rehash restages through the
// whole-Instance rung, once (earlier says whether a rehash failed before); a failed engine read verifies
// again after retry, a worker restart, with the restart signal it is given; so does a shared Instance's cap
// mismatch, on its own ladder; a settings contradiction or a shape that does not fit stops the class; and
// the Instance fails.
func (p *pass) failedVerification(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, name string, data verificationData, st settings, earlier func() (bool, error), retry func(signal string) error) error {
	switch data.Cause {
	case causeRehash:
		earlier, err := earlier()
		if err != nil {
			return err
		}
		if !earlier {
			// Move the staged copy aside and restage: the whole-Instance rung
			// (HBEP-7, Instance start).
			return p.restart(in, alloc, signalRehash, v1alpha1.PartInstance, st)
		}
		// A failed rehash is a staging or node fault that stops no class: keep on failure may keep its Allocation.
		return p.failEnd(in, alloc, v1alpha1.ReasonVerificationFailed, "the rehash failed again after restaging: "+data.Message,
			"the rehash failed again after restaging: "+verificationNote(data.Cause), true)
	case causeError:
		// One failed engine read (a slow first request, a metrics read) is
		// not a verdict on the engine: verify again after a worker restart,
		// the ladder's first rung, which the restart limits bound (review of
		// PR 88).
		return retry(signalVerifyRead)
	case causeCap:
		// A shared Instance's engine runs another cap than its share implies (HBEP-259, phase 1, The cap:
		// Verification): that Instance's verification fails and it restarts on its own ladder, never the
		// class-wide stop below, since the cap is no deployment-ID input and a stop keyed on the ID would hold
		// every Instance of the class.
		return retry(signalCapMismatch)
	case causeContradiction, causeShape:
		lifts := stopLifts(data.Cause, true)
		// The Instance caused it, so it is the event's related object (HBEP-8, Events; as for CapacityDropped).
		p.r.Recorder.Event(p.mdObject(in), in, eventDegraded, v1alpha1.ReasonVerificationFailed,
			fmt.Sprintf("Instance %s: %s; provisioning in its class stops until %s", in.Name, verificationNote(data.Cause), lifts))
		// Stop the class in this pass too: the record stops it in every later
		// one (classBlocked), and this pass must not provision there either.
		if pv := p.pvOf(in.Labels); pv != nil && pv.hasClass && p.ids[pv.class] != nil && string(p.ids[pv.class].id) == string(in.Spec.DeploymentID) {
			p.ids[pv.class].blocked = "verification record " + name + ": " + data.Message
			p.degrade(v1alpha1.ReasonVerificationFailed, "provisioning in class %s/%s is stopped until %s: %s", pv.class.GPUModel, pv.class.CPUArch, lifts, data.Message)
		}
	}
	return p.failNoted(in, alloc, v1alpha1.ReasonVerificationFailed, data.Message, verificationNote(data.Cause))
}

func restartKind(in *v1alpha1.Instance) string {
	switch c := conditionReason(in, v1alpha1.ConditionVerified); c {
	case v1alpha1.ReasonWorkerRestart:
		return "worker"
	case v1alpha1.ReasonInstanceRestart:
		return "instance"
	}
	if verificationGeneration(in) > 1 {
		return "restart"
	}
	return "start"
}

func conditionReason(in *v1alpha1.Instance, typ string) string {
	for _, c := range in.Status.Conditions {
		if c.Type == typ {
			return c.Reason
		}
	}
	return ""
}

func (p *pass) gpuType(alloc *v1alpha1.Allocation) string {
	regs := p.r.Backend.registrations(alloc.UID)
	if len(regs) == 0 || len(regs[len(regs)-1].gpus) == 0 {
		return ""
	}
	return regs[len(regs)-1].gpus[0].Name
}

func (p *pass) mdName(in *v1alpha1.Instance) string { return p.key.Name }

// mdObject is the object an event about the deployment is attached to: the
// ModelDeployment, or the Instance once the ModelDeployment is gone.
func (p *pass) mdObject(in *v1alpha1.Instance) client.Object {
	if p.md != nil {
		return p.md
	}
	return in
}

// becomeReady makes the Instance ready (HBEP-7, Instance start), records its
// first ready time and, for the first Instance of its Allocation, the class's
// start-to-ready time (HBEP-7, Handover).
func (p *pass) becomeReady(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) error {
	now := metav1.NewTime(p.now)
	first := in.Status.ReadyTime == nil
	if err := p.setStatus(in, func(s *v1alpha1.InstanceStatus) {
		s.Phase = v1alpha1.InstanceReady
		if s.ReadyTime == nil {
			s.ReadyTime = &now
		}
		cond(&s.Conditions, v1alpha1.ConditionHealthy, metav1.ConditionTrue, v1alpha1.ReasonHealthy, "ready", in.Generation, now)
	}); err != nil {
		return err
	}
	if first {
		p.r.Recorder.Event(in, nil, eventReady, v1alpha1.EventReasonReady, "verified, qualified and warmed up; the front routes to it")
	}
	// Its ID's proof and the removal of its mark, in the pass's own view at once (proven.go).
	p.noteReady(in)
	// A hold of its ID lifts at once (hold.go); a failed lift write fails the pass after step 6.
	if err := p.liftOnReady(in); err != nil {
		p.liftErr = errors.Join(p.liftErr, err)
		return err
	}
	// A retry on an Allocation kept after a failure is ready: the mark is cleared (HBEP-7, Keep on failure, The mark). A
	// failed clear here is retried later in the same pass by clearKeptMarks, which reports its own error.
	_ = p.clearKeptMark(alloc)
	return nil
}

// firstOnAllocation reports whether the Instance is the first created on its
// Allocation: start-to-ready is measured only for it (HBEP-7, Handover). Two
// Instances are on one Allocation when they name it and carry the same joined
// mark (none, or the one Allocation's UID): a joined Instance of an earlier
// Allocation of the same name was on another (HBEP-259, phase 1, The joined mark).
func (p *pass) firstOnAllocation(in *v1alpha1.Instance) bool {
	for _, o := range p.insts {
		if o.UID != in.UID && o.Spec.AllocationRef.Name == in.Spec.AllocationRef.Name && joinedOf(o) == joinedOf(in) && o.CreationTimestamp.Before(&in.CreationTimestamp) {
			return false
		}
	}
	return true
}

// readVerification reads a verification record's data, if the record exists.
func (r *Reconciler) readVerification(ctx context.Context, ns, name string) (verificationData, bool, error) {
	var rec appsv1.ControllerRevision
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &rec)
	if apierrors.IsNotFound(err) {
		return verificationData{}, false, nil
	}
	if err != nil {
		return verificationData{}, false, fmt.Errorf("read verification record %s: %w", name, err)
	}
	var d verificationData
	if err := json.Unmarshal(rec.Data.Raw, &d); err != nil {
		return verificationData{}, false, fmt.Errorf("verification record %s: %w", name, err)
	}
	return d, true, nil
}

// writeVerification creates a verification record. One that already exists is
// left as it is (HBEP-7: read, never rewritten).
func (r *Reconciler) writeVerification(ctx context.Context, md string, in *v1alpha1.Instance, gen int64, d verificationData) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	rec, err := v1alpha1.NewVerificationRecord(in.Namespace, md, string(in.Spec.DeploymentID), in.UID, gen, raw)
	if err != nil {
		return err
	}
	return r.createRecord(ctx, rec)
}

// createRecord creates a verification record; one that already exists is left as it is.
func (r *Reconciler) createRecord(ctx context.Context, rec *appsv1.ControllerRevision) error {
	if err := r.Client.Create(ctx, rec, owner); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create verification record %s: %w", rec.Name, err)
	}
	return nil
}

// earlierRehashFailure reports whether an earlier verification of the Instance
// failed its rehash.
func (r *Reconciler) earlierRehashFailure(ctx context.Context, in *v1alpha1.Instance, gen int64) (bool, error) {
	for g := int64(1); g < gen; g++ {
		name, err := v1alpha1.VerificationRecordName(in.UID, g)
		if err != nil {
			return false, err
		}
		d, ok, err := r.readVerification(ctx, in.Namespace, name)
		if err != nil {
			return false, err
		}
		if ok && d.Cause == causeRehash {
			return true, nil
		}
	}
	return false, nil
}

// classBlocked returns why provisioning in a class is stopped: a verification
// of its current ID failed on a settings contradiction, or on a shape that
// does not fit. The records outlive everything else, so the stop survives a
// restart. A contradiction is keyed on the deployment ID alone: a new serving
// spec, with a new ID, lifts it. A shape misfit is keyed on the ID and the
// workload's shapes (science-agent ruling, 31 Oct 2026): the current shapes
// are checked again against the context limit and template overhead the
// record holds, so a workload edit that makes them fit lifts the stop, with
// one event, and an edit to another misfit keeps it, with an event naming the
// new shape.
//
// It also returns what lifts the stop, for the condition's message (stopLifts).
func (r *Reconciler) classBlocked(ctx context.Context, md *v1alpha1.ModelDeployment, id v1alpha1.FullDeploymentID, sh shapes) (blocked, lifts string, err error) {
	var list appsv1.ControllerRevisionList
	if err := r.Reader.List(ctx, &list, client.InNamespace(md.Namespace), client.MatchingLabels{
		v1alpha1.LabelRecord:          v1alpha1.RecordVerification,
		v1alpha1.LabelDeploymentID:    id.Display(),
		v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(md.Name),
	}); err != nil {
		return "", "", fmt.Errorf("list verification records: %w", err)
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	key := shapesKey(sh)
	for i := range list.Items {
		var d verificationData
		name := list.Items[i].Name
		if json.Unmarshal(list.Items[i].Data.Raw, &d) != nil || d.DeploymentID != string(id) || d.Verdict != v1alpha1.VerdictFail {
			continue
		}
		switch d.Cause {
		case causeContradiction:
			return fmt.Sprintf("verification record %s: %s", name, d.Message), stopLifts(causeContradiction, true), nil
		case causeShape:
			if d.MaxModelLen < 1 {
				// No context limit to test the workload against: the shapes cannot lift this stop.
				return fmt.Sprintf("verification record %s: %s", name, d.Message), stopLifts(causeShape, false), nil
			}
			if _, err := sh.resolved(d.MaxModelLen, d.Overhead); err != nil {
				if r.memory().once("shape-stop/" + name + "/" + key) {
					r.Recorder.Event(md, nil, eventDegraded, v1alpha1.ReasonVerificationFailed,
						fmt.Sprintf("the workload's shapes do not fit the context limit %d that verification record %s found: %v", d.MaxModelLen, name, err))
				}
				return fmt.Sprintf("verification record %s found max-model-len %d and a template overhead of %d, and the workload does not fit: %v", name, d.MaxModelLen, d.Overhead, err), stopLifts(causeShape, true), nil
			}
			if r.memory().once("shape-lift/" + name + "/" + key) {
				r.Recorder.Event(md, nil, eventReady, v1alpha1.EventReasonShapesFit,
					fmt.Sprintf("the workload now fits the context limit %d that verification record %s found; provisioning in the class resumes", d.MaxModelLen, name))
			}
		}
	}
	return "", "", nil
}

// stopLifts says what lifts a class's verification stop, for the messages of its event and of
// ModelDeployment's Degraded condition (api/v1alpha1/conditions.go, ReasonVerificationFailed). A settings
// contradiction stops the class until the serving spec changes. A shape misfit stops it until the spec or the
// workload's resolved shapes change (science-agent ruling, 31 Oct 2026), unless the record holds no context limit
// to test the shapes against (shapesTestable false): then only a new spec lifts it, and the message says so.
func stopLifts(cause string, shapesTestable bool) string {
	if cause == causeShape && shapesTestable {
		return "the serving spec or the workload's resolved shapes change"
	}
	return "the serving spec changes"
}

// shapesKey identifies a workload's shapes, defaults applied, for the shape
// stop's events.
func shapesKey(sh shapes) string {
	longest := int32(-1)
	if sh.longest != nil {
		longest = *sh.longest
	}
	return fmt.Sprintf("%d-%d-%d-%d-%d", sh.short, sh.typical, longest, sh.outputTypical, sh.outputLongest)
}
