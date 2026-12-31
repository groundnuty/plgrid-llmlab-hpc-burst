package lifecycle

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The crash-loop hold (HBEP-7, Health and restarts, The crash-loop hold; #834's first item; the science agent's
// ruling of 26 Dec 2026 on open question 15, and its ratification of the Gemini Carbon review's fixes, PR #837).
//
// A hold begins only when no Instance of a deployment ID is ready, and lifts by itself when an Instance of that ID
// becomes ready. Its triggers are an Instance that ends with RestartLoop, or with QualificationFailed or StartTimeout
// without ever having been ready, a QualificationFailed made by the throughput gate excepted (the suspect-reference
// rule needs a second miss from a second Allocation). The hold is a record, written in the pass that ends the
// Instance, before the end is written; an ID is held while any unlifted record names it; each lift marks every
// unlifted record of the ID and class lifted, as metadata, since a ControllerRevision's data never changes. While it
// holds, the class's placement checks pass over every Provider (targetOf), so no Allocation and no Instance is
// created on the ID; nothing that exists is cancelled, drained or blocked.

// holdShapes are the workload's defaulted inputs that a failed first start's record keeps: a change to any of them
// lifts its hold. They exist on every start, a StartTimeout before verification included.
type holdShapes struct {
	Short          int32  `json:"short"`
	Typical        int32  `json:"typical"`
	Longest        *int32 `json:"longest,omitempty"`
	OutputTypical  int32  `json:"outputTypical"`
	OutputLongest  int32  `json:"outputLongest"`
	TargetSessions int32  `json:"targetSessions"`
	ToolCalls      bool   `json:"toolCalls"`
}

func holdShapesOf(sh shapes) holdShapes {
	return holdShapes{Short: sh.short, Typical: sh.typical, Longest: sh.longest, OutputTypical: sh.outputTypical,
		OutputLongest: sh.outputLongest, TargetSessions: sh.targetSessions, ToolCalls: sh.toolCalls}
}

func (a holdShapes) equal(b holdShapes) bool {
	if (a.Longest == nil) != (b.Longest == nil) || (a.Longest != nil && *a.Longest != *b.Longest) {
		return false
	}
	a.Longest, b.Longest = nil, nil
	return a == b
}

// holdData is a crash-loop hold record's data. EndMessage and Conditions keep why the Instance failed, since the
// Instance and its job's log may be gone when an operator reads the hold (HBEP-7, The crash-loop hold, Kept and lifted,
// as amended by #881). A record written before them has neither.
type holdData struct {
	Trigger      string                    `json:"trigger"`
	Instance     string                    `json:"instance"`
	InstanceUID  types.UID                 `json:"instanceUID"`
	EndTime      metav1.Time               `json:"endTime"`
	Class        v1alpha1.AcceleratorClass `json:"class"`
	DeploymentID v1alpha1.FullDeploymentID `json:"deploymentID"`
	FirstStart   bool                      `json:"firstStart"`
	Shapes       *holdShapes               `json:"shapes,omitempty"`
	EndMessage   string                    `json:"endMessage,omitempty"`
	Conditions   []holdCondition           `json:"conditions,omitempty"`
}

// holdCondition is one of the failed Instance's conditions that is not True when it ends, as its hold record keeps it.
type holdCondition struct {
	Type    string                 `json:"type"`
	Status  metav1.ConditionStatus `json:"status"`
	Reason  string                 `json:"reason"`
	Message string                 `json:"message"`
}

// holdMessageMax bounds each message a hold record keeps: a condition's message may be 32 KiB, and the record lives on.
const holdMessageMax = 4 << 10

// cutHoldMessage cuts s to holdMessageMax bytes on a character boundary, ending a cut one with "…".
func cutHoldMessage(s string) string {
	if len(s) <= holdMessageMax {
		return s
	}
	return agentapi.TruncateUTF8(s, holdMessageMax-len("…")) + "…"
}

// holdConditionsOf is the Instance's conditions that are not True as its end with reason and msg leaves them, in their
// stored order, each message cut. The record is written before the end, so the end's own write is applied to a copy
// first: a failed end sets Healthy False with the end's reason and message (endReleasing), replacing whatever an earlier
// restart left there.
func holdConditionsOf(in *v1alpha1.Instance, reason, msg string) []holdCondition {
	conds := slices.Clone(in.Status.Conditions)
	if !cleanEnd(reason) {
		cond(&conds, v1alpha1.ConditionHealthy, metav1.ConditionFalse, reason, msg, in.Generation, metav1.Time{})
	}
	var out []holdCondition
	for _, c := range conds {
		if c.Status == metav1.ConditionTrue {
			continue
		}
		out = append(out, holdCondition{Type: c.Type, Status: c.Status, Reason: c.Reason, Message: cutHoldMessage(c.Message)})
	}
	return out
}

// holdTrigger reports whether an Instance ending with reason triggers a crash-loop hold, and whether it is a failed
// first start (QualificationFailed or StartTimeout of an Instance never ready).
func holdTrigger(in *v1alpha1.Instance, reason string) (trigger, firstStart bool) {
	switch reason {
	case v1alpha1.ReasonRestartLoop:
		return true, false
	case v1alpha1.ReasonQualificationFailed, v1alpha1.ReasonStartTimeout:
		if in.Status.ReadyTime != nil {
			return false, false
		}
		if reason == v1alpha1.ReasonQualificationFailed && in.Status.Gate != nil && in.Status.Gate.Verdict == v1alpha1.GateMissed {
			return false, false // the throughput gate's miss: the suspect-reference rule takes it
		}
		return true, true
	}
	return false, false
}

// readyOfID reports whether an Instance of the deployment ID other than those in skip is ready. A stale Instance, of
// an earlier deployment of the same name, never counts, nor does one being deleted: it is on its way out.
func (p *pass) readyOfID(id v1alpha1.FullDeploymentID, skip ...types.UID) bool {
	for _, o := range p.insts {
		if !slices.Contains(skip, o.UID) && p.holdEnds[o.UID] == "" && !p.stale[o.UID] && o.DeletionTimestamp.IsZero() && o.Spec.DeploymentID == id && o.Status.Phase == v1alpha1.InstanceReady {
			return true
		}
	}
	return false
}

// holdKey names one hold: a deployment ID in a class.
type holdKey struct {
	class v1alpha1.AcceleratorClass
	id    v1alpha1.FullDeploymentID
}

// holdClassOf returns the class of a failed Instance: its Provider's, or, when that Provider is no longer allowed,
// the class whose current deployment ID is the Instance's. ok is false when neither is known: a hold record would
// then name no class, and could neither hold nor be lifted by a spec change, so none is written.
func (p *pass) holdClassOf(in *v1alpha1.Instance) (v1alpha1.AcceleratorClass, bool) {
	if pv := p.pvOf(in.Labels); pv != nil && pv.hasClass {
		return pv.class, true
	}
	for c, cid := range p.ids {
		if cid != nil && cid.id == in.Spec.DeploymentID {
			return c, true
		}
	}
	return v1alpha1.AcceleratorClass{}, false
}

// recordHold writes the crash-loop hold record of an Instance that is about to end with reason, when the reason
// triggers a hold and no other Instance of its ID is ready. It raises the degraded event when the record makes a
// new hold: a second record on an ID already held (a primary and its extra both failing) adds none. A record of
// that name that already exists is the same record: a retried pass writes nothing new.
func (p *pass) recordHold(in *v1alpha1.Instance, reason, msg string) error {
	if p.md == nil || in.Spec.DeploymentID == "" {
		return nil
	}
	trigger, first := holdTrigger(in, reason)
	if !trigger || p.readyOfID(in.Spec.DeploymentID, in.UID) {
		return nil
	}
	// A RestartLoop whose ladder would not be spent without the restarts its co-tenants' crashes caused holds nothing
	// (HBEP-259, phase 1, Crashes are correlated; climbWith marks it).
	if reason == v1alpha1.ReasonRestartLoop && p.holdExempt[in.UID] {
		return nil
	}
	class, ok := p.holdClassOf(in)
	if !ok {
		return nil
	}
	if first && p.md.Spec.Workload == nil {
		return nil // a spec with no workload is refused (SpecUnsupported) and places nothing: there is nothing to hold
	}
	// A proven ID's first failed first start is its one retry, recorded instead of a hold (proven.go).
	if first {
		if took, err := p.provenRetry(in, reason); took || err != nil {
			return err
		}
	}
	// The end message and the Instance's conditions as its end leaves them: the failing check's condition is written
	// before the end (failCheckWith), and the end's own Healthy condition, which carries msg, is applied here as the
	// end will write it.
	d := holdData{Trigger: reason, Instance: in.Name, InstanceUID: in.UID, EndTime: metav1.NewTime(p.now),
		Class: class, DeploymentID: in.Spec.DeploymentID, FirstStart: first,
		EndMessage: cutHoldMessage(msg), Conditions: holdConditionsOf(in, reason, msg)}
	if first {
		sh := holdShapesOf(resolveShapes(p.md))
		d.Shapes = &sh
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	rec, err := v1alpha1.NewCrashLoopHoldRecord(in.Namespace, p.md.Name, string(in.Spec.DeploymentID), in.UID, raw)
	if err != nil {
		return err
	}
	created := true
	if err := p.r.Client.Create(p.ctx, rec, owner); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create crash-loop hold record %s: %w", rec.Name, err)
		}
		created = false
		// A pass that wrote the record and was cut short before the end is retried here. If the hold was lifted in
		// between, the record is lifted, and the same failure holds nothing again.
		var stored appsv1.ControllerRevision
		if err := p.r.Reader.Get(p.ctx, client.ObjectKeyFromObject(rec), &stored); err != nil {
			return fmt.Errorf("read crash-loop hold record %s: %w", rec.Name, err)
		}
		if stored.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] != "" {
			return nil
		}
	}
	k := holdKey{class, in.Spec.DeploymentID}
	g := []heldRecord{{rec: *rec, data: d}}
	if created && !p.holds[k] {
		p.r.Recorder.Event(p.md, nil, eventDegraded, v1alpha1.ReasonCrashLoopHeld, holdMessage(g)+": provisioning on that ID is held")
	}
	if p.holds == nil {
		p.holds = map[holdKey]bool{}
	}
	p.holds[k] = true
	p.keepHeld(k, g...)
	// The pass that ends the Instance creates nothing on the ID either: the holds were read at its start, before
	// this record existed, and placement runs later in the same pass.
	if cid := p.ids[class]; cid != nil && cid.id == in.Spec.DeploymentID && (cid.held == "" || cid.retryWait) {
		// A retry wait the pass found earlier gives way to the hold (proven.go).
		cid.held, cid.retryWait = holdMessage(g), false
		p.degrade(v1alpha1.ReasonCrashLoopHeld, "provisioning in class %s/%s is held: %s", class.GPUModel, class.CPUArch, cid.held)
	}
	return nil
}

// holdMessage is the condition's and the hold event's text for one hold's unlifted records: the trigger, the failed
// Instance and its end, the held ID, the record, and what lifts the hold (HBEP-7, The crash-loop hold, What it shows).
func holdMessage(g []heldRecord) string {
	first := g[0].data
	return fmt.Sprintf("Instance %s ended %s %s at %s with no Instance of deployment ID %s ready (record %s%s); it lifts when an Instance of the ID becomes ready, the serving spec %s, or the annotation %s names a record",
		first.Instance, first.Trigger, holdWhy(first.FirstStart), first.EndTime.UTC().Format(time.RFC3339), first.DeploymentID.Display(),
		g[0].rec.Name, holdMore(len(g)), holdLiftsBy(g), v1alpha1.AnnotationLiftCrashLoopHold)
}

func holdWhy(first bool) string {
	if first {
		return "on its first start"
	}
	return "after its restarts"
}

// heldRecord is one unlifted crash-loop hold record, read.
type heldRecord struct {
	rec  appsv1.ControllerRevision
	data holdData
}

// applyHolds reads the ModelDeployment's unlifted crash-loop hold records, across deployment IDs, lifts each group of
// one ID and class whose hold has lifted (an Instance of the ID ready, the class's resolved current ID changed, the
// workload's inputs changed after a failed first start, or the operator's annotation naming one of its records),
// durably and with one event, and marks the class held for each group that still holds its current ID. It runs after
// the classes' current IDs are known (prepareServed).
func (p *pass) applyHolds() error {
	var list appsv1.ControllerRevisionList
	if err := p.r.Reader.List(p.ctx, &list, client.InNamespace(p.md.Namespace), client.MatchingLabels{
		v1alpha1.LabelRecord:          v1alpha1.RecordCrashLoopHold,
		v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(p.md.Name),
	}); err != nil {
		return fmt.Errorf("list crash-loop hold records: %w", err)
	}
	groups := map[holdKey][]heldRecord{}
	var keys []holdKey
	for _, rec := range list.Items {
		if rec.Annotations[v1alpha1.AnnotationModelDeployment] != p.md.Name || rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] != "" {
			continue
		}
		var d holdData
		if json.Unmarshal(rec.Data.Raw, &d) != nil || d.DeploymentID == "" {
			continue
		}
		k := holdKey{d.Class, d.DeploymentID}
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
		}
		groups[k] = append(groups[k], heldRecord{rec: rec, data: d})
	}
	sort.Slice(keys, func(i, j int) bool { return string(keys[i].id) < string(keys[j].id) })
	var current *holdShapes
	if p.specErr == "" && p.md.Spec.Workload != nil {
		sh := holdShapesOf(resolveShapes(p.md))
		current = &sh
	}
	lift := p.md.Annotations[v1alpha1.AnnotationLiftCrashLoopHold]
	for _, k := range keys {
		g := groups[k]
		sort.Slice(g, func(i, j int) bool { return g[i].rec.Name < g[j].rec.Name })
		cid := p.ids[k.class]
		// An Instance that wrote one of the group's records is ending, though a pass cut short may have left it ready:
		// it never lifts its own hold (its end is carried out, resumeHoldEnd).
		var own []types.UID
		for _, r := range g {
			own = append(own, r.data.InstanceUID)
			if p.holdEnds == nil {
				p.holdEnds = map[types.UID]string{}
			}
			p.holdEnds[r.data.InstanceUID] = r.data.Trigger
		}
		cause := ""
		switch {
		case p.readyOfID(k.id, own...):
			cause = "an Instance of the held ID is ready"
		case cid != nil && cid.problem == "" && cid.id != "" && cid.id != k.id:
			cause = "the serving spec changed"
		case current != nil && holdShapesChanged(g, *current):
			cause = "the workload changed"
		case lift != "" && holdNamed(g, lift):
			cause = "the operator lifted it (annotation " + v1alpha1.AnnotationLiftCrashLoopHold + ")"
		}
		if cause != "" {
			if err := p.liftHold(g, cause, strings.TrimSpace(lift)); err != nil {
				return err
			}
			p.r.Recorder.Event(p.md, nil, eventReady, v1alpha1.EventReasonCrashLoopHoldLifted,
				fmt.Sprintf("the crash-loop hold on deployment ID %s in class %s/%s lifted: %s", k.id.Display(), k.class.GPUModel, k.class.CPUArch, cause))
			continue
		}
		if p.holds == nil {
			p.holds = map[holdKey]bool{}
		}
		p.holds[k] = true
		p.keepHeld(k, g...)
		if cid == nil || cid.id != k.id {
			continue // a held ID that is not the class's current one blocks nothing in this pass
		}
		msg := holdMessage(g)
		cid.held = msg
		p.degrade(v1alpha1.ReasonCrashLoopHeld, "provisioning in class %s/%s is held: %s", k.class.GPUModel, k.class.CPUArch, msg)
	}
	return nil
}

// keepHeld keeps a hold's unlifted records for the rest of the pass, so that an Instance of its ID that becomes ready
// later in the pass lifts it (liftOnReady).
func (p *pass) keepHeld(k holdKey, g ...heldRecord) {
	if p.heldGroups == nil {
		p.heldGroups = map[holdKey][]heldRecord{}
	}
	p.heldGroups[k] = append(p.heldGroups[k], g...)
}

// liftOnReady lifts, at once, every unlifted hold of in's ID that the pass knows (read at step 2, or written in this
// pass), never one whose record names in: a hold lifts by itself when an Instance of its ID becomes ready (HBEP-7, The
// crash-loop hold, What lifts it), and an Instance that becomes ready in step 6 and leaves ready before the next pass's
// step 2 (drained as surplus in step 7, a hedge's loser) would otherwise never be seen ready there (#834's finding 4).
// The class is no longer held for the rest of the pass. A failed lift write returns its error: becomeReady records it,
// and the pass fails after step 6, so nothing is drained before the lift is written; a later pass then sees the
// Instance still ready at step 2, or the lift written.
func (p *pass) liftOnReady(in *v1alpha1.Instance) error {
	if in.Spec.DeploymentID == "" || p.holdEnds[in.UID] != "" {
		return nil
	}
	keys := make([]holdKey, 0, len(p.heldGroups))
	for k := range p.heldGroups {
		if k.id == in.Spec.DeploymentID {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].class.GPUModel+"/"+keys[i].class.CPUArch < keys[j].class.GPUModel+"/"+keys[j].class.CPUArch
	})
	for _, k := range keys {
		var g []heldRecord
		for _, r := range p.heldGroups[k] {
			if r.data.InstanceUID != in.UID {
				g = append(g, r)
			}
		}
		if len(g) == 0 {
			continue
		}
		const cause = "an Instance of the held ID is ready"
		if err := p.liftHold(g, cause, ""); err != nil {
			return err
		}
		delete(p.heldGroups, k)
		p.holds[k] = false
		p.r.Recorder.Event(p.md, nil, eventReady, v1alpha1.EventReasonCrashLoopHoldLifted,
			fmt.Sprintf("the crash-loop hold on deployment ID %s in class %s/%s lifted: %s", k.id.Display(), k.class.GPUModel, k.class.CPUArch, cause))
		// The class's held state and its CrashLoopHeld reason are this hold's only when it is on the class's current ID,
		// as recordHold and applyHolds set them; an old ID's lift leaves a current ID's hold alone.
		if cid := p.ids[k.class]; cid != nil && cid.id == k.id {
			if !cid.retryWait {
				cid.held = ""
			}
			prefix := fmt.Sprintf("provisioning in class %s/%s is held: ", k.class.GPUModel, k.class.CPUArch)
			kept := p.degraded[:0]
			for _, d := range p.degraded {
				if d.reason != v1alpha1.ReasonCrashLoopHeld || !strings.HasPrefix(d.message, prefix) {
					kept = append(kept, d)
				}
			}
			p.degraded = kept
		}
	}
	return nil
}

// resumeHoldEnd carries out an end that a crash-loop hold's record decided and a pass did not finish: the record is
// written before the end, so a pass cut short between the two (a crash, a conflict on the status write) leaves an
// Instance that has not ended under its own unlifted record. Like resumeGateFailure, it ends it with the record's
// trigger. It reports whether it acted.
func (p *pass) resumeHoldEnd(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) (bool, error) {
	trigger, ok := p.holdEnds[in.UID]
	if !ok || ended(in) {
		return false, nil
	}
	msg := fmt.Sprintf("its %s was decided and its crash-loop hold recorded, and the pass that ended it was cut short", trigger)
	// Each trigger by its constant, so every end reason the controller writes is one the scan of reasons can read
	// (endreasons_scan_test.go).
	switch trigger {
	case v1alpha1.ReasonRestartLoop:
		return true, p.fail(in, alloc, v1alpha1.ReasonRestartLoop, msg)
	case v1alpha1.ReasonQualificationFailed:
		return true, p.fail(in, alloc, v1alpha1.ReasonQualificationFailed, msg)
	case v1alpha1.ReasonStartTimeout:
		return true, p.fail(in, alloc, v1alpha1.ReasonStartTimeout, msg)
	}
	return false, nil
}

func holdMore(n int) string {
	if n > 1 {
		return fmt.Sprintf(", and %d more", n-1)
	}
	return ""
}

// holdLiftsBy names what changes lift the group: the workload too only when every record is a failed first start's.
func holdLiftsBy(g []heldRecord) string {
	for _, r := range g {
		if !r.data.FirstStart {
			return "changes"
		}
	}
	return "or the workload changes"
}

// holdShapesChanged reports whether the workload's current inputs differ from every record's, for a group of failed
// first starts only: a RestartLoop hold is not lifted by the shapes (open question 15).
func holdShapesChanged(g []heldRecord, current holdShapes) bool {
	for _, r := range g {
		if !r.data.FirstStart || r.data.Shapes == nil || r.data.Shapes.equal(current) {
			return false
		}
	}
	return true
}

func holdNamed(g []heldRecord, name string) bool {
	for _, r := range g {
		if r.rec.Name == strings.TrimSpace(name) {
			return true
		}
	}
	return false
}

// liftHold marks every record of a group lifted, with the cause and the time. The record the operator's annotation
// names (named) is marked last: a pass cut short between two marks leaves it unlifted, so the next pass still finds
// the annotation naming an unlifted record, marks the rest, and raises the one event.
func (p *pass) liftHold(g []heldRecord, cause, named string) error {
	mark := cause + " at " + p.now.UTC().Format("2006-01-02T15:04:05Z")
	sort.SliceStable(g, func(i, j int) bool { return g[i].rec.Name != named && g[j].rec.Name == named })
	for i := range g {
		rec := g[i].rec.DeepCopy()
		orig := rec.DeepCopy()
		if rec.Annotations == nil {
			rec.Annotations = map[string]string{}
		}
		rec.Annotations[v1alpha1.AnnotationCrashLoopHoldLifted] = mark
		if err := p.r.Client.Patch(p.ctx, rec, client.MergeFrom(orig), owner); err != nil {
			return fmt.Errorf("mark crash-loop hold record %s lifted: %w", rec.Name, err)
		}
	}
	return nil
}
