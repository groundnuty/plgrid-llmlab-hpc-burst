package lifecycle

// A proven ID's one retry (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers). An ID is proven for a
// ModelDeployment once an Instance of that deployment on that ID has been ready, kept in status.provenIDs, whose only
// writer is the deployment's own pass. A failed first start of a proven ID while no Instance of it is ready holds
// nothing once: it is recorded as the entry's retry mark, before its end. The second consecutive one holds.
//
// The proof and the removal of the mark are made where a pass observes an Instance of the ID ready: before any
// Instance is acted on (reconcileProofs, step 3's observations) and in step 6 as an Instance enters ready (noteReady),
// in the pass's own view at once; the pass's next status write persists them, and nothing later in the pass
// recomputes the list. The mark is its own status write before the end (provenRetry); a failed write ends nothing.
// It is unspent while its Instance exists and has not ended, and spent once that Instance has ended, since any other
// end drops it first (dropUnspentMark, before the end is written). A failed first start while the mark names an
// Instance that has not ended waits for that end, and nothing is placed on the ID meanwhile (retryWaits).

import (
	"fmt"
	"slices"
	"sort"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// provenMax is how many entries a class keeps: its current ID's and the previous one's (The bound).
const provenMax = 2

// provenIndex returns the index of the class's entry for id, or -1.
func provenIndex(list []v1alpha1.ProvenID, class v1alpha1.AcceleratorClass, id v1alpha1.FullDeploymentID) int {
	for i := range list {
		if list[i].AcceleratorClass == class && list[i].ID == id {
			return i
		}
	}
	return -1
}

// provenNext is the lastCurrentTime an entry of the class takes now: the later of now and one second past the latest
// other entry's of the class, so two entries of a class never share one (whole seconds, as status keeps them).
func provenNext(list []v1alpha1.ProvenID, class v1alpha1.AcceleratorClass, skip int, now time.Time) metav1.Time {
	at := now.UTC().Truncate(time.Second)
	for i := range list {
		if i == skip || list[i].AcceleratorClass != class {
			continue
		}
		if after := list[i].LastCurrentTime.Time.Add(time.Second); !after.Before(at) {
			at = after
		}
	}
	return metav1.NewTime(at)
}

// moveCurrent moves the lastCurrentTime of the class's entry for its current ID id when another entry of the class has
// one that is not earlier: its ID is the class's current one again (a rollback), so it is the latest. It reports
// whether it changed the list.
func moveCurrent(list []v1alpha1.ProvenID, class v1alpha1.AcceleratorClass, id v1alpha1.FullDeploymentID, now time.Time) bool {
	i := provenIndex(list, class, id)
	if i < 0 {
		return false
	}
	for j := range list {
		if j != i && list[j].AcceleratorClass == class && !list[j].LastCurrentTime.Before(&list[i].LastCurrentTime) {
			list[i].LastCurrentTime = provenNext(list, class, i, now)
			return true
		}
	}
	return false
}

// addProven returns list with the class's entry for id written when it has none: the proof (instance, readyTime) and a
// lastCurrentTime later than the class's others. When the class already keeps provenMax others, the one with the
// earlier lastCurrentTime is removed. The proof of an entry that exists is never rewritten. It reports whether it
// changed the list.
func addProven(list []v1alpha1.ProvenID, class v1alpha1.AcceleratorClass, id v1alpha1.FullDeploymentID, instance string, readyTime, now time.Time) ([]v1alpha1.ProvenID, bool) {
	if provenIndex(list, class, id) >= 0 {
		return list, false
	}
	var others []int
	for i := range list {
		if list[i].AcceleratorClass == class {
			others = append(others, i)
		}
	}
	e := v1alpha1.ProvenID{AcceleratorClass: class, ID: id, Instance: instance,
		ReadyTime: metav1.NewTime(readyTime.UTC().Truncate(time.Second)), LastCurrentTime: provenNext(list, class, -1, now)}
	if len(others) >= provenMax {
		oldest := others[0]
		for _, i := range others[1:] {
			if list[i].LastCurrentTime.Before(&list[oldest].LastCurrentTime) {
				oldest = i
			}
		}
		list = slices.Delete(list, oldest, oldest+1)
	}
	return append(list, e), true
}

// sortedClasses lists the pass's classes in a fixed order, so the entries are written the same way every pass.
func (p *pass) sortedClasses() []v1alpha1.AcceleratorClass {
	out := make([]v1alpha1.AcceleratorClass, 0, len(p.ids))
	for c := range p.ids {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].GPUModel != out[j].GPUModel {
			return out[i].GPUModel < out[j].GPUModel
		}
		return out[i].CPUArch < out[j].CPUArch
	})
	return out
}

// readyInstanceOf returns a ready Instance of the ID that readyOfID counts (not stale, not being deleted, not one
// whose crash-loop hold decided its end, which a pass cut short may have left ready), or nil.
func (p *pass) readyInstanceOf(id v1alpha1.FullDeploymentID) *v1alpha1.Instance {
	for _, o := range p.insts {
		if p.holdEnds[o.UID] == "" && !p.stale[o.UID] && o.DeletionTimestamp.IsZero() && o.Spec.DeploymentID == id && o.Status.Phase == v1alpha1.InstanceReady {
			return o
		}
	}
	return nil
}

// readyTimeOf is the Instance's first ready time, or now for one that has none recorded yet.
func readyTimeOf(in *v1alpha1.Instance, now time.Time) time.Time {
	if in.Status.ReadyTime != nil {
		return in.Status.ReadyTime.Time
	}
	return now
}

// applyReady is what observing a ready Instance of the class's ID id does to the list: the entry of the class's current
// ID is written (its proof) when it has none, and the ID's entry loses its mark. A class whose current ID cannot be
// resolved gets no entry. It reports whether it changed the list.
func (p *pass) applyReady(list []v1alpha1.ProvenID, class v1alpha1.AcceleratorClass, in *v1alpha1.Instance) ([]v1alpha1.ProvenID, bool) {
	changed := false
	if cid := p.ids[class]; cid != nil && cid.problem == "" && cid.id != "" && cid.id == in.Spec.DeploymentID {
		var c bool
		list, c = addProven(list, class, cid.id, in.Name, readyTimeOf(in, p.now), p.now)
		changed = c
	}
	if i := provenIndex(list, class, in.Spec.DeploymentID); i >= 0 && list[i].Retry != nil {
		list[i].Retry = nil
		changed = true
	}
	return list, changed
}

// reconcileProofs is the observation before any Instance is acted on (step 3): each class whose current ID is resolved
// has its entry's lastCurrentTime moved when its ID is current again, and, for each ready Instance of an ID, the
// current ID's entry written and the ID's entry's mark removed. One status write carries the changes; a failed one
// fails the pass, which then acts on nothing, so no failure is judged against a view that lacks them, and the next
// pass makes them.
func (p *pass) reconcileProofs() error {
	md := p.md
	if md == nil || !md.DeletionTimestamp.IsZero() || md.Spec.Source.Served == nil {
		return nil
	}
	list := md.DeepCopy().Status.ProvenIDs
	changed := false
	for _, class := range p.sortedClasses() {
		cid := p.ids[class]
		if cid == nil || cid.problem != "" || cid.id == "" {
			continue // a class whose current ID is not resolved: nothing is written for it
		}
		if moveCurrent(list, class, cid.id, p.now) {
			changed = true
		}
		if r := p.readyInstanceOf(cid.id); r != nil {
			var c bool
			if list, c = p.applyReady(list, class, r); c {
				changed = true
			}
		}
	}
	// Any entry whose ID has a ready Instance loses its mark, the previous ID's too (its primary may still serve).
	for i := range list {
		if list[i].Retry != nil && p.readyInstanceOf(list[i].ID) != nil {
			list[i].Retry = nil
			changed = true
		}
	}
	if !changed {
		return nil
	}
	next := md.DeepCopy()
	next.Status.ProvenIDs = list
	if err := p.updateMDStatus(next); err != nil {
		return fmt.Errorf("write the proven IDs: %w", err)
	}
	return nil
}

// noteReady is the observation in step 6 as an Instance enters ready: in the pass's own view at once, persisted by the
// pass's next status write (a mark's, a drop's, or step 10's).
func (p *pass) noteReady(in *v1alpha1.Instance) {
	if p.md == nil || p.md.Spec.Source.Served == nil {
		return
	}
	class, ok := p.holdClassOf(in)
	if !ok {
		return
	}
	if list, c := p.applyReady(p.md.Status.ProvenIDs, class, in); c {
		p.md.Status.ProvenIDs = list
		p.provenUnsaved = true
	}
}

// persistReady makes durable what observing in ready does to the list (its ID's proof, its mark's removal) before in
// leaves ready by a drain or an end: step 6's observation is held in the pass's own view until the next status write,
// and an Instance that becomes ready and leaves it in one pass is never seen ready again. It reads the Instance, not
// the pass's view, so a view another write of the pass replaced loses nothing. A failed write returns its error, and
// the caller leaves in ready for the next pass to observe. It writes when the view holds a step-6 observation not yet
// persisted, or when the Instance's own observation changes the view (one another write of the pass replaced).
func (p *pass) persistReady(in *v1alpha1.Instance) error {
	if p.md == nil || p.md.Spec.Source.Served == nil || in.Status.Phase != v1alpha1.InstanceReady || p.holdEnds[in.UID] != "" || in.Spec.DeploymentID == "" {
		return nil
	}
	class, ok := p.holdClassOf(in)
	if !ok {
		return nil
	}
	next := p.md.DeepCopy()
	list, c := p.applyReady(next.Status.ProvenIDs, class, in)
	if !c && !p.provenUnsaved {
		return nil // the view holds it and was persisted
	}
	next.Status.ProvenIDs = list
	if err := p.updateMDStatus(next); err != nil {
		return fmt.Errorf("write Instance %s's proof before it leaves ready: %w", in.Name, err)
	}
	return nil
}

// deriveRetryWaits finds, from what is stored, the failed first starts that wait on a proven ID's retry: an Instance
// never ready and not ended whose failed check is recorded (its Qualified or WarmedUp condition False, reason Failed,
// written before its end; a throughput-gate miss excepted), while its ID's mark names another Instance that has not
// ended. Its re-judging needs its agent's report, which a restarted controller or an unreachable agent may not have
// yet; the wait, and the placement it blocks, must not lapse meanwhile. Run before steps 7 and 8.
func (p *pass) deriveRetryWaits() {
	if p.md == nil || p.md.Spec.Source.Served == nil {
		return
	}
	for _, in := range p.insts {
		if ended(in) || p.stale[in.UID] || !in.DeletionTimestamp.IsZero() || in.Status.ReadyTime != nil {
			continue
		}
		if g := in.Status.Gate; g != nil && g.Verdict == v1alpha1.GateMissed {
			continue
		}
		failed := false
		for _, t := range []string{v1alpha1.ConditionQualified, v1alpha1.ConditionWarmedUp} {
			if c := apimeta.FindStatusCondition(in.Status.Conditions, t); c != nil && c.Status == metav1.ConditionFalse && c.Reason == v1alpha1.ReasonFailed {
				failed = true
			}
		}
		if failed {
			p.retryWaits(in, v1alpha1.ReasonQualificationFailed)
		}
	}
}

// provenFirstStart reports whether a failed first start of in, ending with reason, is one the proven-ID rules judge: it
// would write a hold record were its ID unproven (holdTrigger's failed first start, no other Instance of the ID ready,
// a known class, a workload). It returns the Instance's class and its entry's index (-1 when the ID is unproven).
func (p *pass) provenFirstStart(in *v1alpha1.Instance, reason string) (v1alpha1.AcceleratorClass, int, bool) {
	if p.md == nil || in.Spec.DeploymentID == "" || p.md.Spec.Workload == nil {
		return v1alpha1.AcceleratorClass{}, -1, false
	}
	if _, first := holdTrigger(in, reason); !first || p.readyOfID(in.Spec.DeploymentID, in.UID) {
		return v1alpha1.AcceleratorClass{}, -1, false
	}
	class, ok := p.holdClassOf(in)
	if !ok {
		return v1alpha1.AcceleratorClass{}, -1, false
	}
	return class, provenIndex(p.md.Status.ProvenIDs, class, in.Spec.DeploymentID), true
}

// markUnspent reports whether the mark names an Instance that exists and has not ended. One that has ended, or that is
// gone (restart.window deletes an ended Instance; an Instance keeps its drain finalizer until its end is written), is
// spent.
func (p *pass) markUnspent(r *v1alpha1.ProvenRetry) bool {
	if r == nil {
		return false
	}
	o := p.instanceByUID(r.InstanceUID)
	return o != nil && !ended(o)
}

// retryWaits reports whether a failed first start of in must wait: its proven ID's mark names another Instance that has
// not ended. It is ended only after that Instance's end is written, so it is judged against a settled mark, and nothing
// is placed on the ID meanwhile, as for a held ID (Reconcile loop, steps 7 and 8).
func (p *pass) retryWaits(in *v1alpha1.Instance, reason string) bool {
	class, i, ok := p.provenFirstStart(in, reason)
	if !ok || i < 0 {
		return false
	}
	r := p.md.Status.ProvenIDs[i].Retry
	if r == nil || r.InstanceUID == in.UID || !p.markUnspent(r) {
		return false
	}
	msg := fmt.Sprintf("the failed first start of Instance %s waits for the end of Instance %s, which holds deployment ID %s's one retry; nothing is placed on that ID until then",
		in.Name, r.Instance, in.Spec.DeploymentID.Display())
	if cid := p.ids[class]; cid != nil && cid.id == in.Spec.DeploymentID && cid.held == "" {
		// Placement reads held (targetOf); retryWait tells the readers that take held for a crash-loop hold (the
		// no-overlap decision, the serving window's start-to-ready, a missing primary's reason) that it is not one.
		cid.held, cid.retryWait = msg, true
	}
	if p.retryWait == "" {
		p.retryWait = msg // shown as Progressing False, reason RetryPending (writeStatus)
	}
	return true
}

// provenRetry is a failed first start of a proven ID: the first is recorded as the entry's mark, in a status write of
// its own before the end (a failed write ends nothing), and holds nothing; a mark already naming the Instance is the
// same retry. It reports whether it took the failure, so that no hold record is written; a mark naming another, ended
// Instance is spent, and the second consecutive failure holds as for an unproven ID.
func (p *pass) provenRetry(in *v1alpha1.Instance, reason string) (bool, error) {
	_, i, ok := p.provenFirstStart(in, reason)
	if !ok || i < 0 {
		return false, nil
	}
	switch r := p.md.Status.ProvenIDs[i].Retry; {
	case r != nil && r.InstanceUID == in.UID:
		return true, nil
	case r != nil:
		return false, nil
	}
	next := p.md.DeepCopy()
	next.Status.ProvenIDs[i].Retry = &v1alpha1.ProvenRetry{Instance: in.Name, InstanceUID: in.UID, Reason: reason,
		RecordedTime: metav1.NewTime(p.now.UTC().Truncate(time.Second))}
	if err := p.updateMDStatus(next); err != nil {
		return true, fmt.Errorf("record deployment ID %s's one retry: %w", in.Spec.DeploymentID.Display(), err)
	}
	return true, nil
}

// dropUnspentMark drops a mark that names in when in ends with anything but a failed first start, in a status write
// before that end is written: a mark is spent only by its Instance's failed first start. A failed write returns its
// error, and the caller ends nothing.
func (p *pass) dropUnspentMark(in *v1alpha1.Instance, reason string) error {
	if p.md == nil {
		return nil
	}
	if _, first := holdTrigger(in, reason); first {
		return nil
	}
	next := p.md.DeepCopy()
	dropped := false
	for i := range next.Status.ProvenIDs {
		if r := next.Status.ProvenIDs[i].Retry; r != nil && r.InstanceUID == in.UID {
			next.Status.ProvenIDs[i].Retry = nil
			dropped = true
		}
	}
	if !dropped {
		return nil
	}
	if err := p.updateMDStatus(next); err != nil {
		return fmt.Errorf("drop Instance %s's retry mark before its %s end: %w", in.Name, reason, err)
	}
	return nil
}
