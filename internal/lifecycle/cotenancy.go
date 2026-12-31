package lifecycle

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A listed Instance's co-tenants (HBEP-259, phase 1, Start order and builds: A waiting Instance says why; Failures and
// release: A restage that needs a build, Crashes are correlated; PR D2). Every path here acts only on what a list-mode
// report carries (Waiting, a co-tenant's exit, the refused build's Staging.Reason) on an Allocation with a share record,
// so a single Instance, and an unshared deployment, read and decide exactly as before.

// annotationCoTenantWait, on an Instance, carries the time it has waited on a co-tenant, as its reports said, since the
// start its health.startTimeout deadline runs from (its start instruction, or its latest restart), so the allowance
// survives a controller restart (HBEP-259, phase 1, A waiting Instance says why: "every health.startTimeout deadline of a
// listed Instance, its first start's and each restart's at rung 1 or 2", must allow for the wait). Its value is
// coTenantWait as JSON. It is written twice per wait, when a fresh report first shows it and when one shows it over. It is
// a lifecycle-owned annotation, as drain-started is.
const annotationCoTenantWait = v1alpha1.Group + "/co-tenant-wait"

// coTenantWait is the annotation's value: from is the start the deadline runs from (a carrier of another start is
// none: a new start resets it), since when an open wait began (by the controller's receipt of the report that first
// showed it; "" while none is open), and waited the seconds of the waits closed since from.
type coTenantWait struct {
	From   string `json:"from"`
	Since  string `json:"since"`
	Waited string `json:"waited"`
}

// deadlineStart is the start an Instance's health.startTimeout deadline runs from: its start instruction, or its latest
// restart when that is later (startSignal); zero when it has had no start instruction.
func deadlineStart(in *v1alpha1.Instance) time.Time {
	from := in.Status.StartInstructionTime
	if from == nil {
		return time.Time{}
	}
	start := from.Time
	if r := in.Status.Restarts; len(r) > 0 && r[len(r)-1].Time.After(start) {
		start = r[len(r)-1].Time.Time
	}
	return start
}

// coTenantAllowance is how much later an Instance's start deadline falls for its waits on a co-tenant (HBEP-259, phase
// 1, A waiting Instance says why): the waits closed since its deadline's start, plus an open one: up to now while the
// agent is not unreachable (after a controller restart an open wait counts as running until the first fresh report),
// and up to the last report's time once it is, so a silent agent stretches nothing. A fresh report that shows the
// Instance waiting opens a wait; one that shows it waiting no longer closes it; each is written to the annotation
// before the deadline is judged. Without a list-mode report's Waiting it is 0, and nothing is written.
func (p *pass) coTenantAllowance(in *v1alpha1.Instance, av agentView) (time.Duration, error) {
	start := deadlineStart(in)
	if start.IsZero() {
		return 0, nil
	}
	from := start.UTC().Format(time.RFC3339Nano)
	var c coTenantWait
	if raw, ok := in.Annotations[annotationCoTenantWait]; !ok || json.Unmarshal([]byte(raw), &c) != nil || c.From != from {
		c = coTenantWait{From: from}
	}
	waited, errW := strconv.ParseInt(c.Waited, 10, 64)
	since, errS := time.Parse(time.RFC3339Nano, c.Since)
	if (c.Waited != "" && (errW != nil || waited < 0)) || (c.Since != "" && errS != nil) {
		c, waited, since = coTenantWait{From: from}, 0, time.Time{} // unreadable: none, never a wait of unknown length
	}
	open := c.Since != ""
	changed := false
	// Only a fresh report received since the start counts: one from before a restart says nothing of this start.
	if av.report != nil && !av.unreachable && !av.reportAt.Before(start) {
		switch waiting := av.report.Waiting != nil; {
		case waiting && !open:
			c.Since, since, open, changed = av.reportAt.UTC().Format(time.RFC3339Nano), av.reportAt, true, true
		case !waiting && open:
			if d := av.reportAt.Sub(since); d > 0 {
				waited += int64(d.Round(time.Second) / time.Second)
			}
			c.Since, open, changed = "", false, true
			c.Waited = strconv.FormatInt(waited, 10)
		}
	}
	if changed {
		v, err := json.Marshal(c)
		if err != nil {
			return 0, err
		}
		if err := p.setMeta(in, func(n *v1alpha1.Instance) {
			if n.Annotations == nil {
				n.Annotations = map[string]string{}
			}
			n.Annotations[annotationCoTenantWait] = string(v)
		}); err != nil {
			return 0, err
		}
	}
	allow := time.Duration(waited) * time.Second
	if open {
		end := p.now
		if av.unreachable {
			end = av.reportAt // the last report's time; zero when none came to this process
		}
		if end.After(since) {
			allow += end.Sub(since)
		}
	}
	return allow, nil
}

// signalCoTenantCrash is the restart signal of an unrequested exit that came within crashWindow after a co-tenant's on its
// device (HBEP-259, phase 1, Crashes are correlated): the restart climbs its Instance's ladder as any does, and status.restarts
// records it as such, so a RestartLoop end holds only when the ladder would be spent without those restarts (holdExempt).
const signalCoTenantCrash = "CoTenantCrash"

// deviceExit is one worker exit seen in a list-mode report, timed by the agent's clock (ExitedAt).
type deviceExit struct {
	inst types.UID
	key  string
	at   time.Time
	seen time.Time
}

// recordDeviceExits keeps, for the Allocation, every worker exit the report's list shows with its ExitedAt, each once,
// for crashKeep after it was first seen: a co-tenant already restarted no longer shows its exit in the report.
func (m *memory) recordDeviceExits(alloc types.UID, listed []agentapi.InstanceReport, now time.Time) []deviceExit {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deviceExits == nil {
		m.deviceExits = map[types.UID][]deviceExit{}
	}
	kept := m.deviceExits[alloc][:0:0]
	have := map[string]bool{}
	for _, x := range m.deviceExits[alloc] {
		if now.Sub(x.seen) <= crashKeep {
			kept = append(kept, x)
			have[x.key] = true
		}
	}
	for _, ir := range listed {
		for _, w := range ir.Workers {
			if w.Phase != agentapi.PartExited || w.ExitedAt == nil {
				continue
			}
			start := ""
			if w.StartTime != nil {
				start = w.StartTime.UTC().Format(time.RFC3339Nano)
			}
			k := fmt.Sprintf("%s/%s/%d/%d/%s", ir.UID, w.Name, w.Generation, w.PID, start)
			if have[k] {
				continue
			}
			have[k] = true
			kept = append(kept, deviceExit{inst: types.UID(ir.UID), key: k, at: *w.ExitedAt, seen: now})
		}
	}
	m.deviceExits[alloc] = kept
	return append([]deviceExit(nil), kept...)
}

// sameDevice reports whether two Instances' claims name one device of the Allocation: every Instance of a one-GPU job is
// on its one device (phase 1's group Allocations), whether or not its claim is still in the record (one that ended alone
// has lost it); otherwise both claims are in the record, at one position.
func sameDevice(a *v1alpha1.Allocation, x, y types.UID) bool {
	if b := a.Spec.ForProvider.Batch; b == nil || b.GPUs <= 1 {
		return true
	}
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return false
	}
	pos := map[types.UID]int32{}
	for _, e := range entries {
		if e.UID != "" {
			pos[e.UID] = e.GPUIndex
		}
	}
	px, okx := pos[x]
	py, oky := pos[y]
	return okx && oky && px == py
}

// coTenantCrash reports whether the Instance's unrequested worker exit, in its current report, came within crashWindow
// after a co-tenant's on its device (HBEP-259, phase 1, Crashes are correlated, read so: of a pair the later exit is the
// exempt one, a co-tenant's failed start makes a pair too, and both exits are timed by the agent's clock). A co-tenant is
// another Instance on the Allocation whose worker exit its agent reported, which only a listed, so confirmed, Instance
// has; its exit is read from the same report's list, or from this process's memory once it has restarted. Two exits at
// one instant make no pair. Only on an Allocation with a share record, from a list-mode report.
func (p *pass) coTenantCrash(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, av agentView) bool {
	if !hasShareRecord(alloc) || av.listed == nil || av.report == nil {
		return false
	}
	// Its exit: the worker its report shows exited, timed by the agent's clock (a listed Instance runs one worker).
	var mine time.Time
	for _, w := range av.report.Workers {
		if w.Phase == agentapi.PartExited && w.ExitedAt != nil && w.ExitedAt.After(mine) {
			mine = *w.ExitedAt
		}
	}
	if mine.IsZero() {
		return false
	}
	for _, x := range p.mem.recordDeviceExits(alloc.UID, av.listed, p.now) {
		if x.inst == in.UID || !x.at.Before(mine) || mine.Sub(x.at) > crashWindow || !sameDevice(alloc, in.UID, x.inst) {
			continue
		}
		return true
	}
	return false
}

// ladderSpent reports whether the restarts, those signalled skip excepted, spend the ladder for a restart forced to
// force (climbWith's rule), as the ladder would have climbed without the skipped ones. A whole-Instance restart that was
// forced there stays on that rung: a failed staging or rehash, and one the router rung forced once its attempts were
// spent (as many router restarts before it as a rung allows, routerRung). A worker restart stays on the worker's rung (a
// throughput gate's retry is one, forced there). Every other whole-Instance restart is replayed in order, on the
// worker's rung while it has attempts left, else on the whole Instance's: a restart pushed up to the whole Instance
// only because skipped restarts had spent the worker's rung counts as the worker restart it would have been (HBEP-259,
// phase 1, Crashes are correlated: "a RestartLoop end holds only when its ladder would be spent without the restarts
// those exempt exits caused"). Only coTenantExempt asks it, for a ladder with a co-tenant's crash in it.
func ladderSpent(recent []v1alpha1.InstanceRestart, force, worker, skip string, attempts int32) bool {
	var workerTries, instTries, routerTries int32
	for _, r := range recent {
		switch {
		case r.Part == v1alpha1.PartRouter:
			routerTries++
			continue
		case skip != "" && r.Signal == skip:
			continue
		}
		switch {
		case r.Part == v1alpha1.PartInstance && (r.Signal == signalStaging || r.Signal == signalRehash || routerTries >= attempts):
			instTries++ // forced to the whole-Instance rung, as it was
		case r.Part == worker:
			workerTries++
		case r.Part != v1alpha1.PartInstance:
			// another worker's restart: not this ladder's
		case workerTries < attempts:
			workerTries++
		default:
			instTries++
		}
	}
	switch {
	case force == forceWorker:
		return false
	case force != v1alpha1.PartInstance && workerTries < attempts:
		return false
	}
	return instTries >= attempts
}

// coTenantExempt reports whether a spent ladder's RestartLoop end holds no deployment ID: only when a restart in it was
// a co-tenant's crash (signalCoTenantCrash) and the ladder would not be spent without those (ladderSpent). With no such
// restart, which every unshared Instance's ladder is, it is false, and the end holds as before.
func coTenantExempt(recent []v1alpha1.InstanceRestart, force, worker string, attempts int32) bool {
	for _, r := range recent {
		if r.Signal == signalCoTenantCrash {
			return !ladderSpent(recent, force, worker, signalCoTenantCrash, attempts)
		}
	}
	return false
}
