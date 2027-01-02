package lifecycle

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// degradedOrder ranks the Degraded reasons: the condition carries the first
// that applies, and its message lists every one (HBEP-7, Events and
// conditions, The ranking; science-agent decision, 1 Nov 2026, from PR #151's
// review).
var degradedOrder = []string{
	v1alpha1.ReasonSpecUnsupported, v1alpha1.ReasonPartitionTooShort, v1alpha1.ReasonFrontNotConfigured,
	v1alpha1.ReasonVerificationFailed, v1alpha1.ReasonCrashLoopHeld, v1alpha1.ReasonIdentityUnresolved, v1alpha1.ReasonRestartLoop,
	v1alpha1.ReasonSubmissionRejected, v1alpha1.ReasonNoOverlapSlot, v1alpha1.ReasonSubmitLimitReached,
	v1alpha1.ReasonProviderUnavailable, v1alpha1.ReasonReplacementLate, v1alpha1.ReasonCapacityDropped,
}

// writeStatus writes a served ModelDeployment's status (HBEP-7, Reconcile
// loop, step 10): the counts, the current IDs, every ID that still has
// Instances, each class's start-to-ready time, the retention mode, the
// conditions and the generation reconciled with its time.
func (p *pass) writeStatus() error {
	md := p.md
	next := md.DeepCopy()
	s := &next.Status
	now := metav1.NewTime(p.now)
	desired := md.Spec.Instances
	if p.shutdown {
		desired = 0
	}
	var live, ready int32
	active := map[v1alpha1.FullDeploymentID]*v1alpha1.ActiveDeploymentID{}
	everReady := len(md.Status.StartToReady) > 0
	for _, in := range p.insts {
		if p.stale[in.UID] {
			continue
		}
		if in.Status.ReadyTime != nil {
			everReady = true
		}
		if ended(in) {
			continue
		}
		live++
		if in.Status.Phase == v1alpha1.InstanceReady && in.DeletionTimestamp.IsZero() {
			ready++
		}
		a, ok := active[in.Spec.DeploymentID]
		if !ok {
			a = &v1alpha1.ActiveDeploymentID{ID: in.Spec.DeploymentID}
			if pv := p.pvOf(in.Labels); pv != nil && pv.hasClass {
				c := pv.class
				a.AcceleratorClass = &c
			}
			active[in.Spec.DeploymentID] = a
		}
		a.Instances++
	}
	p.submissionRejected()
	p.noOverlapGap(ready, desired)
	if everReady && ready < desired {
		p.degrade(v1alpha1.ReasonCapacityDropped, "%d of %d desired Instances are ready", ready, desired)
	}
	s.Instances, s.ReadyInstances, s.DesiredInstances = live, ready, desired
	s.CurrentIDs = nil
	for _, c := range p.classList {
		if cid := p.ids[c]; cid != nil && cid.id != "" {
			cc := c
			s.CurrentIDs = append(s.CurrentIDs, v1alpha1.ClassDeploymentID{AcceleratorClass: &cc, ID: cid.id})
		}
	}
	s.ActiveIDs = nil
	for _, a := range active {
		s.ActiveIDs = append(s.ActiveIDs, *a)
	}
	sort.Slice(s.ActiveIDs, func(i, j int) bool { return s.ActiveIDs[i].ID < s.ActiveIDs[j].ID })
	for _, m := range p.measuredStartToReady() {
		replaced := false
		for i := range s.StartToReady {
			if s.StartToReady[i].AcceleratorClass == m.AcceleratorClass {
				if m.MeasuredTime.After(s.StartToReady[i].MeasuredTime.Time) {
					s.StartToReady[i] = m
				}
				replaced = true
			}
		}
		if !replaced {
			s.StartToReady = append(s.StartToReady, m)
		}
	}
	// Each class's start-up outcomes, beside its start-to-ready time (HBEP-7, Hedging (beta), The start-up failure
	// rate; outcomes.go).
	p.recordStartOutcomes(s)
	// A suspect entry: the gate's verdicts are counted, and an entry suspended, in the pass that judges them
	// (recordVerdict); here a listing or a miss whose entry the profile no longer holds is removed (HBEP-7, The
	// throughput gate: a suspect reference; suspension.go).
	p.liftSuspensions(s)
	s.Retention = &v1alpha1.RetentionStatus{EffectiveMode: md.Spec.RetentionPolicy.EffectiveMode()}
	gen := md.Generation
	if ready >= desired {
		cond(&s.Conditions, v1alpha1.ConditionReady, metav1.ConditionTrue, v1alpha1.ReasonEnoughReady, fmt.Sprintf("%d of %d desired Instances are ready", ready, desired), gen, now)
	} else {
		cond(&s.Conditions, v1alpha1.ConditionReady, metav1.ConditionFalse, v1alpha1.ReasonNotEnoughReady, fmt.Sprintf("%d of %d desired Instances are ready", ready, desired), gen, now)
	}
	if reason, msg := p.degradedSummary(); reason != "" {
		cond(&s.Conditions, v1alpha1.ConditionDegraded, metav1.ConditionTrue, reason, msg, gen, now)
	} else {
		cond(&s.Conditions, v1alpha1.ConditionDegraded, metav1.ConditionFalse, v1alpha1.ReasonAsDesired, "no degradation", gen, now)
	}
	stable := ready == desired && live == desired
	if held := p.keptWarmHoldingTheDelete(); held != "" {
		// The delete waits on marked, started Allocations: the controller does nothing until one is released, and says which and how.
		cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonHeldByKeptWarm, held, gen, now)
	} else if rec := md.Status.Ended; rec != nil && deploymentspec.Ended(md) {
		// The recorded end (HBEP-7, The recorded end): the deployment stays shut down whatever its spec says.
		at := deploymentspec.FormatRecordedEnd(rec.Time.Time)
		if rec.Reason == v1alpha1.EndRecordServingWindow {
			cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonWindowEnded,
				"the serving window ended at "+at+"; it is final: create a new ModelDeployment to serve again", gen, now)
		} else {
			cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonEnded,
				"ended at "+at+"; a later spec.endTime reopens nothing: reopen with the annotation "+v1alpha1.AnnotationReopen+"="+at, gen, now)
		}
	} else if wait := p.retryWaitMsg(); wait != "" {
		// A failed first start waits on a proven ID's retry, and nothing is placed on the ID until the marked Instance's end
		// (HBEP-7, The crash-loop hold, Triggers; proven.go).
		cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonRetryPending, wait, gen, now)
	} else if stable {
		cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonStable, "the desired Instances serve", gen, now)
	} else {
		msg := fmt.Sprintf("%d Instances live, %d ready, %d desired", live, ready, desired)
		if hs := p.hedgeProviders(); len(hs) > 0 {
			msg += "; " + strings.Join(hs, "; ")
		}
		// Each Instance staging, by what its fresh report's bytes show and the time since its start (stagingnote.go).
		if ss := p.stagingClauses(); len(ss) > 0 {
			msg += "; " + strings.Join(ss, "; ")
		}
		cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionTrue, v1alpha1.ReasonProvisioning, msg, gen, now)
	}
	s.ObservedGeneration, s.LastReconcileTime = gen, &now
	// The one-off serving window's block: the start written once, the effective end (and the pass's requeue at it),
	// the latest reachable end and the ignored fields (HBEP-7, The one-off serving window).
	started := p.windowStatus(next)
	if err := p.updateMDStatus(next); err != nil {
		return err
	}
	p.windowEvents(started)
	return nil
}

// keptWarmHoldingTheDelete says what holds a deployment's delete, or "" when nothing does: while the deployment is being deleted under
// held-by-kept-warm, each marked, started Allocation remaining, with its hard end and the profile's maxIdle if it sets one, and that an
// approved Release frees it (HBEP-10, The report, Kept warm: "status says why").
func (p *pass) keptWarmHoldingTheDelete() string {
	md := p.md
	if md == nil || md.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(md, v1alpha1.FinalizerKeptWarm) {
		return ""
	}
	var parts []string
	for _, name := range orderedKeys(p.allocs) {
		a := p.allocs[name]
		if !a.DeletionTimestamp.IsZero() || !keptWarmStarted(a) {
			continue
		}
		part := a.Name
		if h := a.Status.AtProvider.HardEnd; h != nil {
			part += " (hard end " + h.UTC().Format(time.RFC3339)
		} else {
			part += " (hard end not known"
		}
		if pv := p.pvOf(a.Labels); pv != nil && pv.profile != nil && pv.settings.maxIdle != nil {
			part += ", maxIdle " + pv.settings.maxIdle.String()
		}
		parts = append(parts, part+")")
	}
	if len(parts) == 0 {
		return ""
	}
	return "the delete waits for kept-warm Allocations: " + strings.Join(parts, "; ") + "; an approved Release frees it"
}

func (p *pass) updateMDStatus(next *v1alpha1.ModelDeployment) error {
	if err := p.r.Client.Status().Update(p.ctx, next, owner); err != nil {
		return fmt.Errorf("update ModelDeployment %s status: %w", next.Name, err)
	}
	*p.md = *next
	p.provenUnsaved = false // next carried the pass's view of provenIDs (proven.go)
	return nil
}

// measuredStartToReady derives each class's newest start-to-ready
// measurement from persisted fields: the first Instance created on an
// Allocation, its ReadyTime, minus its Allocation's start (HBEP-7, Handover).
// It is read again at every pass, so a measurement whose status write was lost
// (a crash, a conflict) is written by a later pass while the Allocation lives.
func (p *pass) measuredStartToReady() []v1alpha1.ClassStartToReady {
	newest := map[v1alpha1.AcceleratorClass]v1alpha1.ClassStartToReady{}
	for _, in := range p.insts {
		a := p.allocFor(in)
		pv := p.pvOf(in.Labels)
		if p.stale[in.UID] || in.Status.ReadyTime == nil || a == nil || a.Status.AtProvider.StartTime == nil || pv == nil || !pv.hasClass || !p.firstOnAllocation(in) {
			continue
		}
		d := in.Status.ReadyTime.Sub(a.Status.AtProvider.StartTime.Time)
		if d < 0 {
			continue
		}
		if cur, ok := newest[pv.class]; ok && !in.Status.ReadyTime.After(cur.MeasuredTime.Time) {
			continue
		}
		newest[pv.class] = v1alpha1.ClassStartToReady{
			AcceleratorClass: pv.class, Duration: v1alpha1.Duration(d.String()), Instance: in.Name, MeasuredTime: *in.Status.ReadyTime,
		}
	}
	out := make([]v1alpha1.ClassStartToReady, 0, len(newest))
	for _, m := range newest {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MeasuredTime.Before(&out[j].MeasuredTime) })
	return out
}

// submissionRejected shows a Provider's Rejected attempt as SubmissionRejected,
// with the scheduler's reason. The Provider's controller retries with backoff,
// and the lifecycle controller does not switch providers in alpha (HBEP-7,
// Provisioning). A refusal for a full submit limit, which the record's Code
// says (told by Slurm's reason name), is no failure: it shows as
// SubmitLimitReached in place of SubmissionRejected, with Slurm's reason line
// (HBEP-4, QOS limits). It names the Provider, the limit and Slurm's reason
// line (HBEP-7, Events and conditions): the limit is the profile's
// maxSubmitPerUser when it models one; otherwise, as for an association's
// AssocMaxSubmitJobLimit, the reason name in the line is the only statement
// of the limit. Neither ends an Instance, so neither counts toward RestartLoop
// or a class pause (HBEP-7, Health and restarts).
func (p *pass) submissionRejected() {
	names := make([]string, 0, len(p.allocs))
	for n := range p.allocs {
		names = append(names, n)
	}
	sort.Strings(names) // a map ranges in any order; the messages of one reason must not
	for _, n := range names {
		a := p.allocs[n]
		sub := a.Status.AtProvider.Submission
		if !a.DeletionTimestamp.IsZero() || sub == nil || sub.State != v1alpha1.SubmissionRejected || a.Annotations[v1alpha1.AnnotationJobID] != "" {
			continue
		}
		if sub.Code == v1alpha1.ReasonSubmitLimitReached {
			limit := ""
			if pv := p.pvOf(a.Labels); pv != nil {
				if t := refusedLimitText(pv, a); t != "" {
					limit = ", at its " + t
				}
			}
			p.degrade(v1alpha1.ReasonSubmitLimitReached, "Allocation %s on Provider %s%s: attempt %d was refused for a full submit limit and waits for the backoff: %s", a.Name, a.Labels[v1alpha1.LabelProvider], limit, sub.Attempt, sub.Reason)
			continue
		}
		p.degrade(v1alpha1.ReasonSubmissionRejected, "Allocation %s: attempt %d was rejected: %s", a.Name, sub.Attempt, sub.Reason)
	}
}

// degradedSummary returns the first Degraded reason in degradedOrder and a
// message naming every reason that applies, each once.
func (p *pass) degradedSummary() (string, string) {
	if len(p.degraded) == 0 {
		return "", ""
	}
	byReason := map[string][]string{}
	for _, d := range p.degraded {
		if !contains(byReason[d.reason], d.message) {
			byReason[d.reason] = append(byReason[d.reason], d.message)
		}
	}
	var first string
	var parts []string
	for _, r := range degradedOrder {
		msgs, ok := byReason[r]
		if !ok {
			continue
		}
		if first == "" {
			first = r
		}
		parts = append(parts, r+": "+strings.Join(msgs, "; "))
	}
	return first, strings.Join(parts, " | ")
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// writeManagedStatus writes a managed-source ModelDeployment's status (HBEP-7,
// Reconcile loop, step 1): it has no Instances by design, so desiredInstances
// and readyInstances are 0 and Progressing is false with ManagedSource; Ready
// follows the catalog entry: true while an allowed managed Provider on the
// entry's platform lists the catalog name now and its CredentialsRejected is
// not true.
func (p *pass) writeManagedStatus() error {
	md := p.md
	m := md.Spec.Source.Managed
	next := md.DeepCopy()
	s := &next.Status
	now := metav1.NewTime(p.now)
	gen := md.Generation
	status, reason, msg, err := p.r.catalogReady(p.ctx, md)
	if err != nil {
		return err
	}
	cond(&s.Conditions, v1alpha1.ConditionReady, status, reason, msg, gen, now)
	cond(&s.Conditions, v1alpha1.ConditionProgressing, metav1.ConditionFalse, v1alpha1.ReasonManagedSource,
		fmt.Sprintf("catalog entry %s on platform %s: a managed source has no Instances by design", m.CatalogName, m.Platform), gen, now)
	apimeta.RemoveStatusCondition(&s.Conditions, v1alpha1.ConditionDegraded)
	s.Instances, s.ReadyInstances, s.DesiredInstances = 0, 0, 0
	s.CurrentIDs, s.ActiveIDs = nil, nil
	s.Retention = &v1alpha1.RetentionStatus{EffectiveMode: md.Spec.RetentionPolicy.EffectiveMode()}
	s.ObservedGeneration, s.LastReconcileTime = gen, &now
	return p.updateMDStatus(next)
}

// catalogReady decides a managed source's Ready condition. A served
// deployment's rule is the reverse: it ignores managed Providers.
func (r *Reconciler) catalogReady(ctx context.Context, md *v1alpha1.ModelDeployment) (metav1.ConditionStatus, string, string, error) {
	m := md.Spec.Source.Managed
	var all v1alpha1.ProviderList
	if err := r.Client.List(ctx, &all); err != nil {
		return "", "", "", fmt.Errorf("list Providers: %w", err)
	}
	names, err := selectedProviderNames(md.Spec.Providers, all.Items)
	if err != nil {
		return metav1.ConditionFalse, v1alpha1.ReasonProviderNotOnPlatform, err.Error(), nil
	}
	byName := map[string]*v1alpha1.Provider{}
	for i := range all.Items {
		byName[all.Items[i].Name] = &all.Items[i]
	}
	var onPlatform []*v1alpha1.Provider
	for _, n := range names {
		pr, ok := byName[n]
		if !ok || pr.Labels[v1alpha1.LabelPlatform] != m.Platform {
			continue
		}
		var prof v1alpha1.PlatformProfile
		if err := r.Client.Get(ctx, client.ObjectKey{Name: pr.Spec.PlatformProfileRef.Name}, &prof); err != nil || prof.Spec.ProviderKind != v1alpha1.PlatformManaged {
			continue
		}
		onPlatform = append(onPlatform, pr)
	}
	if len(onPlatform) == 0 {
		return metav1.ConditionFalse, v1alpha1.ReasonProviderNotOnPlatform,
			fmt.Sprintf("no allowed managed Provider carries platform %q (label %s)", m.Platform, v1alpha1.LabelPlatform), nil
	}
	rejected := ""
	for _, pr := range onPlatform {
		for _, e := range pr.Status.Catalog {
			if e.Name != m.CatalogName || !e.Listed {
				continue
			}
			if apimeta.IsStatusConditionTrue(pr.Status.Conditions, v1alpha1.ConditionCredentialsRejected) {
				rejected = pr.Name
				continue
			}
			return metav1.ConditionTrue, v1alpha1.ReasonCatalogEntryListed, fmt.Sprintf("Provider %s lists %s", pr.Name, m.CatalogName), nil
		}
	}
	if rejected != "" {
		return metav1.ConditionFalse, v1alpha1.ReasonCredentialsRejected, fmt.Sprintf("Provider %s lists %s, but its key is rejected", rejected, m.CatalogName), nil
	}
	return metav1.ConditionFalse, v1alpha1.ReasonCatalogEntryUnlisted, fmt.Sprintf("no allowed managed Provider on platform %s lists %s now", m.Platform, m.CatalogName), nil
}

// refusedLimitText names the submit limit that a refusal of the Allocation's submission stands for, or "" for none the
// profile models. Where the partition sets qosByGpus the Allocation runs under the QOS its own GPU count chooses, so the
// limit is that QOS's own when it has one; the host-dialed ceiling is the controller's, never Slurm's, and is named only
// for a Provider without qosByGpus, as it always was (HBEP-4, QOS limits; HBEP-7, Events and conditions).
func refusedLimitText(pv *providerView, a *v1alpha1.Allocation) string {
	if b := a.Spec.ForProvider.Batch; b != nil {
		if rv, err := pv.forGPUs(b.GPUs); err == nil && rv.scope != nil {
			if rv.scope.submitLimit() != nil {
				return scopedLimitText(rv.scope)
			}
			if rv.limits.MaxSubmitPerUser != nil && rv.limits.From[v1alpha1.LimitMaxSubmitPerUser] != hostDialedLimitSource {
				return submitLimitText(rv)
			}
			return ""
		}
	}
	if pv.limits.MaxSubmitPerUser != nil {
		return submitLimitText(pv)
	}
	return ""
}
