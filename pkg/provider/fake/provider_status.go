package fake

import (
	"context"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The fakes write as the Provider's controller does, under its field manager
// (docs/development.md, Single writer), so a client that records managed
// fields shows who wrote what.

// update writes obj's metadata and spec as the Provider's controller.
func update(ctx context.Context, cl client.Client, obj client.Object) error {
	return cl.Update(ctx, obj, client.FieldOwner(v1alpha1.FieldManagerProvider))
}

// updateStatus writes obj's status as the Provider's controller.
func updateStatus(ctx context.Context, cl client.Client, obj client.Object) error {
	return cl.Status().Update(ctx, obj, client.FieldOwner(v1alpha1.FieldManagerProvider))
}

// writeProviderStatus writes prov's status when it differs from old's. It sends
// the whole status, read from the store by the caller just before, so a
// condition the caller did not touch, such as DialHomeUnreachable, goes back as
// it was found.
func writeProviderStatus(ctx context.Context, cl client.Client, old, prov *v1alpha1.Provider) error {
	if apiequality.Semantic.DeepEqual(old.Status, prov.Status) {
		return nil
	}
	if err := updateStatus(ctx, cl, prov); err != nil {
		return fmt.Errorf("update Provider %s status: %w", prov.Name, err)
	}
	return nil
}

// syncProvider writes the Provider's status: the readiness fields
// (setReadiness). A pass that made no Batch read polls the platform first, so
// Ready always rests on a real read. The queue waits are not written here: each
// is written as its job is observed (recordQueueWait).
func (c *Controller) syncProvider(ctx context.Context, p *pass) error {
	if !p.read && c.Batch.Poll(ctx) != nil {
		p.readFailed = true
	}
	var prov v1alpha1.Provider
	if err := c.Client.Get(ctx, client.ObjectKey{Name: c.Provider}, &prov); err != nil {
		return fmt.Errorf("get Provider %s: %w", c.Provider, err)
	}
	old := prov.DeepCopy()
	prov.Status.ObservedGeneration = prov.Generation
	prov.Status.LastReconcileTime = mt(p.now)
	c.setReadiness(&prov, p)
	c.setContention(ctx, &prov, p)
	return writeProviderStatus(ctx, c.Client, old, &prov)
}

// setContention reads the pending queue, when the Provider has fairShare, its platform's privateData allows it and a
// read is due, and writes contention and ContentionUnknown as the real Provider's controller does (HBEP-4, Provider
// status; internal/providerctl/contention.go), through the same shared rules.
func (c *Controller) setContention(ctx context.Context, prov *v1alpha1.Provider, p *pass) {
	st := &prov.Status
	set := func(reason, msg string) {
		apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{Type: v1alpha1.ConditionContentionUnknown, Status: metav1.ConditionTrue,
			Reason: reason, Message: msg, ObservedGeneration: prov.Generation, LastTransitionTime: *mt(p.now)})
	}
	if prov.Spec.FairShare == nil {
		c.contLast, c.contErr, c.contOK = time.Time{}, nil, false
		apimeta.RemoveStatusCondition(&st.Conditions, v1alpha1.ConditionContentionUnknown)
		st.Contention = nil
		return
	}
	if reason, msg := provider.ContentionUnknowable(v1alpha1.PlatformProfileSpec{PrivateData: c.PrivateData}); reason != "" {
		c.contLast, c.contErr, c.contOK = time.Time{}, nil, false
		set(reason, msg)
		st.Contention = nil
		return
	}
	interval := c.ContentionInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if provider.ContentionReadDue(c.contLast, p.now, interval) {
		c.contLast = p.now
		w, err := c.Batch.ReadWaiting(ctx)
		c.contErr = err
		if err == nil {
			c.contOK, c.contWaiting, c.contAt = true, w, p.now
		}
	}
	if c.contErr != nil {
		set(v1alpha1.ReasonReadFailed, "the last pending-queue read failed: "+c.contErr.Error()+"; contention is unknown and the fair-share cap is not applied")
		return
	}
	if !c.contOK {
		return
	}
	apimeta.RemoveStatusCondition(&st.Conditions, v1alpha1.ConditionContentionUnknown)
	st.Contention, _ = provider.NextContention(st.Contention, c.contWaiting, c.contAt)
}

// setReadiness is HBEP-4's Operational readiness 1, the rule of docs/
// development.md, Provider readiness. A pass with no failed read sets
// lastSuccessfulStatusRead to now and Ready True (reason Polled). A pass with a
// failed read leaves lastSuccessfulStatusRead alone and sets Ready False
// (reason ReadsFailing) only when there is no successful read, or the last is
// older than the staleness bound; until then Ready keeps its value.
func (c *Controller) setReadiness(prov *v1alpha1.Provider, p *pass) {
	cond := metav1.Condition{Type: v1alpha1.ConditionProviderReady, ObservedGeneration: prov.Generation, LastTransitionTime: *mt(p.now)}
	if !p.readFailed {
		prov.Status.LastSuccessfulStatusRead = mt(p.now)
		cond.Status, cond.Reason = metav1.ConditionTrue, v1alpha1.ReasonPolled
		apimeta.SetStatusCondition(&prov.Status.Conditions, cond)
		return
	}
	last := prov.Status.LastSuccessfulStatusRead
	switch {
	case last == nil:
		cond.Message = "reads are failing: no successful read yet"
	case p.now.Sub(last.Time) > c.readyStaleness():
		// The message names the time of the last success, not its age, so it is
		// the same at every pass and a failing Provider is not rewritten for it.
		cond.Message = fmt.Sprintf("reads are failing: the last successful read was at %s", last.UTC().Format(time.RFC3339))
	default:
		return
	}
	cond.Status, cond.Reason = metav1.ConditionFalse, v1alpha1.ReasonReadsFailing
	apimeta.SetStatusCondition(&prov.Status.Conditions, cond)
}
