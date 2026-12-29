package inventory

import (
	"context"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
)

// The front's routing record (beta, proposed; HBEP-10, Inventory; HBEP-5, Request path, The routing record; #834): for
// each Instance, whether the front routes to it, and for each deployment how many of its Instances are eligible, from
// the ConfigMap v1alpha1.FrontRoutingConfigMap the front writes, with the record's age. It is "not known", with the
// reason, when the record is absent, older than routingrecord.MaxAge, of another run than the one on the heartbeat Lease,
// when that Lease is stale, or when either could not be read; a refusal or a failed read is "not known" and never fails
// the inventory. An Instance the API lists and a current record does not is "not in the front's record".

// The reasons the record is not known (docs/agent-cli.md lists them). When several hold, the first of this order is
// given: a read that failed, an absent object, a record that cannot be read as one, a stale Lease, the front's clock
// ahead of the command's, another run, a record older than the Lease's renewal by 10 minutes, a record older than the
// command's clock by 10 minutes.
const (
	reasonRecordForbidden = "the caller may not read the front's routing record"
	reasonRecordAbsent    = "the front's routing record is absent"
	reasonLeaseForbidden  = "the caller may not read the front's heartbeat Lease"
	reasonLeaseAbsent     = "the front's heartbeat Lease is absent"
	reasonRecordEmpty     = "the front's routing record is empty: no front has written it since the launcher made it"
	reasonOtherRun        = "the front's routing record is of another run than the front that holds the heartbeat Lease"
	reasonNotInRecord     = "not in the front's record"
	reasonWrittenInFuture = "the record's write time is after the command's clock"
)

// frontLeaseDefaultDuration is the heartbeat Lease's duration when it names none: the front's 30 s (HBEP-8, Observers),
// as the lifecycle controller judges it.
const frontLeaseDefaultDuration = 30 * time.Second

// clockAheadBound is how far ahead of the command's clock the front's may be, by the Lease's renewTime or the record's
// write time, before the record is not known (HBEP-10, Inventory, amended 2026-12-29 for #899): within it, a record
// written after the command's clock is current, with its age not known.
const clockAheadBound = 30 * time.Second

// routing is the record as the inventory read it: known, with its entries, or not known, with the reason.
type routing struct {
	known   bool
	reason  string // when not known
	written time.Time
	age     Fact
	byUID   map[string]routingrecord.Entry // namespace + "/" + uid
	entries []routingrecord.Entry
}

// readRouting gets the record and the heartbeat Lease by name, once each, and judges whether the record is current at
// now. It never fails: what it cannot read is a reason.
func readRouting(ctx context.Context, c client.Reader, now time.Time) routing {
	var cm corev1.ConfigMap
	cmErr := c.Get(ctx, client.ObjectKey{Namespace: v1alpha1.ControllerNamespace, Name: v1alpha1.FrontRoutingConfigMap}, &cm)
	var lease coordinationv1.Lease
	leaseErr := c.Get(ctx, client.ObjectKey{Namespace: v1alpha1.ControllerNamespace, Name: v1alpha1.LeaseFront}, &lease)
	return judgeRouting(&cm, cmErr, &lease, leaseErr, now)
}

// judgeRouting is readRouting's judgement of what the two reads gave.
func judgeRouting(cm *corev1.ConfigMap, cmErr error, lease *coordinationv1.Lease, leaseErr error, now time.Time) routing {
	notKnown := func(reason string) routing { return routing{reason: reason} }
	switch {
	case apierrors.IsForbidden(cmErr):
		return notKnown(reasonRecordForbidden)
	case apierrors.IsNotFound(cmErr):
		return notKnown(reasonRecordAbsent)
	case cmErr != nil:
		return notKnown(fmt.Sprintf("the front's routing record could not be read (%v)", cmErr))
	case apierrors.IsForbidden(leaseErr):
		return notKnown(reasonLeaseForbidden)
	case apierrors.IsNotFound(leaseErr):
		return notKnown(reasonLeaseAbsent)
	case leaseErr != nil:
		return notKnown(fmt.Sprintf("the front's heartbeat Lease could not be read (%v)", leaseErr))
	}
	data, ok := cm.Data[routingrecord.DataKey]
	if !ok {
		return notKnown(reasonRecordEmpty)
	}
	rec, err := routingrecord.Decode(data)
	if err != nil {
		return notKnown(fmt.Sprintf("the front's routing record cannot be read (%v)", err))
	}
	// The Lease's staleness is the lifecycle controller's rule (HBEP-8, Observers): stale once renewTime is older than
	// leaseDurationSeconds; a Lease with no renewTime is stale.
	bound := frontLeaseDefaultDuration
	if d := lease.Spec.LeaseDurationSeconds; d != nil && *d > 0 {
		bound = time.Duration(*d) * time.Second
	}
	switch rt := lease.Spec.RenewTime; {
	case rt == nil:
		return notKnown("the front's heartbeat Lease is stale: it has no renewTime")
	case now.Sub(rt.Time) > bound:
		return notKnown(fmt.Sprintf("the front's heartbeat Lease is stale: last renewed at %s, longer ago than its duration of %s", rfc3339(rt.Time), bound))
	}
	// The front's clock more than clockAheadBound ahead of this one: no age can be judged against it.
	switch rt := lease.Spec.RenewTime.Time; {
	case rt.Sub(now) > clockAheadBound:
		return notKnown(fmt.Sprintf("the front's clock is ahead of this one: its heartbeat Lease was renewed at %s, more than %s after the command's clock %s", rfc3339(rt), clockAheadBound, rfc3339(now)))
	case rec.Written.Sub(now) > clockAheadBound:
		return notKnown(fmt.Sprintf("the front's clock is ahead of this one: its routing record was written at %s, more than %s after the command's clock %s", rfc3339(rec.Written), clockAheadBound, rfc3339(now)))
	}
	if run := lease.Annotations[v1alpha1.AnnotationFrontRun]; run == "" || run != rec.Run {
		return notKnown(reasonOtherRun)
	}
	// The record's age by the front's own clock: the Lease's renewTime and the record's write time are both the front's,
	// so a front whose clock is ahead of this one cannot pass an old record off as fresh.
	if rt := lease.Spec.RenewTime.Time; rt.Sub(rec.Written) > routingrecord.MaxAge {
		return notKnown(fmt.Sprintf("the front's routing record is older than %s by the front's own clock: written at %s, its heartbeat Lease renewed at %s", routingrecord.MaxAge, rfc3339(rec.Written), rfc3339(rt)))
	}
	age := now.Sub(rec.Written)
	if age > routingrecord.MaxAge {
		return notKnown(fmt.Sprintf("the front's routing record is older than %s: written at %s", routingrecord.MaxAge, rfc3339(rec.Written)))
	}
	r := routing{known: true, written: rec.Written, entries: rec.Instances, byUID: map[string]routingrecord.Entry{}}
	if age < 0 {
		r.age = Unknown(reasonWrittenInFuture)
	} else {
		r.age = Span(age.Truncate(time.Second))
	}
	for _, e := range rec.Instances {
		r.byUID[e.Namespace+"/"+e.UID] = e
	}
	return r
}

// row is the inventory's top-level fact of the record.
func (r routing) row() Fact {
	if !r.known {
		return Unknown(r.reason)
	}
	return RecordWritten(rfc3339(r.written), r.age)
}

// instance is an Instance's routability: its entry, matched by namespace and UID, never by name, so an Instance made
// again under the same name is not taken for the one the record holds.
func (r routing) instance(in *v1alpha1.Instance) Fact {
	if !r.known {
		return Unknown(r.reason)
	}
	e, ok := r.byUID[in.Namespace+"/"+string(in.UID)]
	if !ok {
		return Unknown(reasonNotInRecord)
	}
	return Routed(InstanceRouting{Member: e.Member, Eligible: e.Eligible, Paused: e.Paused, Reason: string(e.Reason)})
}

// eligible is how many Instances of the deployment the record holds eligible.
func (r routing) eligible(md *v1alpha1.ModelDeployment) Fact {
	if !r.known {
		return Unknown(r.reason)
	}
	n := int32(0)
	for _, e := range r.entries {
		if e.Namespace == md.Namespace && e.Deployment == md.Name && e.Eligible {
			n++
		}
	}
	return Count(n)
}
