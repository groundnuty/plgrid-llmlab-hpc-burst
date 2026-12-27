// Package deploymentspec holds what the lifecycle controller decides from a ModelDeployment's spec alone, so that a
// command can ask the same question the controller asks and get the same answer (HBEP-10, Operator checks; HBEP-11,
// Can anything still submit; #834): whether the deployment may provision at all (ShutsDown), and the serving spec its
// deployment ID is computed from (ServingSpec). It imports the API types and pkg/deploymentid and nothing of the
// controller, so cmd/hpcburst can use it without the controller's dependencies.
package deploymentspec

import (
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// Why a deployment provisions nothing (ShutsDown).
const (
	ReasonGone     = "gone"          // no ModelDeployment
	ReasonManaged  = "managed"       // a managed catalog entry: it submits no job (HBEP-5)
	ReasonDeleting = "being deleted" // a deletion timestamp
	ReasonHeld     = "held"          // spec.instances 0
	ReasonEnded    = "ended"         // past its spec.endTime, or its end recorded (status.ended)
)

// ShutsDown reports whether the lifecycle controller provisions nothing for md at now: no primary, extra, hedge member
// or successor, since canProvision gates on it (internal/lifecycle). A nil md is gone. The reason is one of the Reason
// constants, empty when it does not shut down. The order of the cases is the controller's: an End and a Scale to zero
// take effect in the pass that commits them. A recorded end (status.ended) shuts the deployment down whatever its
// spec.endTime and spec.instances say, and is reported before held, unless a named reopen is pending, which the
// controller acts on in its next pass (HBEP-7, The recorded end).
func ShutsDown(md *v1alpha1.ModelDeployment, now time.Time) (bool, string) {
	switch {
	case md == nil:
		return true, ReasonGone
	case md.Spec.Source.Managed != nil:
		return true, ReasonManaged
	case !md.DeletionTimestamp.IsZero():
		return true, ReasonDeleting
	case Ended(md):
		return true, ReasonEnded
	case WindowPassed(md, now):
		return true, ReasonEnded
	case md.Spec.Instances == 0:
		return true, ReasonHeld
	case md.Spec.EndTime != nil && !now.Before(md.Spec.EndTime.Time):
		return true, ReasonEnded
	}
	return false, ""
}

// ServingSpec is the deployment ID's serving spec (HBEP-3, Deployment ID) of a served source s, with the chat template's
// hash tmpl (pkg/deploymentid, ResolveChatTemplate and ChatTemplateSHA256): the checkpoint, the engine, the flags and
// the environment, in the spec's order. The lifecycle controller computes every deployment ID from it, and so does a
// command that recomputes one; nothing else builds this value.
func ServingSpec(s *v1alpha1.ServingSpec, tmpl string) deploymentid.ServingSpec {
	spec := deploymentid.ServingSpec{
		Checkpoint:         deploymentid.Checkpoint{Repository: s.Checkpoint.Repository, Revision: s.Checkpoint.Revision},
		Engine:             deploymentid.Engine{Name: s.Engine.Name, Version: s.Engine.Version, ImageDigest: s.Engine.ImageDigest},
		ChatTemplateSHA256: tmpl,
	}
	for _, f := range s.Flags {
		spec.Flags = append(spec.Flags, deploymentid.Flag{Name: f.Name, Value: f.Value})
	}
	for _, e := range s.Env {
		spec.Env = append(spec.Env, deploymentid.EnvVar{Name: e.Name, Value: e.Value})
	}
	return spec
}

// Ended reports whether md's end is recorded (status.ended) and no named reopen of it is pending (HBEP-7, The recorded
// end): the deployment then stays shut down whatever its spec says.
func Ended(md *v1alpha1.ModelDeployment) bool {
	return md != nil && md.Status.Ended != nil && !ReopenPending(md)
}

// ReopenPending reports whether md carries a named reopen of its recorded end that the controller has not yet acted on:
// the annotation's value is the record's time exactly, the record's reason is EndTime (a serving window's end is
// final), and it is not the end the last reopen cleared (HBEP-7, The recorded end).
func ReopenPending(md *v1alpha1.ModelDeployment) bool {
	if md == nil || md.Status.Ended == nil || md.Status.Ended.Reason != v1alpha1.EndRecordEndTime {
		return false
	}
	rec := md.Status.Ended.Time
	if strings.TrimSpace(md.Annotations[v1alpha1.AnnotationReopen]) != FormatRecordedEnd(rec.Time) {
		return false
	}
	return md.Status.LastReopen == nil || !md.Status.LastReopen.Time.Equal(rec.Time)
}

// FormatRecordedEnd is a recorded end's time as the reopen annotation names it: UTC, whole seconds, RFC 3339.
func FormatRecordedEnd(t time.Time) string { return t.UTC().Truncate(time.Second).Format(time.RFC3339) }

// WindowPassed reports whether md's one-off serving window has reached its effective end as its status shows it, the
// earliest of status.servingWindow.start + spec.servingWindow and status.servingWindow.latestEnd, before the controller
// has recorded the end (HBEP-7, The one-off serving window). An earlier spec.endTime is ShutsDown's own case.
func WindowPassed(md *v1alpha1.ModelDeployment, now time.Time) bool {
	if md == nil || md.Spec.ServingWindow == nil || md.Status.ServingWindow == nil {
		return false
	}
	s := md.Status.ServingWindow
	if s.LatestEnd != nil && !now.Before(s.LatestEnd.Time) && s.Start != nil {
		return true
	}
	if s.Start == nil {
		return false
	}
	d, err := md.Spec.ServingWindow.AsDuration()
	return err == nil && !now.Before(s.Start.Add(d))
}
