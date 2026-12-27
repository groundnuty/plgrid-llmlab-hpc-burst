package agentcli

// hpcburst end <md> --now (beta; HBEP-7, The recorded end; HBEP-10, The first commands): an approval-free spec write,
// no Operation. It sets spec.endTime to now when it is unset or later than now and the deployment's end is not
// recorded, with the resourceVersion it read as the precondition, so an edit made since fails the write. It never moves
// the end later, and writes nothing on a deployment whose end is recorded or whose end time is already past. It is for a
// caller who may edit spec.endTime directly; an agent identity's earlier end is refused by the capacity guard, and the
// agent uses hpcburst end, the Operation.

import (
	"context"
	"fmt"
	"io"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// endNowView is end --now's JSON result (docs/agent-cli.md).
type endNowView struct {
	SchemaVersion   int        `json:"schemaVersion"`
	ModelDeployment string     `json:"modelDeployment"`
	Written         bool       `json:"written"`
	EndTime         *time.Time `json:"endTime,omitempty"`
	Why             string     `json:"why"`
}

func (rt *cli) endNow(ctx context.Context, o *options, name string, stdout, stderr io.Writer) int {
	cl, ns, code := rt.open(ctx, o, stderr)
	if code != exitOK {
		return code
	}
	var md v1alpha1.ModelDeployment
	if err := cl.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &md); err != nil {
		return failf(stderr, exitFail, "read ModelDeployment %s/%s: %v", ns, name, err)
	}
	now := rt.now().UTC().Truncate(time.Second)
	v := endNowView{SchemaVersion: schemaVersion, ModelDeployment: ns + "/" + name}
	switch {
	case deploymentspec.Ended(&md):
		v.Why = "its end was recorded at " + deploymentspec.FormatRecordedEnd(md.Status.Ended.Time.Time) + ": it has ended, and nothing was written"
	case md.Spec.EndTime != nil && !md.Spec.EndTime.After(now):
		t := md.Spec.EndTime.UTC()
		v.EndTime = &t
		v.Why = "its spec.endTime " + t.Format(time.RFC3339) + " has passed: nothing was written"
	default:
		next := md.DeepCopy()
		at := metav1.NewTime(now)
		next.Spec.EndTime = &at
		// The update carries the resourceVersion read above: an edit made since fails it, and nothing is written.
		if err := cl.c.Update(ctx, next); err != nil {
			if apierrors.IsConflict(err) {
				return failf(stderr, exitFail, "ModelDeployment %s/%s changed since it was read, so nothing was written; run the command again", ns, name)
			}
			return failf(stderr, exitFail, "set spec.endTime of ModelDeployment %s/%s: %v", ns, name, err)
		}
		v.Written, v.EndTime = true, &now
		v.Why = "spec.endTime set to " + now.Format(time.RFC3339) + ": the deployment shuts down"
	}
	if o.asJSON {
		return emitCode(stderr, emitJSON(stdout, v))
	}
	fmt.Fprintf(stdout, "ModelDeployment %s: %s\n", v.ModelDeployment, v.Why)
	return exitOK
}
