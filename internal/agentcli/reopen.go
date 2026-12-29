package agentcli

// hpcburst reopen <md> (beta; #834; HBEP-7, The recorded end, The named reopen; HBEP-10, The first commands): sets the
// annotation hpcburst.groundnuty.github.io/reopen to the deployment's recorded end, status.ended.time, exactly, with the
// resourceVersion it read as the precondition, so an edit made since fails the write. The controller then clears the
// record, writes status.lastReopen, raises Reopened, and the deployment follows its spec.
//
// Like end --now, it is for a caller who may edit the ModelDeployment directly. An agent identity, one made by hpcburst
// identity add, may edit only its purpose annotation (HBEP-10, The capacity guard), so its write is refused, and the
// command says so; the host's operator identity, the admin kubeconfig, can reopen.
//
// It refuses a deployment whose spec.endTime has passed, naming the fix: a reopen then records a new end in the same
// pass (HBEP-7, The named reopen). It never moves the end time itself: an --end-time flag would make an agent command
// move an end LATER, a lifetime extension; end --now is approval-free only because it's earlier-only.

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
)

// capacityGuardEditRefusal is the part of the capacity guard's refusal that reopen recognises it by: the validation that
// lets an agent edit only the purpose annotation answers "an agent may edit only the purpose annotation of a
// ModelDeployment: ..." (config/admission/capacity-guard.yaml). The guard's text and this one are kept together by
// TestReopenRecognisesTheCapacityGuardsOwnMessage, which reads the guard's YAML: reword the message there and that test
// fails until this text, and so the refusal reopen gives, follows it.
const capacityGuardEditRefusal = "only the purpose annotation"

// reopenView is reopen's JSON result (docs/agent-cli.md).
type reopenView struct {
	SchemaVersion   int    `json:"schemaVersion"`
	ModelDeployment string `json:"modelDeployment"`
	// Written is true when this run wrote the annotation.
	Written bool `json:"written"`
	// Reopen is the annotation's value, the recorded end's time, when it names one.
	Reopen string `json:"reopen,omitempty"`
	Why    string `json:"why"`
}

// cmdReopen is hpcburst reopen <md>.
func (rt *cli) cmdReopen(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs, o := newFlags("reopen", stderr, false)
	md, code, done := oneArg(fs, args, "ModelDeployment name")
	if done {
		return code
	}
	return rt.reopen(ctx, o, md, stdout, stderr)
}

func (rt *cli) reopen(ctx context.Context, o *options, name string, stdout, stderr io.Writer) int {
	cl, ns, code := rt.open(ctx, o, stderr)
	if code != exitOK {
		return code
	}
	var md v1alpha1.ModelDeployment
	if err := cl.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &md); err != nil {
		return failf(stderr, exitFail, "read ModelDeployment %s/%s: %v", ns, name, err)
	}
	now := rt.now().UTC()
	v := reopenView{SchemaVersion: schemaVersion, ModelDeployment: ns + "/" + name}
	// refused is the reason the deployment cannot be reopened as it is, with its fix: a refusal, on stderr with exit 1,
	// as every refusal of these commands is (docs/agent-cli.md).
	refused := ""
	rec := md.Status.Ended
	switch {
	case rec == nil:
		v.Why = "its end is not recorded: there is nothing to reopen, and nothing was written"
	case rec.Reason == v1alpha1.EndRecordServingWindow:
		refused = "its serving window ended at " + deploymentspec.FormatRecordedEnd(rec.Time.Time) +
			", which is final: no reopen clears it; to serve again, delete it and apply the same YAML (the same deployment ID, so its staging is reused), or create a new ModelDeployment"
	case md.Status.LastReopen != nil && md.Status.LastReopen.Time.Equal(rec.Time.Time):
		v.Why = "its recorded end at " + deploymentspec.FormatRecordedEnd(rec.Time.Time) + " was already reopened: nothing was written"
	case md.Spec.EndTime != nil && !md.Spec.EndTime.After(now):
		refused = "its spec.endTime " + md.Spec.EndTime.UTC().Format(time.RFC3339) +
			" has passed, so a reopen would record a new end at once: set spec.endTime later, or remove it, then run hpcburst reopen again; nothing was written"
	default:
		at := deploymentspec.FormatRecordedEnd(rec.Time.Time)
		v.Reopen = at
		if strings.TrimSpace(md.Annotations[v1alpha1.AnnotationReopen]) == at {
			v.Why = "the reopen annotation already names its recorded end at " + at + ": the controller reopens it at its next pass"
			break
		}
		next := md.DeepCopy()
		if next.Annotations == nil {
			next.Annotations = map[string]string{}
		}
		next.Annotations[v1alpha1.AnnotationReopen] = at
		// The update carries the resourceVersion read above: an edit made since fails it, and nothing is written.
		if err := cl.c.Update(ctx, next); err != nil {
			switch {
			case apierrors.IsConflict(err):
				return failf(stderr, exitFail, "ModelDeployment %s/%s changed since it was read, so nothing was written; run the command again", ns, name)
			case strings.Contains(err.Error(), capacityGuardEditRefusal):
				return failf(stderr, exitFail, "ModelDeployment %s/%s: the write was refused: reopening needs the host's operator identity, since the capacity guard lets an agent identity (one made by hpcburst identity add) edit only a ModelDeployment's purpose annotation; run it with the host's admin kubeconfig: %v", ns, name, err)
			}
			return failf(stderr, exitFail, "set the reopen annotation of ModelDeployment %s/%s: %v", ns, name, err)
		}
		v.Written = true
		v.Why = "the reopen annotation names its recorded end at " + at +
			": the controller clears the record at its next pass, raises Reopened and writes status.lastReopen, and the deployment follows its spec"
	}
	if refused != "" {
		return failf(stderr, exitFail, "ModelDeployment %s: %s", v.ModelDeployment, refused)
	}
	if o.asJSON {
		return emitCode(stderr, emitJSON(stdout, v))
	}
	fmt.Fprintf(stdout, "ModelDeployment %s: %s\n", v.ModelDeployment, v.Why)
	return exitOK
}
