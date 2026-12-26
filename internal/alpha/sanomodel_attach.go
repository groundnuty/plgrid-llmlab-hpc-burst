package alpha

// The attach row (alpha-sano-model-attach, issue #735; the owner's direction of 16 Dec 2026) is a thin wrapper over internal/modelcheck: the checks, the requests,
// the sequencer and the read-only world that attaches to a deployment a persistent service stack already serves are modelcheck's, which the command
// `hpcburst check` also calls. All this file does is to give the run the observation of a row (ModelServeObs), so that the row's verdict and post, in sanomodel.go,
// judge and say it as they judge and say a row's own. It has no client, no HTTP and no process of its own, and nothing of it can write: the world that reads
// the service's API and sends the one kind of request is modelcheck's attach.go, which TestAttachFilesCannotWrite parses.

import (
	"context"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

// RunModelAttach is modelcheck.RunAttach over an attach-mode world, as a row's observation: the deployment's timing as the API held it, which the post does
// not judge, and the identity of the Instance as the API showed it. A commit that is not hex refuses the run before anything is read or sent.
func RunModelAttach(ctx context.Context, w modelcheck.AttachWorld, s modelcheck.Settings, ids modelcheck.AttachIDs) (ModelServeObs, error) {
	o, err := modelcheck.RunAttach(ctx, w, s, ids)
	if err != nil {
		return ModelServeObs{Obs: o}, err
	}
	mo := ModelServeObs{Obs: o, Identity: identityObsOf(o.Identity)}
	md := w.Deployment()
	if d, derr := DeploymentSpecOf(&md, nil); derr != nil {
		if s.Logf != nil {
			s.Logf("the deployment's timing could not be read: %v", derr)
		}
	} else {
		mo.Deployment = d
	}
	return mo, nil
}
