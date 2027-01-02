package lifecycle

import (
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A first start's staging on the ModelDeployment's Progressing message (HBEP-7, Events and conditions, Progressing;
// amended 2027-01-02, the science agent's ruling on the alpha.8 staging visibility proposal). While an Instance in
// starting or verifying has a fresh report from its registered agent instance whose staging is in progress,
// Progressing's Provisioning message names it, as it names a hedge with no winner: what the checkpoint's bytes say, and
// the time since its start instruction, or its latest restart. The note is decided by the presence of bytes alone (the
// science agent's ruling): it claims no step the report does not show, and neither reads nor copies the agent's
// message, which can name an image, and a failed one a path. The note adds no API write: the deployment's status is
// written at the end of every pass that completes (writeStatus), and the Instance is not written for it.

// maxStagingNotes is how many Instances' notes Progressing's message carries; the rest are counted.
const maxStagingNotes = 5

// noteStaging keeps, for writeStatus, the note of an Instance whose staging is in progress by its agent's report: a
// report of its registered agent instance (agent), received within health.agentTimeout, so a silent agent's last report
// and one received before the controller's own restart grace ran out show nothing.
func (p *pass) noteStaging(in *v1alpha1.Instance, av agentView, st settings) {
	ir := av.report
	if ir == nil || av.unreachable || ir.Staging == nil || ir.Staging.Phase != agentapi.StagingInProgress ||
		!p.now.Before(av.reportAt.Add(st.agentTimeout)) {
		return
	}
	start := deadlineStart(in)
	if start.IsZero() {
		return
	}
	origin := "the start instruction"
	if !start.Equal(in.Status.StartInstructionTime.Time) {
		origin = "the restart"
	}
	note := fmt.Sprintf("%s: staging: %s, %s since %s", in.Name, stagingStep(ir.Staging), max(0, p.now.Sub(start)).Round(time.Second), origin)
	if p.stagingNotes == nil {
		p.stagingNotes = map[types.UID]string{}
	}
	p.stagingNotes[in.UID] = note
}

// stagingStep says what an in-progress staging's bytes show, from their presence alone: the checkpoint's bytes, with the
// total only when the agent knows it (HBEP-7, The allocation agent: a total is never guessed), or that none has come yet,
// which is all an image build, a wait for the file list, a check of a staged image or an older agent's report shows.
// This is the one place the step is decided.
func stagingStep(s *agentapi.Staging) string {
	switch {
	case s.BytesTotal > 0:
		return fmt.Sprintf("checkpoint %s of %s downloaded", binaryBytes(s.BytesDone), binaryBytes(s.BytesTotal))
	case s.BytesDone > 0:
		return fmt.Sprintf("checkpoint %s downloaded, total not yet known", binaryBytes(s.BytesDone))
	}
	return "preparing the image or the file list, no checkpoint bytes yet"
}

// stagingClauses are the staging notes for Progressing's message, in the order of the pass's Instances: those still
// starting or verifying, at most maxStagingNotes, then how many more there are.
func (p *pass) stagingClauses() []string {
	var out []string
	n := 0
	for _, in := range p.insts {
		note, ok := p.stagingNotes[in.UID]
		if !ok || p.stale[in.UID] || (in.Status.Phase != v1alpha1.InstanceStarting && in.Status.Phase != v1alpha1.InstanceVerifying) {
			continue
		}
		if n++; n <= maxStagingNotes {
			out = append(out, note)
		}
	}
	if n > maxStagingNotes {
		out = append(out, fmt.Sprintf("%d more Instances staging", n-maxStagingNotes))
	}
	return out
}

// binaryBytes writes n in the largest binary unit it reaches, to one decimal: "512.0 MiB", "6.1 GiB"; under 1 KiB, in
// bytes: "0 B".
func binaryBytes(n int64) string {
	if n < 1<<10 {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	v, i := float64(n)/(1<<10), 0
	for v >= 1<<10 && i < len(units)-1 {
		v /= 1 << 10
		i++
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}
