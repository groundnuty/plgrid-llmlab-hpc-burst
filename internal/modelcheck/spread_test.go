package modelcheck

// The command's run of more than one ready Instance (attach_spread.go, spread.go) at the package's level: what the command's tests (internal/agentcli's
// check_spread_test.go) do not reach from outside, the reads of the checkpoint's template files.

import (
	"context"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// countingTemplates is a TemplateReader that counts the reads it is asked for and hands them to the real one.
type countingTemplates struct {
	inner TemplateReader
	mu    sync.Mutex
	n     int
}

func (c *countingTemplates) TemplateSources(ctx context.Context, cp v1alpha1.CheckpointSpec) (deploymentid.TemplateSources, error) {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return c.inner.TemplateSources(ctx, cp)
}

// A run of two or three ready Instances, whose deployment's spec has no template of its own, reads the checkpoint's template files ONCE, and recomputes every Instance's
// ID with that hash and its own record (each recomputes equal: the run passes and judges them all).
func TestTheTemplateIsReadOncePerRunWhateverTheInstances(t *testing.T) {
	for _, n := range []int{2, 3} {
		md := modelchecktest.Deployment()
		md.Spec.Source.Served.ChatTemplate = nil
		var ins []*v1alpha1.Instance
		var backends []modelchecktest.Backend
		for i, name := range []string{"example-deployment-aaaaa", "example-deployment-bbbbb", "example-deployment-ccccc"}[:n] {
			uid := "00000000-0000-4000-8000-00000000001" + string(rune('0'+i))
			ins = append(ins, modelchecktest.Stale.Instance(name, types.UID(uid), v1alpha1.InstanceReady))
			backends = append(backends, modelchecktest.Backend{Name: name, UID: uid})
		}
		rig := modelchecktest.NewRig(t, modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: md, Instances: ins})
		rig.Front.Backends = backends
		hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision,
			map[string]string{"config.json": "{}", "model.safetensors": "w", "chat_template.jinja": modelchecktest.StaleTemplate})
		tr := &countingTemplates{inner: HubTemplates{BaseURL: hub.URL}}
		rep, err := Inspect(context.Background(), Inspection{Reader: rig.Reader, Namespace: modelchecktest.Namespace, Name: modelchecktest.DeploymentName,
			Front: rig.FrontURL, Key: modelchecktest.Key, Templates: tr, Logf: t.Logf})
		if err != nil || rep.Verdict != VerdictPass || len(rep.Instances) != n {
			t.Fatalf("%d Instances: err %v, verdict %s, %d judged, reasons %q", n, err, rep.Verdict, len(rep.Instances), rep.Reasons)
		}
		if tr.n != 1 {
			t.Errorf("%d Instances: the template files were read %d times, want once", n, tr.n)
		}
	}
}
