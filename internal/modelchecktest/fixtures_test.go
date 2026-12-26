package modelchecktest

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// The goldens are computed by an independent implementation (the header of fixtures.go), and typed. The controller's own functions must give the same IDs for the
// same inputs: if they do not, a fixture or the code is wrong, and no test that stands on the fixtures can be trusted.
func TestTheGoldenIDsAreWhatTheControllersFunctionsGive(t *testing.T) {
	files := []deploymentid.File{{Path: "config.json", SHA256: "3333333333333333333333333333333333333333333333333333333333333333"},
		{Path: "model.safetensors", SHA256: "4444444444444444444444444444444444444444444444444444444444444444"}}
	accel := deploymentid.Accelerator{GPUModel: "A100", CPUArch: "x86_64"}
	for _, c := range []struct {
		name, template, want, canonical string
	}{
		{"the deployment's", Template, DeployID, CanonicalJSON},
		{"the earlier template's", StaleTemplate, StaleID, StaleCanonicalJSON},
	} {
		sum := sha256.Sum256([]byte(c.template))
		id, err := deploymentid.Compute(deploymentspec.ServingSpec(Deployment().Spec.Source.Served, hex.EncodeToString(sum[:])), accel, files)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if id.SHA256 != c.want {
			t.Errorf("%s ID is %s, the independent computation typed %s", c.name, id.SHA256, c.want)
		}
		if string(id.Canonical) != c.canonical {
			t.Errorf("%s canonical object is\n%s\nthe typed one is\n%s", c.name, id.Canonical, c.canonical)
		}
	}
	// The variants: the same family with other flags, each its own golden ID.
	own := Template
	sum := sha256.Sum256([]byte(own))
	for name, v := range map[string]Variant{"standard": Standard, "no tool flags": NoTool, "no max-model-len flag": NoLen} {
		md := v.Deployment()
		id, err := deploymentid.Compute(deploymentspec.ServingSpec(md.Spec.Source.Served, hex.EncodeToString(sum[:])), accel, files)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if id.SHA256 != v.ID || string(id.Canonical) != v.Canonical {
			t.Errorf("%s: the controller's functions give %s, the independent computation typed %s", name, id.SHA256, v.ID)
		}
	}
	if Display != DeployID[:12] || Pinned != Model+"@"+Provider+"/"+Display || IdentityID != "id-"+Display {
		t.Errorf("the display forms do not follow from the full ID")
	}
}
