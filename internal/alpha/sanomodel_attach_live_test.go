package alpha

// The live test of the attach-mode row (sanomodel_attach.go, over internal/modelcheck's attach.go): the model checks of the rows, run against a deployment a persistent service stack already
// serves, reading its API and sending its requests through its front, and creating, changing or deleting nothing of it. hack/live-checks.sh runs it as the
// local row SanoModelAttachName (no estimate, no --yes, no cluster, no job, no run lock), with the settings it reads from the private settings file passed as
// the variables below; a run any other way is a skip, and the script counts a skip as a failure.
//
// Nothing in this file orders a step or judges: RunModelAttach and SaveModelAttach do, over the same checks as the rows' (internal/modelcheck's). The dry tests of
// the attach world build it from an AttachConfig and never read the environment, so they are no live test.

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

// attachGate is the variable that asks for the row, as hack/live-checks.sh's table names it: the row's name, which the test refuses another of.
const attachGate = "HPCBURST_ATTACH_ROW"

// attachEnv is one variable of the row: a setting the script reads from the private settings file and passes as an environment variable. A variable that
// the script did not give is a failure that names it, never a value.
func attachEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("the script gave no %s", name)
	}
	return v
}

// attachFile reads a private file the script named: the front's client key or the service's kubeconfig. A failure names the variable and never the path.
func attachFile(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(attachEnv(t, name))
	if err != nil {
		t.Fatalf("the file %s names could not be read", name)
	}
	return b
}

// TestAlphaSanoModelAttach is issue #735's attach-mode row: the 8 checks of the model rows against a live service deployment, read-only. It fails on a
// failed check, on a deployment with no ready Instance or with more than one, and on a setting it cannot use; it is never NOT RUN, since it has no queue.
//
//livecheck:alpha-sano-model-attach
func TestAlphaSanoModelAttach(t *testing.T) {
	if os.Getenv(attachGate) == "" {
		t.Skip("needs a live service deployment to attach to (this test needs a real service)")
	}
	if got := os.Getenv(attachGate); got != SanoModelAttachName {
		t.Fatalf("the gate %s names a row that is not this test's", attachGate)
	}
	var images bool
	switch attachEnv(t, "HPCBURST_ATTACH_IMAGE_CHECK") {
	case "1":
		images = true
	case "0":
	default:
		t.Fatal("HPCBURST_ATTACH_IMAGE_CHECK is neither 1 nor 0")
	}
	cfg := modelcheck.AttachConfig{
		Front:      attachEnv(t, "HPCBURST_ATTACH_FRONT"),
		Key:        strings.TrimSpace(string(attachFile(t, "HPCBURST_ATTACH_KEY_FILE"))),
		Kubeconfig: attachFile(t, "HPCBURST_ATTACH_KUBECONFIG"),
		Deployment: attachEnv(t, "HPCBURST_ATTACH_DEPLOYMENT"),
		// Optional: the Hub token of a gated checkpoint, for the recompute of the deployment ID; a path, never printed. Unset reads the Hub anonymously.
		HubTokenFile: os.Getenv("HPCBURST_ATTACH_HUB_TOKEN_FILE"),
		Logf:         t.Logf,
	}
	ids := modelcheck.AttachIDs{
		ServiceCommit: attachEnv(t, "HPCBURST_ATTACH_SERVICE_COMMIT"),
		CheckCommit:   attachEnv(t, "HPCBURST_ATTACH_CHECK_COMMIT"),
		CheckDirty:    os.Getenv("HPCBURST_ATTACH_CHECK_DIRTY") == "1",
	}
	rec, err := NewRecorder(attachEnv(t, "HPCBURST_ATTACH_OUT"))
	if err != nil {
		t.Fatalf("the record directory: %v", err)
	}
	w, err := modelcheck.NewAttach(cfg)
	if err != nil {
		t.Fatalf("the attach-mode world could not be made: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), modelcheck.AttachWorstCase)
	defer cancel()
	row := SanoModelAttachRow(images)
	o, err := RunModelAttach(ctx, w, modelcheck.Settings{Images: images, Logf: t.Logf}, ids)
	if err != nil {
		t.Fatalf("%s did not finish: %v", row.Name, err)
	}
	failures, err := SaveModelAttach(rec, row, o)
	if err != nil {
		t.Fatalf("%s: %v", row.Name, err)
	}
	if len(failures) > 0 {
		t.Fatalf("%s failed: %s", row.Name, Summary(failures))
	}
	t.Logf("%s passed; the text to post is in %s", row.Name, PostsFile)
}
