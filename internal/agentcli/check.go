package agentcli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

// cmdCheck is hpcburst check <md> --front URL --key-file FILE [-n NS] [--images] [--hub-token-file FILE] [--timeout DURATION] [--json] (HBEP-10, Operator checks;
// docs/agent-cli.md). It
// runs the model checks that the live model rows run (internal/modelcheck, the one code both call) against a deployment that is already served, and gives a verdict.
//
// It writes nothing. It acts as the caller, with the caller's own kubeconfig and one SelfSubjectReview (rt.open), and hands the API to modelcheck as a Reader and
// nothing wider: the world there holds it as a struct that has Get and List only. It reads the ModelDeployment, the Instances, two ControllerRevisions, and the Hub's
// template files when the spec has no template of its own; it sends one kind of request to the front, a POST to /v1/chat/completions. TestCheckFilesCannotWrite parses
// this file and fails on a write method, on the caller's client used for anything but that hand-over, and on an import that could make another request or start a process.
func (rt *cli) cmdCheck(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs, o := newFlags("check", stderr, false)
	front := fs.String("front", "", "the front's client URL: http or https, a host and a port, no path or credentials (required)")
	keyFile := fs.String("key-file", "", "a file of mode 600, owned by you, that holds the front's client key (required); the key is never printed")
	images := fs.Bool("images", false, "also run the image check: a red and a blue image, each answer its own colour")
	hubToken := fs.String("hub-token-file", "", "a file of mode 600 that holds the Hub token, for a gated checkpoint, read only when the spec has no chat template of its own")
	timeout := fs.Duration("timeout", modelcheck.CheckTimeout, "the run's deadline: past it the checks not yet made are unknown (exit 3), and a request in flight is cut")
	md, code, done := oneArg(fs, args, "ModelDeployment name")
	if done {
		return code
	}
	if *front == "" || *keyFile == "" {
		return failf(stderr, exitUsage, "check: --front and --key-file are required")
	}
	if *timeout <= 0 {
		return failf(stderr, exitUsage, "check: --timeout must be a positive duration")
	}
	// Every usage mistake is exit 2 before anything is read, whatever the API says: the name, the front, the key and the Hub token file.
	if err := modelcheck.CheckName(md); err != nil {
		return failf(stderr, exitUsage, "check: %v", err)
	}
	if err := modelcheck.CheckFront(*front); err != nil {
		return failf(stderr, exitUsage, "check: %v", err)
	}
	key, err := readKey(*keyFile)
	if err != nil {
		return failf(stderr, exitUsage, "check: %v", err)
	}
	if *hubToken != "" {
		if err := checkHubTokenFile(*hubToken); err != nil {
			return failf(stderr, exitUsage, "check: %v", err)
		}
	}
	// Connecting is rt.open's, with the exits this command gives it: exit 1 of the other commands means a check failed here. A SelfSubjectReview that failed is an API
	// read that failed, UNKNOWN (3); everything else (no kubeconfig, one that cannot be used, a controller's credential, which the other commands refuse with 1) is a
	// usage error (2).
	cl, err := rt.connectNoProgram(ctx, o.kubeconfig, stderr)
	if err != nil {
		var api apiReadError
		if errors.As(err, &api) {
			return failf(stderr, exitUnknown, "check: an API read failed: %v", err)
		}
		return failf(stderr, exitUsage, "check: %v", err)
	}
	ns := o.namespace
	if ns == "" {
		ns = cl.namespace
	}
	rep, err := modelcheck.Inspect(ctx, modelcheck.Inspection{
		Reader: cl.c, Namespace: ns, Name: md, Front: *front, Key: key, Images: *images, Timeout: *timeout,
		Templates: modelcheck.HubTemplates{BaseURL: rt.hubBase, TokenFile: *hubToken},
	})
	switch {
	case errors.Is(err, modelcheck.ErrManaged):
		return failf(stderr, exitUsage, "check: ModelDeployment %s/%s is a managed one (HBEP-5): it has no Instance to check", ns, md)
	case errors.Is(err, modelcheck.ErrUsage):
		return failf(stderr, exitUsage, "check: %s", strings.TrimPrefix(err.Error(), modelcheck.ErrUsage.Error()+": "))
	case err != nil:
		return failf(stderr, exitUnknown, "check: %v", err)
	}
	var werr error
	if o.asJSON {
		werr = emitJSON(stdout, map[string]any{"schemaVersion": 1, "check": rep})
	} else {
		werr = printCheck(stdout, rep)
	}
	if werr != nil {
		// The verdict did not reach the caller, so it is no verdict: UNKNOWN, never 1 (a check failed) and never 0.
		return failf(stderr, exitUnknown, "write the output: %v", werr)
	}
	switch rep.Verdict {
	case modelcheck.VerdictPass:
		return exitOK
	case modelcheck.VerdictFail:
		return exitFail
	}
	return exitUnknown
}

// printCheck is the text of a report: one line per check with its result and facts (a failed check's failures under it), then the verdict, and the deployment, the
// Instance, the ID and the engine it checked. A run that judged more than one Instance gives each Instance's lines in turn, with its verdict, before the checks over them
// all, and names every Instance it judged and every later one it heard from.
func printCheck(w io.Writer, rep modelcheck.Report) error {
	var b strings.Builder
	for _, in := range rep.Instances {
		fmt.Fprintf(&b, "instance %s (uid %s) on provider %s, deployment ID %s:\n", in.Name, in.UID, in.Provider, in.DeploymentID)
		printCheckLines(&b, in.Checks)
		fmt.Fprintf(&b, "  its verdict: %s\n", strings.ToUpper(string(in.Verdict)))
		for _, r := range in.Reasons {
			fmt.Fprintf(&b, "    %s\n", r)
		}
	}
	if len(rep.Instances) > 0 {
		fmt.Fprintf(&b, "over the %d Instances and the run:\n", len(rep.Instances))
	}
	printCheckLines(&b, rep.Checks)
	fmt.Fprintf(&b, "verdict: %s\n", strings.ToUpper(string(rep.Verdict)))
	for _, r := range rep.Reasons {
		fmt.Fprintf(&b, "  %s\n", r)
	}
	fmt.Fprintf(&b, "deployment: %s/%s", rep.Deployment.Namespace, rep.Deployment.Name)
	if rep.Deployment.Model != "" {
		fmt.Fprintf(&b, " (model %s)", rep.Deployment.Model)
	}
	b.WriteByte('\n')
	switch {
	case rep.Instance != nil:
		fmt.Fprintf(&b, "instance: %s (uid %s) on provider %s\n", rep.Instance.Name, rep.Instance.UID, rep.Instance.Provider)
	case len(rep.Instances) > 0:
		for _, in := range rep.Instances {
			fmt.Fprintf(&b, "instance: %s (uid %s) on provider %s\n", in.Name, in.UID, in.Provider)
		}
	default:
		b.WriteString("instance: none checked\n")
	}
	// The later Instances, with one Instance judged or more.
	for _, l := range rep.LaterInstances {
		fmt.Fprintf(&b, "later instance, listed and not judged: %s (uid %s)\n", l.Name, l.UID)
	}
	if rep.DeploymentID != "" && (rep.Instance != nil || len(rep.Instances) > 0) {
		fmt.Fprintf(&b, "deployment ID: %s\n", rep.DeploymentID)
	}
	if rep.Engine.Name != "" {
		fmt.Fprintf(&b, "engine: %s %s, image digest %s\n", rep.Engine.Name, rep.Engine.Version, rep.Engine.ImageDigest)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// printCheckLines are a list of checks, one line each with its result and facts, and a failed check's failures under it.
func printCheckLines(b *strings.Builder, cs []modelcheck.CheckResult) {
	for _, c := range cs {
		fmt.Fprintf(b, "%-13s %s", c.Result, c.Name)
		if c.Facts != "" {
			fmt.Fprintf(b, ": %s", c.Facts)
		}
		b.WriteByte('\n')
		for _, f := range c.Failures {
			fmt.Fprintf(b, "              - %s\n", f)
		}
	}
}
