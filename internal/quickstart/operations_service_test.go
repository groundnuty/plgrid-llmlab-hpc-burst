package quickstart

import (
	"regexp"
	"strings"
	"testing"
)

// stepLine is a top-level numbered item of the guide: a number at the line's start, a dot and a space.
var stepLine = regexp.MustCompile(`^[0-9]+\. `)

// serviceSection is the guide's "A service stack, end to end (beta)": from its heading to the next
// heading of its level.
func serviceSection(t *testing.T) string {
	t.Helper()
	g := readRepoFile(t, opsGuide)
	const head = "\n## A service stack, end to end (beta)\n"
	i := strings.Index(g, head)
	if i < 0 {
		t.Fatalf("%s has no section %q", opsGuide, strings.TrimSpace(head))
	}
	rest := g[i+len(head):]
	if j := strings.Index(rest, "\n## "); j >= 0 {
		rest = rest[:j]
	}
	return rest
}

// inOrder says whether each of steps occurs in text, each after the one before it, and names the first
// that is missing or out of order.
func inOrder(text string, steps []string) (bool, string) {
	at := 0
	for _, s := range steps {
		i := strings.Index(text[at:], s)
		if i < 0 {
			return false, s
		}
		at += i + len(s)
	}
	return true, ""
}

// The service stack's path takes the host down in the ruled order (#834): its deployments end and go, then
// can-submit says SAFE, then no Allocation exists (SAFE allows an ended one that still holds its directory
// at the cluster), then the staging directory is pruned for every stack on the login with the human's go,
// and only then the host stops, with down's warning of pending deletions answered by up --resume. Each
// arrow is one of #903's lessons: a host stopped before its Allocations are gone leaves their files and
// credentials at the provider.
func TestTheServiceStackTearsDownInOrder(t *testing.T) {
	sec := serviceSection(t)
	i := strings.Index(sec, "**Take it down, in this order:**")
	if i < 0 {
		t.Fatal("the service stack's path has no teardown step")
	}
	down := sec[i:]
	if ok, at := inOrder(down, []string{
		"`hpcburst end <name> --now`",
		"delete the ModelDeployment",
		"`hpcburst can-submit` until it exits 0, SAFE",
		"Wait until `hbk get allocations` lists none",
		"`hpcburst staging prune`",
		"`--confirm`",
		"`hpcburst down`",
		"`hpcburst up --resume --state-dir", // the unit is disabled: the host starts, and stops, by hand
	}); !ok {
		t.Errorf("the teardown is out of the ruled order, or lacks a step: %q", at)
	}
	for _, must := range []string{
		"giving `--state-dir` once for every stack on that login", // an item another stack uses is in use only if that stack is named
		"with the same `--state-dir` flags and your human's go",   // --confirm deletes files on shared storage
		"UNKNOWN, exit 3, is never SAFE",
		"leaves their files at the cluster",
		"a unit left enabled starts the host again at the next boot", // disable alone does not stop it; down alone leaves it enabled
	} {
		if !strings.Contains(down, must) {
			t.Errorf("the teardown does not say %q", must)
		}
	}
}

// The host gets its first client key, then starts by hand once, with every option, before its unit takes it
// over: the unit only resumes (hpcburst up --resume reads the options the first up kept), and refuses while
// the hand-started host runs, so that host stops first. The dial-home route is tested with the first
// Instance, since nothing shows it before one has tried. Every numbered step links the section that holds
// its detail.
func TestTheServiceStackStartsByHandBeforeItsUnit(t *testing.T) {
	sec := serviceSection(t)
	if ok, at := inOrder(sec, []string{
		"**Plan its ports.**",
		"**Give it its client keys.**", // the front starts only with a keys file its loader accepts
		"**Start it by hand, once, with every option.**",
		"`$STATE/last-up.json`",
		"**Hand it to its unit.**",
		"(#starting-at-boot-beta)",
		"stop the hand-started host with `hpcburst down` first", // up --resume refuses while a host runs
		"**Serve its first model.**",
		"**Test the dial-home route**", // with the first Instance: there is no Provider to look at before it
		"**Check that it serves.**",
	}); !ok {
		t.Errorf("the service stack's first steps are out of order, or one is missing: %q", at)
	}
	// A step is a top-level numbered item with everything indented under it.
	var steps []string
	for _, line := range strings.Split(sec, "\n") {
		switch {
		case stepLine.MatchString(line):
			steps = append(steps, line)
		case len(steps) > 0 && strings.HasPrefix(line, " "):
			steps[len(steps)-1] += "\n" + line
		}
	}
	if len(steps) != 10 {
		t.Errorf("the service stack's path has %d steps, want 10", len(steps))
	}
	for _, st := range steps {
		if !strings.Contains(st, "](") {
			first, _, _ := strings.Cut(st, "\n")
			t.Errorf("step %q links no section", first[:min(len(first), 60)])
		}
	}
}
