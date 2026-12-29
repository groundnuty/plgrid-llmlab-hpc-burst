package launcher

// The build a start runs, judged by content (HBEP-11, Single-user host, the launcher; amended 2026-12-29, a
// build-only upgrade): every successful up and upgrade keeps the digests of what it ran in last-up.json, so the next
// upgrade can tell a new build of the framework from the same one, and the next up can warn that it starts a new
// build with no backup. A path says nothing here: a new build is put in place at the paths the host runs (upgrade
// never resolves the controller or the front again), and two builds at different paths can be byte-identical.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// BuildDigests are the sha256 digests of the build a start ran: the hpcburst binary that ran it, which the
// supervisor runs too (supervisorArgv), the controller and front binaries it ran (empty when none ran), and every
// agent, frpc and Envoy build in the host's agent-builds directory, by file name. Any digest that differs is a build
// change.
type BuildDigests struct {
	Hpcburst    string            `json:"hpcburst"`
	Controller  string            `json:"controller,omitempty"`
	Front       string            `json:"front,omitempty"`
	AgentBuilds map[string]string `json:"agent_builds"`
}

// selfExecutable is the hpcburst binary whose digest a start keeps: the running executable, the one the supervisor
// runs. Tests replace it, to stand for a new build of hpcburst.
var selfExecutable = os.Executable

// currentBuild reads the digests of the build a start runs: hpcburst itself, the controller and front binaries
// (empty for none), and the agent builds of the state directory, of which a missing directory has none.
func currentBuild(l layout, ctrlBin, frontBin string) (*BuildDigests, error) {
	self, err := selfExecutable()
	if err != nil {
		return nil, fmt.Errorf("find the hpcburst executable: %w", err)
	}
	b := &BuildDigests{}
	if b.Hpcburst, err = sha256Of(self); err != nil {
		return nil, fmt.Errorf("hpcburst: %w", err)
	}
	if ctrlBin != "" {
		if b.Controller, err = sha256Of(ctrlBin); err != nil {
			return nil, fmt.Errorf("%s: %w", ControllerBinName, err)
		}
	}
	if frontBin != "" {
		if b.Front, err = sha256Of(frontBin); err != nil {
			return nil, fmt.Errorf("%s: %w", FrontBinName, err)
		}
	}
	// A missing directory has no builds; a build that can't be read, a dangling link among them, is an error.
	if _, err := os.Stat(l.agentBuildsDir()); errors.Is(err, os.ErrNotExist) {
		b.AgentBuilds = map[string]string{}
		return b, nil
	}
	if b.AgentBuilds, err = agentBuildDigests(l.agentBuildsDir()); err != nil {
		return nil, err
	}
	return b, nil
}

// currentBuildOf is currentBuild for the binaries a record runs.
func currentBuildOf(l layout, st *State) (*BuildDigests, error) {
	ctrl, front := "", ""
	if st.Controllers != nil {
		ctrl = st.Controllers.Binary
	}
	if st.FrontRun != nil {
		front = st.FrontRun.Binary
	}
	return currentBuild(l, ctrl, front)
}

// buildKind is the kind of an agent-builds entry, by its name as the staging directory lays them out: "agent",
// "frpc" or "envoy", and "" for a file that is no build.
func buildKind(name string) string {
	switch {
	case strings.HasPrefix(name, "hb-agent-"):
		return "agent"
	case strings.HasPrefix(name, "frpc-"):
		return "frpc"
	case strings.HasPrefix(name, "envoy-"):
		return "envoy"
	}
	return ""
}

// agentBuildDigests hashes the builds in an agent-builds directory by file name, a symbolic link followed as the
// controllers follow it when they stage the build. A missing directory is an error wrapping os.ErrNotExist.
func agentBuildDigests(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("the agent-builds directory: %w", err)
	}
	out := map[string]string{}
	for _, e := range entries {
		if buildKind(e.Name()) == "" {
			continue
		}
		p := filepath.Join(dir, e.Name())
		fi, err := os.Stat(p)
		if err != nil {
			return nil, fmt.Errorf("build %s: %w", e.Name(), err)
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		sum, err := sha256Of(p)
		if err != nil {
			return nil, fmt.Errorf("build %s: %w", e.Name(), err)
		}
		out[e.Name()] = sum
	}
	return out, nil
}

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// check refuses digests that are not sha256 hex, no hpcburst digest, and an agent build name that is no build's.
func (b BuildDigests) check() error {
	for name, d := range map[string]string{"hpcburst": b.Hpcburst, "controller": b.Controller, "front": b.Front} {
		if (d != "" || name == "hpcburst") && !sha256Hex.MatchString(d) {
			return fmt.Errorf("builds.%s %q is not a sha256 digest", name, d)
		}
	}
	for name, d := range b.AgentBuilds {
		if buildKind(name) == "" || filepath.Base(name) != name {
			return fmt.Errorf("builds.agent_builds names %q, which is no agent, frpc or Envoy build", name)
		}
		if !sha256Hex.MatchString(d) {
			return fmt.Errorf("builds.agent_builds[%s] %q is not a sha256 digest", name, d)
		}
	}
	return nil
}

// buildDiff names what differs between two builds: hpcburst, the controller or the front binary, and each agent
// build by name, with "(new)" or "(gone)" for one only the current or only the recorded build has. Empty when the
// builds are the same.
func buildDiff(was, now *BuildDigests) []string {
	var d []string
	for _, c := range []struct{ name, was, now string }{
		{"hpcburst", was.Hpcburst, now.Hpcburst},
		{ControllerBinName, was.Controller, now.Controller},
		{FrontBinName, was.Front, now.Front},
	} {
		if c.was != c.now {
			d = append(d, c.name)
		}
	}
	var names []string
	for n := range was.AgentBuilds {
		names = append(names, n)
	}
	for n := range now.AgentBuilds {
		if _, ok := was.AgentBuilds[n]; !ok {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	for _, n := range names {
		w, inWas := was.AgentBuilds[n]
		c, inNow := now.AgentBuilds[n]
		switch {
		case !inWas:
			d = append(d, n+" (new)")
		case !inNow:
			d = append(d, n+" (gone)")
		case w != c:
			d = append(d, n)
		}
	}
	return d
}

// buildChange is how the current build differs from the one the last successful start kept, given readLastUp's
// result: nil when it is the same. A record that can't be read, one with no digests (schema 1, written before they
// were kept, or a start whose digests could not be read) and no record at all count as a change, each with its
// reason, since nothing then says that the build is the same.
func buildChange(prev *LastUp, readErr error, now *BuildDigests) []string {
	switch {
	case errors.Is(readErr, ErrNoLastUp):
		return []string{"no " + LastUpFileName + " records the build the host runs"}
	case readErr != nil:
		return []string{fmt.Sprintf("the build of the last start can't be read (%v)", readErr)}
	case prev.Builds == nil:
		return []string{fmt.Sprintf("%s (schema %d) records no build digests", LastUpFileName, prev.Schema)}
	}
	return buildDiff(prev.Builds, now)
}
