package launcher

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

// CurrentBuilds are the builds this host's controllers stage now (HBEP-11, What is staged: "the builds the given
// stacks' controllers stage now"): the sha256 of every agent, frpc and Envoy build in the host's agent-builds
// directory, keyed "agent/<hex>", "frpc/<hex>" and "envoy/<hex>", the staging directory's own layout. It reads what
// is there, not a pin table, so a stack started by another release is judged by its own builds. An error is a
// stack whose current builds aren't known: the staging inventory then counts every build as in use.
func CurrentBuilds(stateDir string) (map[string]bool, error) {
	l, err := newLayout(stateDir)
	if err != nil {
		return nil, err
	}
	st, err := l.loadState()
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, errors.New("no launcher record: no host runs from this state directory")
	}
	return currentBuildsIn(l.host(st.Ports).AgentBuildsDir())
}

// currentBuildsIn hashes the builds in an agent-builds directory, a symbolic link followed as the controllers follow
// it when they stage the build.
func currentBuildsIn(dir string) (map[string]bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("the agent-builds directory: %w", err)
	}
	out := map[string]bool{}
	for _, e := range entries {
		kind := ""
		switch name := e.Name(); {
		case strings.HasPrefix(name, "hb-agent-"):
			kind = "agent"
		case strings.HasPrefix(name, "frpc-"):
			kind = "frpc"
		case strings.HasPrefix(name, "envoy-"):
			kind = "envoy"
		default:
			continue
		}
		fi, err := os.Stat(dir + "/" + e.Name())
		if err != nil {
			return nil, fmt.Errorf("build %s: %w", e.Name(), err)
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		sum, err := sha256Of(dir + "/" + e.Name())
		if err != nil {
			return nil, fmt.Errorf("build %s: %w", e.Name(), err)
		}
		out[kind+"/"+sum] = true
	}
	return out, nil
}
