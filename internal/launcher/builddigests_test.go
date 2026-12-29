package launcher

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// buildFixture is a host's build on disk: an hpcburst, a controller and a front binary, and an agent and a frpc
// build in the state directory's agent-builds directory, each with bytes of its own. selfExecutable stands for the
// fixture's hpcburst for the test, so no test of a build change depends on the test binary.
type buildFixture struct {
	l                    layout
	hpcburst, ctl, front string
	agent, frpc          string
}

func newBuildFixture(t *testing.T) *buildFixture {
	t.Helper()
	l := storeLayout(t)
	bins := t.TempDir()
	f := &buildFixture{l: l, hpcburst: filepath.Join(bins, "hpcburst"), ctl: filepath.Join(bins, ControllerBinName), front: filepath.Join(bins, FrontBinName),
		agent: filepath.Join(l.agentBuildsDir(), "hb-agent-x86_64"), frpc: filepath.Join(l.agentBuildsDir(), "frpc-x86_64")}
	if err := os.MkdirAll(l.agentBuildsDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	for p, c := range map[string]string{f.hpcburst: "hpcburst build 1", f.ctl: "controller build 1", f.front: "front build 1", f.agent: "agent build 1", f.frpc: "frpc build 1"} {
		writeBuildFile(t, p, c)
	}
	old := selfExecutable
	selfExecutable = func() (string, error) { return f.hpcburst, nil }
	t.Cleanup(func() { selfExecutable = old })
	return f
}

// writeBuildFile writes content to path, mode 755. Over an existing file it writes in place, into the same inode,
// as cp onto a build (docs/quickstart.md's install from the release archive) and os.WriteFile (the rehearsal's
// harness) do.
func writeBuildFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

// replaceByRename puts new bytes at path as hack/build-agents.sh and the fetch scripts do: written beside it, then
// renamed over it (mv -fT), so the path names a new inode.
func replaceByRename(t *testing.T, path, content string) {
	t.Helper()
	next := path + ".next"
	writeBuildFile(t, next, content)
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
}

// fileDigest is the test's own sha256 of a file, not the launcher's.
func fileDigest(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// recorded is the fixture's build as the test reads it, as last-up.json keeps it.
func (f *buildFixture) recorded(t *testing.T) *BuildDigests {
	t.Helper()
	return &BuildDigests{Hpcburst: fileDigest(t, f.hpcburst), Controller: fileDigest(t, f.ctl), Front: fileDigest(t, f.front),
		AgentBuilds: map[string]string{"hb-agent-x86_64": fileDigest(t, f.agent), "frpc-x86_64": fileDigest(t, f.frpc)}}
}

// writeLastUp writes last-up.json as JSON of the test's own, as a successful start of this build would have left
// it: the given schema, and builds when they are given.
func (f *buildFixture) writeLastUp(t *testing.T, schema int, builds *BuildDigests) {
	t.Helper()
	m := map[string]any{"schema": schema, "written_by": "up", "written_at": time.Now().UTC(), "bin_dir": "/opt/hb/bins", "port_base": 29870,
		"front": map[string]any{}, "controller_bin": f.ctl, "front_config": "/etc/hb/front.json", "front_bin": f.front}
	if builds != nil {
		m["builds"] = builds
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.l.lastUpFile(), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// state is the fixture's running host: k3s 1.35.9 with the controller and the front at the fixture's paths.
func (f *buildFixture) state(t *testing.T) *State {
	t.Helper()
	ports, err := PortsFromBase(29870)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := newRec("k3s", os.Getpid()) // a record loadState accepts; nothing ever signals it
	if err != nil {
		t.Fatal(err)
	}
	return &State{Schema: stateSchema, Version: "v1.35.9+k3s1", Ports: ports, Procs: []ProcRec{rec},
		Controllers: &ControllerConfig{Binary: f.ctl}, FrontRun: &FrontRunConfig{Binary: f.front, Config: "/etc/hb/front.json"}}
}

// change is buildChange for the fixture's host as it is now, against its last-up.json.
func (f *buildFixture) change(t *testing.T) []string {
	t.Helper()
	prev, err := f.l.readLastUp()
	now, nerr := currentBuildOf(f.l, f.state(t))
	if nerr != nil {
		t.Fatal(nerr)
	}
	return buildChange(prev, err, now)
}

// A build change is a change of content (HBEP-11, amended 2026-12-29): each binary and each agent build counts on
// its own, an agent build that appears or goes counts, and a file that is no build does not. A byte-identical build
// at another path is the same build: a path proves nothing (rehearsal.sh's second build is byte-identical to the
// first).
func TestBuildChangeIsAChangeOfContent(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(t *testing.T, f *buildFixture)
		want   []string
	}{
		{"the same build", func(*testing.T, *buildFixture) {}, nil},
		{"hpcburst", func(t *testing.T, f *buildFixture) { replaceByRename(t, f.hpcburst, "hpcburst build 2") }, []string{"hpcburst"}},
		{"the controller", func(t *testing.T, f *buildFixture) { replaceByRename(t, f.ctl, "controller build 2") }, []string{ControllerBinName}},
		{"the front", func(t *testing.T, f *buildFixture) { replaceByRename(t, f.front, "front build 2") }, []string{FrontBinName}},
		{"an agent build alone", func(t *testing.T, f *buildFixture) { replaceByRename(t, f.agent, "agent build 2") }, []string{"hb-agent-x86_64"}},
		{"a frpc build written in place", func(t *testing.T, f *buildFixture) { writeBuildFile(t, f.frpc, "frpc build 2") }, []string{"frpc-x86_64"}},
		{"a new Envoy build", func(t *testing.T, f *buildFixture) {
			writeBuildFile(t, filepath.Join(f.l.agentBuildsDir(), "envoy-x86_64"), "envoy build 1")
		}, []string{"envoy-x86_64 (new)"}},
		{"a build gone", func(t *testing.T, f *buildFixture) {
			if err := os.Remove(f.frpc); err != nil {
				t.Fatal(err)
			}
		}, []string{"frpc-x86_64 (gone)"}},
		{"a file that is no build", func(t *testing.T, f *buildFixture) {
			writeBuildFile(t, filepath.Join(f.l.agentBuildsDir(), "README"), "notes")
		}, nil},
		{"a byte-identical controller at another path", func(t *testing.T, f *buildFixture) {
			other := filepath.Join(t.TempDir(), ControllerBinName)
			writeBuildFile(t, other, "controller build 1")
			f.ctl = other
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBuildFixture(t)
			f.writeLastUp(t, lastUpSchema, f.recorded(t))
			c.change(t, f)
			if got := f.change(t); !slices.Equal(got, c.want) {
				t.Errorf("the change is %q, want %q", got, c.want)
			}
		})
	}
}

// A record that says nothing of the build counts as a changed build, with its reason: a schema-1 file (written
// before the digests were kept), a schema-2 file whose start could not read them, a file that can't be read, and
// no file at all. The build on disk is the one the record's options name, so only the missing digests can make
// the change.
func TestBuildChangeWithoutDigests(t *testing.T) {
	for _, c := range []struct {
		name  string
		write func(t *testing.T, f *buildFixture)
		want  string
	}{
		{"schema 1", func(t *testing.T, f *buildFixture) { f.writeLastUp(t, 1, nil) }, "(schema 1) records no build digests"},
		{"schema 2 without digests", func(t *testing.T, f *buildFixture) { f.writeLastUp(t, lastUpSchema, nil) }, "(schema 2) records no build digests"},
		{"a file that can't be read", func(t *testing.T, f *buildFixture) {
			if err := os.WriteFile(f.l.lastUpFile(), []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, "can't be read"},
		{"no file", func(*testing.T, *buildFixture) {}, "no " + LastUpFileName},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBuildFixture(t)
			c.write(t, f)
			got := f.change(t)
			if len(got) != 1 || !strings.Contains(got[0], c.want) {
				t.Errorf("the change is %q, want one reason with %q", got, c.want)
			}
		})
	}
}

// Every successful start keeps the digests of the build it ran, compared here with the test's own sha256 of each
// file, so that a launcher that kept wrong or no digests fails. A digest that can't be read keeps the options and
// no digests, with a warning, which the next upgrade then counts as a changed build.
func TestKeepLastUpKeepsTheBuildsDigests(t *testing.T) {
	f := newBuildFixture(t)
	if w := f.l.keepLastUp(f.state(t), "/opt/hb/bins", false, "up", nil); w != "" {
		t.Fatal(w)
	}
	lu, err := f.l.readLastUp()
	if err != nil {
		t.Fatal(err)
	}
	want := f.recorded(t)
	if lu.Schema != 2 || lu.Builds == nil || lu.Builds.Hpcburst != want.Hpcburst || lu.Builds.Controller != want.Controller ||
		lu.Builds.Front != want.Front || len(lu.Builds.AgentBuilds) != 2 ||
		lu.Builds.AgentBuilds["hb-agent-x86_64"] != want.AgentBuilds["hb-agent-x86_64"] || lu.Builds.AgentBuilds["frpc-x86_64"] != want.AgentBuilds["frpc-x86_64"] {
		t.Errorf("kept schema %d, builds %+v; want schema 2 and %+v", lu.Schema, lu.Builds, want)
	}
	if got := f.change(t); got != nil {
		t.Errorf("right after the start the build changed: %q", got)
	}

	g := newBuildFixture(t)
	if err := os.Remove(g.ctl); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	w := g.l.keepLastUp(g.state(t), "/opt/hb/bins", false, "up", &log)
	if !strings.Contains(w, "digests of this start's build were not kept") || !strings.Contains(log.String(), w) {
		t.Fatalf("an unreadable controller: warning %q, log %q", w, log.String())
	}
	if lu, err := g.l.readLastUp(); err != nil || lu.Builds != nil || lu.BinDir != "/opt/hb/bins" {
		t.Errorf("an unreadable controller: kept %+v, %v; want the options without digests", lu, err)
	}
}
