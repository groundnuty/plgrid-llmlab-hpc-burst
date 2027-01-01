package launcher

// Tests of each agent build's source beside the running hpcburst's (agentsource.go). The agent builds are real Go
// programs compiled here for both architectures with the flags hack/build-agents.sh gives the go command, and one
// test runs the script itself; none is ever run, and the aarch64 one could not be. The running hpcburst's build
// information is written by hand (version.ReadBuildInfo), and so is every source the tests expect: nothing expected
// is read back from the code under test.

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/version"
)

// hostCommit is the commit the tests give the running hpcburst.
const hostCommit = "0123456789abcdef0123456789abcdef01234567"

// useHpcburstBuild makes the running hpcburst's build information, for the rest of the test, the main module at
// version (Go's placeholder "(devel)" for none) with the given VCS settings.
func useHpcburstBuild(t *testing.T, v string, vcs ...debug.BuildSetting) {
	t.Helper()
	saved := version.ReadBuildInfo
	t.Cleanup(func() { version.ReadBuildInfo = saved })
	version.ReadBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{GoVersion: "go1.26.0", Path: "github.com/groundnuty/plgrid-llmlab-hpc-burst/cmd/hpcburst",
			Main: debug.Module{Path: "github.com/groundnuty/plgrid-llmlab-hpc-burst", Version: v}, Settings: vcs}, true
	}
}

// releaseHpcburst is a release's hpcburst: its tag, its commit, a clean tree.
func releaseHpcburst(t *testing.T, tag string) {
	t.Helper()
	useHpcburstBuild(t, tag, debug.BuildSetting{Key: "vcs", Value: "git"}, debug.BuildSetting{Key: "vcs.revision", Value: hostCommit},
		debug.BuildSetting{Key: "vcs.time", Value: "2026-12-30T00:51:25Z"}, debug.BuildSetting{Key: "vcs.modified", Value: "false"})
}

var (
	agentLikeMu    sync.Mutex
	agentLikeBuilt = map[string][]byte{}
)

// agentLike is a Go program that holds main.version as cmd/hb-agent does (var version = "dev"), compiled for goarch
// with the flags hack/build-agents.sh gives the go command: CGO_ENABLED=0, -trimpath, -buildvcs=false, the default
// architecture levels, and, for a stamp, -ldflags "-X main.version=<stamp>" as the script's --version gives it. Each
// build is made once per test binary.
func agentLike(t *testing.T, goarch, stamp string) []byte {
	t.Helper()
	agentLikeMu.Lock()
	defer agentLikeMu.Unlock()
	key := goarch + " " + stamp
	if b, ok := agentLikeBuilt[key]; ok {
		return b
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Fatalf("the agent-like builds need the go command: %v", err)
	}
	src := t.TempDir()
	for name, body := range map[string]string{
		"go.mod":  "module example.com/agentlike\n\ngo 1.26\n",
		"main.go": "package main\n\n// version is set at build time, as cmd/hb-agent's is.\nvar version = \"dev\"\n\nfunc main() { println(\"agentlike\", version) }\n",
	} {
		if err := os.WriteFile(filepath.Join(src, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(t.TempDir(), "agentlike")
	args := []string{"build", "-trimpath", "-buildvcs=false"}
	if stamp != "" {
		args = append(args, "-ldflags", "-X main.version="+stamp)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", append(args, "-o", out, ".")...)
	cmd.Dir = src
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+goarch, "GOAMD64=v1", "GOARM64=v8.0", "GOFLAGS=", "GOWORK=off", "GOTOOLCHAIN=local")
	if o, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go %v for %s: %v\n%s", args, goarch, err, o)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	agentLikeBuilt[key] = b
	return b
}

// stampedBuilds is a directory of agent builds for both cpuArchs with the pinned frpc builds (testPin), the agent
// builds stamped x86 and arm; "" compiles one without -X.
func stampedBuilds(t *testing.T, x86, arm string) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		"hb-agent-x86_64": agentLike(t, "amd64", x86), "frpc-x86_64": frpcX86,
		"hb-agent-aarch64": agentLike(t, "arm64", arm), "frpc-aarch64": frpcArm,
	}
}

// The file says its source without being run, for either architecture: the version build-agents.sh's --version
// stamped, or, with no stamp, that it carries main.version "dev", which is no source. A file with no Go build
// information at all (the check's own test agents) is unknown too.
func TestAgentSourceIsReadFromTheFileForEitherArchitecture(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		file    string
		body    []byte
		want    string
		unknown bool
	}{
		{"amd64-stamped", agentLike(t, "amd64", "v0.1.0-alpha.3"), "v0.1.0-alpha.3", false},
		{"arm64-stamped", agentLike(t, "arm64", "v0.1.0-alpha.6.0.20261231120000-0123456789ab"), "v0.1.0-alpha.6.0.20261231120000-0123456789ab", false},
		{"amd64-dev", agentLike(t, "amd64", ""), `unknown (it carries main.version "dev": built by hack/build-agents.sh without --version)`, true},
		{"arm64-dev", agentLike(t, "arm64", ""), `unknown (it carries main.version "dev": built by hack/build-agents.sh without --version)`, true},
		{"not-go", fakeELF(machX86_64, " an example agent for x86_64\n"), "unknown (it carries no Go build information: ", true},
		// A placeholder stamped by hand is no source either, and "+dirty" is a modified tree.
		{"amd64-devel-stamp", agentLike(t, "amd64", "(devel)"), `unknown (it carries main.version "(devel)", which names no version)`, true},
		{"arm64-dirty-stamp", agentLike(t, "arm64", "v0.1.0-alpha.6+dirty"), "v0.1.0-alpha.6 (modified)", false},
	} {
		path := filepath.Join(dir, c.file)
		if err := os.WriteFile(path, c.body, 0o755); err != nil {
			t.Fatal(err)
		}
		got := agentSource(path)
		if got.known() == c.unknown || !strings.HasPrefix(got.String(), c.want) || (!c.unknown && got.String() != c.want) {
			t.Errorf("%s: source %q (known %v), want %q", c.file, got, got.known(), c.want)
		}
	}
}

// The comparison takes the strongest fact both sides carry and guesses nothing: the commit when both name one, the
// version otherwise; a modified tree is another source than the clean commit, two modified trees of one commit
// cannot be told apart, and a side that names no source makes the verdict unknown.
func TestCompareSources(t *testing.T) {
	const other = "fedcba9876543210fedcba9876543210fedcba98"
	release := buildSource{version: "v0.1.0-alpha.6", revision: hostCommit}
	for _, c := range []struct {
		name        string
		agent, host buildSource
		want        string
	}{
		{"the release's stamp", buildSource{version: "v0.1.0-alpha.6"}, release, SourceSame},
		{"an older release's stamp", buildSource{version: "v0.1.0-alpha.3"}, release, SourceDiffers},
		{"a pseudo-version of another commit", buildSource{version: "v0.1.0-alpha.6.0.20261231120000-fedcba987654"}, release, SourceDiffers},
		{"the same commit by go build", buildSource{version: "v0.1.0-alpha.6", revision: hostCommit}, release, SourceSame},
		{"the commit decides over the version", buildSource{version: "v0.1.0-alpha.6", revision: other}, release, SourceDiffers},
		{"the stamp of a modified hpcburst's version", buildSource{version: "v0.1.0-alpha.6"}, buildSource{version: "v0.1.0-alpha.6", revision: hostCommit, modified: true}, SourceDiffers},
		{"two modified trees of one commit", buildSource{revision: hostCommit, modified: true}, buildSource{version: "v0.1.0-alpha.6", revision: hostCommit, modified: true}, SourceUnknown},
		{"an agent with no source", buildSource{why: "dev"}, release, SourceUnknown},
		{"an hpcburst with no source", buildSource{version: "v0.1.0-alpha.6"}, buildSource{why: "(devel)"}, SourceUnknown},
		{"a commit against a version alone", buildSource{revision: hostCommit}, buildSource{version: "v0.1.0-alpha.6"}, SourceUnknown},
	} {
		if got := compareSources(c.agent, c.host); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// A matching set: both agent builds carry the running release's version. Nothing is degraded, the builds are OK,
// each says it is the same as this hpcburst, and up and upgrade have nothing to warn of.
func TestAgentBuildsFromThisHpcburstsSource(t *testing.T) {
	releaseHpcburst(t, "v0.1.0-alpha.6")
	rep := checkAgentBuilds(1, both, buildsIn(t, stampedBuilds(t, "v0.1.0-alpha.6", "v0.1.0-alpha.6")), testPin)
	if len(rep.Problems) != 0 || rep.Degraded != "" {
		t.Fatalf("problems %+v, degraded %q: want none", rep.Problems, rep.Degraded)
	}
	if want := "v0.1.0-alpha.6 (commit " + hostCommit + ")"; rep.Hpcburst != want {
		t.Errorf("this hpcburst's source %q, want %q", rep.Hpcburst, want)
	}
	for _, a := range rep.Archs {
		if !a.Agent.OK || a.Agent.Source != "v0.1.0-alpha.6" || a.Agent.SourceVerdict != SourceSame {
			t.Errorf("%s: %+v, want OK from v0.1.0-alpha.6, the same", a.CPUArch, a.Agent)
		}
		if a.Frpc.Source != "" || a.Frpc.SourceVerdict != "" {
			t.Errorf("%s: the frpc build has a source: %+v", a.CPUArch, a.Frpc)
		}
	}
	var warnings []string
	var log bytes.Buffer
	warnOfBuildSources(rep, &warnings, &log)
	if len(warnings) != 0 || log.Len() != 0 {
		t.Errorf("warned %q, logged %q: want nothing", warnings, log.String())
	}
}

// A stale build: the x86_64 agent is an older release's. It is degraded, with the message naming both sources, and
// not a problem: status is healthy with no reason, up's check returns no error, and upgrade goes on with the warning.
func TestAStaleAgentBuildIsDegradedNotAProblem(t *testing.T) {
	useTestPins(t)
	releaseHpcburst(t, "v0.1.0-alpha.6")
	files := stampedBuilds(t, "v0.1.0-alpha.3", "v0.1.0-alpha.6")
	wantDegraded := "agent builds from v0.1.0-alpha.3 (hb-agent-x86_64), this hpcburst is v0.1.0-alpha.6 (commit " + hostCommit + ")"

	rep := checkAgentBuilds(1, both, buildsIn(t, files), testPin)
	if len(rep.Problems) != 0 || rep.Degraded != wantDegraded {
		t.Fatalf("problems %+v, degraded %q; want none, and %q", rep.Problems, rep.Degraded, wantDegraded)
	}
	if x, a := archOf(t, rep, "x86_64").Agent, archOf(t, rep, "aarch64").Agent; !x.OK || x.Source != "v0.1.0-alpha.3" || x.SourceVerdict != SourceDiffers ||
		!a.OK || a.Source != "v0.1.0-alpha.6" || a.SourceVerdict != SourceSame {
		t.Errorf("x86_64 %+v, aarch64 %+v", x, a)
	}

	t.Run("status: healthy, no reason, degraded", func(t *testing.T) {
		s := newSupervisedFakeHost(t)
		s.setProfiles()
		place(t, buildsDirOf(t, s.fakeHost), files)
		st := s.status(false)
		if st.Health != Healthy || len(st.Reasons) != 0 || st.AgentBuilds == nil || st.AgentBuilds.Degraded != wantDegraded {
			t.Fatalf("%s %q, agent builds %+v; want healthy with no reason, degraded %q", st.Health, st.Reasons, st.AgentBuilds, wantDegraded)
		}
	})

	t.Run("up: the check passes, and the warning names both sources", func(t *testing.T) {
		s := newSupervisedFakeHost(t)
		s.setProfiles()
		dir := buildsDirOf(t, s.fakeHost)
		place(t, dir, files)
		up := &UpReport{}
		var log bytes.Buffer
		if err := checkBuildsAtUpAndWarn(context.Background(), s.l, s.st.Ports, up, &log); err != nil || up.AgentBuilds == nil || up.AgentBuilds.Degraded != wantDegraded {
			t.Fatalf("%v, %+v", err, up.AgentBuilds)
		}
		want := "warning: " + wantDegraded + "; the host runs, and its Allocations are staged with those builds: put this hpcburst's agent builds in " +
			ShellQuote(dir) + " (the release archive's agent-builds/, or hack/build-agents.sh --version v0.1.0-alpha.6 " + ShellQuote(dir) + "), then run hpcburst status"
		if !slices.Equal(up.Warnings, []string{want}) || log.String() != want+"\n" {
			t.Errorf("warnings %q, log %q; want %q", up.Warnings, log.String(), want)
		}
	})

	t.Run("upgrade: goes on, and warns", func(t *testing.T) {
		r := newUpgradeRig(t)
		r.writeLastUp(t, lastUpSchema, r.recorded(t))
		writeBuildFile(t, r.agent, "agent build 2")
		var log bytes.Buffer
		ops := &stampedUpgrade{recordingUpgrade: r.ops, builds: rep}
		up, err := Upgrade(context.Background(), UpgradeOptions{StateDir: r.l.dir, BinDir: t.TempDir(), ManifestsDir: r.manifests, Log: &log,
			supervisorArgv: []string{"/bin/true"}, ops: ops})
		if err != nil {
			t.Fatalf("the upgrade failed: %v", err)
		}
		if !slices.Contains(r.ops.steps, "builds") || !slices.ContainsFunc(up.Warnings, func(w string) bool { return strings.HasPrefix(w, "warning: "+wantDegraded+"; ") }) ||
			!strings.Contains(log.String(), "warning: "+wantDegraded+"; ") {
			t.Errorf("steps %v, warnings %q, log:\n%s\nwant the builds checked and the warning %q", r.ops.steps, up.Warnings, log.String(), wantDegraded)
		}
	})
}

// stampedUpgrade is recordingUpgrade whose agent builds' check returns builds.
type stampedUpgrade struct {
	*recordingUpgrade
	builds *AgentBuilds
}

func (s *stampedUpgrade) checkBuilds(context.Context, layout, Ports) (*AgentBuilds, error) {
	s.add("builds")
	return s.builds, nil
}

// An agent build with no source (main.version "dev", or no Go build information at all) beside an hpcburst that
// carries a version is degraded, naming the builds, and up and upgrade warn (the science agent's ruling on #944,
// option B); the fix names this hpcburst's version. Beside an hpcburst with no version either, nothing is compared:
// the source is stated as unknown, nothing is degraded and nothing is warned of. Nothing is ever guessed.
func TestAnAgentBuildWithNoSource(t *testing.T) {
	const devWhy = `unknown (it carries main.version "dev": built by hack/build-agents.sh without --version)`
	wantHost := "v0.1.0-alpha.6 (commit " + hostCommit + ")"
	t.Run("a release hpcburst beside an agent build made without --version: degraded, with the warning", func(t *testing.T) {
		releaseHpcburst(t, "v0.1.0-alpha.6")
		dir := buildsIn(t, stampedBuilds(t, "", "v0.1.0-alpha.6"))
		rep := checkAgentBuilds(1, both, dir, testPin)
		x := archOf(t, rep, "x86_64").Agent
		wantDegraded := "agent builds have no source (hb-agent-x86_64); this hpcburst is " + wantHost
		if len(rep.Problems) != 0 || rep.Degraded != wantDegraded || !x.OK || x.Source != devWhy || x.SourceVerdict != SourceUnknown {
			t.Fatalf("problems %+v, degraded %q, x86_64 %+v; want no problem, degraded %q, its source %q, not compared", rep.Problems, rep.Degraded, x, wantDegraded, devWhy)
		}
		var warnings []string
		var log bytes.Buffer
		warnOfBuildSources(rep, &warnings, &log)
		want := "warning: " + wantDegraded + "; the host runs, and its Allocations are staged with those builds: put this hpcburst's agent builds in " +
			ShellQuote(dir) + " (the release archive's agent-builds/, or hack/build-agents.sh --version v0.1.0-alpha.6 " + ShellQuote(dir) + "), then run hpcburst status"
		if !slices.Equal(warnings, []string{want}) || log.String() != want+"\n" {
			t.Errorf("warnings %q, log %q; want %q", warnings, log.String(), want)
		}
	})
	t.Run("a release hpcburst beside agent builds with no Go build information: degraded", func(t *testing.T) {
		releaseHpcburst(t, "v0.1.0-alpha.6")
		rep := checkAgentBuilds(1, both, buildsIn(t, allBuilds), testPin)
		for _, a := range rep.Archs {
			if !a.Agent.OK || !strings.HasPrefix(a.Agent.Source, "unknown (it carries no Go build information: ") || a.Agent.SourceVerdict != SourceUnknown {
				t.Errorf("%s: %+v", a.CPUArch, a.Agent)
			}
		}
		if want := "agent builds have no source (hb-agent-aarch64, hb-agent-x86_64); this hpcburst is " + wantHost; len(rep.Problems) != 0 || rep.Degraded != want {
			t.Errorf("problems %+v, degraded %q; want none, and %q", rep.Problems, rep.Degraded, want)
		}
	})
	t.Run("a release hpcburst's fix names its version", func(t *testing.T) {
		releaseHpcburst(t, "v0.1.0-alpha.6")
		dir := buildsIn(t, map[string][]byte{"hb-agent-x86_64": agentLike(t, "amd64", "v0.1.0-alpha.6"), "frpc-x86_64": frpcX86, "frpc-aarch64": frpcArm})
		ps := problemOf(t, checkAgentBuilds(1, both, dir, testPin), "aarch64")
		if want := "hack/build-agents.sh --version v0.1.0-alpha.6 " + ShellQuote(dir) + " aarch64"; len(ps) != 1 || ps[0].Fix != want {
			t.Errorf("the aarch64 problems %+v, want one with the fix %q", ps, want)
		}
	})
	t.Run("a dev hpcburst beside a dev agent build: unknown, not degraded", func(t *testing.T) {
		useHpcburstBuild(t, "(devel)")
		rep := checkAgentBuilds(1, both, buildsIn(t, stampedBuilds(t, "", "")), testPin)
		for _, a := range rep.Archs {
			if !a.Agent.OK || a.Agent.Source != devWhy || a.Agent.SourceVerdict != SourceUnknown {
				t.Errorf("%s: %+v, want its source %q, not compared", a.CPUArch, a.Agent, devWhy)
			}
		}
		var warnings []string
		warnOfBuildSources(rep, &warnings, nil)
		if len(rep.Problems) != 0 || rep.Degraded != "" || len(warnings) != 0 {
			t.Errorf("problems %+v, degraded %q, warnings %q; want none", rep.Problems, rep.Degraded, warnings)
		}
	})
	// Go's placeholder, and the other placeholders, which Go never stamps, are no source on this side either.
	for _, v := range []string{"(devel)", "(unknown)", "dev", "unknown", ""} {
		t.Run("an hpcburst with no version or commit: "+v, func(t *testing.T) {
			useHpcburstBuild(t, v)
			rep := checkAgentBuilds(1, both, buildsIn(t, stampedBuilds(t, "v0.1.0-alpha.3", "v0.1.0-alpha.3")), testPin)
			if want := "unknown (this hpcburst carries no version or commit: built with -buildvcs=false, outside a repository, or in a git worktree)"; rep.Hpcburst != want {
				t.Errorf("this hpcburst's source %q, want %q", rep.Hpcburst, want)
			}
			for _, a := range rep.Archs {
				if !a.Agent.OK || a.Agent.Source != "v0.1.0-alpha.3" || a.Agent.SourceVerdict != SourceUnknown {
					t.Errorf("%s: %+v, want from v0.1.0-alpha.3, not compared", a.CPUArch, a.Agent)
				}
			}
			var warnings []string
			warnOfBuildSources(rep, &warnings, nil)
			if len(rep.Problems) != 0 || rep.Degraded != "" || len(warnings) != 0 {
				t.Errorf("problems %+v, degraded %q, warnings %q", rep.Problems, rep.Degraded, warnings)
			}
		})
	}
}

// The builds hack/build-agents.sh itself makes, cross-built for both architectures, pin the reader to Go's real
// binary layout: with --version each reads exactly that version, and without it exactly "dev", no source. The read
// fails safe: the same real build with its main.version symbol renamed, or cut short, is unknown with the reason,
// never a guess, and beside a release hpcburst a build whose stamp cannot be read is degraded, not passed.
func TestAgentSourceOfHackBuildAgents(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("hack/build-agents.sh needs a GNU userland")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Fatalf("hack/build-agents.sh needs the go command: %v", err)
	}
	stamped, plain := t.TempDir(), t.TempDir()
	for _, args := range [][]string{{"--version", "v0.1.0-alpha.9", stamped}, {plain}} {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
		out, err := exec.CommandContext(ctx, "bash", append([]string{filepath.Join("..", "..", "hack", "build-agents.sh")}, args...)...).CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("hack/build-agents.sh %v: %v\n%s", args, err, out)
		}
	}
	unreadable := map[string][]byte{"frpc-x86_64": frpcX86, "frpc-aarch64": frpcArm}
	for _, arch := range []string{"x86_64", "aarch64"} {
		name := "hb-agent-" + arch
		if got := agentSource(filepath.Join(stamped, name)); got.String() != "v0.1.0-alpha.9" || got.revision != "" || got.modified {
			t.Errorf("%s built with --version v0.1.0-alpha.9: source %q", name, got)
		}
		if got, want := agentSource(filepath.Join(plain, name)).String(), `unknown (it carries main.version "dev": built by hack/build-agents.sh without --version)`; got != want {
			t.Errorf("%s built without --version: source %q, want %q", name, got, want)
		}
		real, err := os.ReadFile(filepath.Join(stamped, name))
		if err != nil {
			t.Fatal(err)
		}
		// Every "main.version" name in the file renamed: the symbol is no longer found.
		renamed := bytes.ReplaceAll(real, []byte("main.version\x00"), []byte("main.versioN\x00"))
		if bytes.Equal(renamed, real) {
			t.Fatalf("%s holds no main.version name to rename", name)
		}
		unreadable[name] = renamed
		dir := t.TempDir()
		for file, b := range map[string][]byte{"renamed": renamed, "cut": real[:len(real)/2]} {
			if err := os.WriteFile(filepath.Join(dir, file), b, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := agentSource(filepath.Join(dir, "renamed")).String(), "unknown (its build information names no version or commit, and its main.version cannot be read: it has no main.version symbol)"; got != want {
			t.Errorf("%s with its main.version symbol renamed: source %q, want %q", name, got, want)
		}
		if got := agentSource(filepath.Join(dir, "cut")); got.known() || !strings.HasPrefix(got.String(), "unknown (") {
			t.Errorf("%s cut short: source %q, want unknown", name, got)
		}
	}
	releaseHpcburst(t, "v0.1.0-alpha.9")
	rep := checkAgentBuilds(1, both, buildsIn(t, unreadable), testPin)
	if want := "agent builds have no source (hb-agent-aarch64, hb-agent-x86_64); this hpcburst is v0.1.0-alpha.9 (commit " + hostCommit + ")"; len(rep.Problems) != 0 || rep.Degraded != want {
		t.Errorf("real builds whose stamp cannot be read, beside a release hpcburst: problems %+v, degraded %q; want none, and %q", rep.Problems, rep.Degraded, want)
	}
}
