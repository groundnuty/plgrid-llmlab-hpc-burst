package livechecks

// The alpha rows' prebuilt sets: hack/build-alpha-prebuilt.sh (hack/live-checks.sh --build-prebuilt) builds what a row's run builds, through the
// one function prepare_alpha builds with (alpha_build), into a directory with a MANIFEST of the commit, the row, the Go and every file's sha256;
// LIVE_ALPHA_PREBUILT names such a set, and the row then builds nothing and runs from it, or FAILs before anything is submitted when the set
// is not this checkout's and this row's, file for file. Every set here is the script's own, built in the fixture by the real builder over the
// stub go and the stub build scripts; each refusal damages one such set in one way. The MANIFEST is read here by rules of its own (readManifest),
// never by the script's.

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// pinnedRelease is the Go release the repository pins: go.mod's go line (hack/go-pins.txt must list it; hack/gotoolchain checks that), read here
// by a rule of this test's own.
func pinnedRelease(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^go\s+([0-9]+\.[0-9]+\.[0-9]+)\s*$`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("go.mod has no go line of three numbers")
	}
	return m[1]
}

// pinnedGoLine is what `go version` prints for the pinned release on linux/amd64: the fixture's go prints it unless a test says otherwise
// (STUB_GO_VERSION), and a set's MANIFEST must name it.
func pinnedGoLine(t *testing.T) string { return "go version go" + pinnedRelease(t) + " linux/amd64" }

// prebuiltRow is the row most cases use: a stack row with no build of its own beyond the common ones.
const prebuiltRow = "alpha-athena-handover"

// newPrebuiltWorld is an alpha world in a clean checkout, as a set needs: the fixture's build scripts made executable and its hack/cpu-arch.sh and
// hack/host-binaries.sh added (newAlphaWorldAt does both after the base commit) are committed, with hack/build-alpha-prebuilt.sh, and the pin a set is held to: the
// repository's hack/fetch-go.sh and hack/go-pins.txt, and go.mod's go line the pinned release. Its go answers `go version` too, with the pinned
// Go unless STUB_GO_VERSION says another, and writes that call down in go-argv as the stub go writes its builds, so that a run that calls go at
// all shows.
func newPrebuiltWorld(t *testing.T) *world {
	t.Helper()
	w := newAlphaWorld(t)
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "hack", "build-alpha-prebuilt.sh"))
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(w.repo, "hack", "build-alpha-prebuilt.sh"), string(b), 0o755)
	for f, mode := range map[string]os.FileMode{"fetch-go.sh": 0o755, "go-pins.txt": 0o644} {
		b, err := os.ReadFile(filepath.Join(repoRoot(t), "hack", f))
		if err != nil {
			t.Fatal(err)
		}
		write(t, filepath.Join(w.repo, "hack", f), string(b), mode)
	}
	write(t, filepath.Join(w.repo, "go.mod"), "module example.test/fx\n\ngo "+pinnedRelease(t)+"\n", 0o644)
	git(t, w.repo, "add", "-A")
	git(t, w.repo, "commit", "-q", "-m", "the alpha fixture as it runs")
	alphaGo := filepath.Join(w.bin, "go-alpha")
	if err := os.Rename(filepath.Join(w.bin, "go"), alphaGo); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(w.bin, "go"), `#!/bin/bash
if [ "$1" = version ]; then printf '%s\n' "$*" >> "$STUB_STATE/go-argv"; echo "${STUB_GO_VERSION:-`+pinnedGoLine(t)+`}"; exit 0; fi
exec '`+alphaGo+`' "$@"
`, 0o755)
	if st := git(t, w.repo, "status", "--porcelain"); st != "" {
		t.Fatalf("the fixture's checkout is not clean:\n%s", st)
	}
	return w
}

// buildPrebuilt runs the fixture's hack/build-alpha-prebuilt.sh for the row into dir. The script's own lines on its screen are held to the
// screen rules (no path, no seed); the fixture's build stubs print nothing, so this says nothing of the real build tools' output, which the
// builder passes through and which names the set's paths (a build's output, not a text to post: the script's header).
func (w *world) buildPrebuilt(row, dir string, extra ...string) result {
	w.t.Helper()
	cmd := exec.Command(filepath.Join(w.repo, "hack", "build-alpha-prebuilt.sh"), row, dir)
	cmd.Dir = w.repo
	cmd.Env = w.env(extra)
	out, err := cmd.CombinedOutput()
	w.noLeak(string(out))
	return result{string(out), exitCode(err)}
}

// builtSet is a set the builder made for the row in the world's checkout, at <dir>/set.
func (w *world) builtSet(row string) string {
	w.t.Helper()
	set := filepath.Join(w.dir, "set")
	if res := w.buildPrebuilt(row, set); res.code != 0 {
		w.t.Fatalf("the builder: exit %d:\n%s", res.code, res.out)
	}
	return set
}

// usePrebuilt names the set in the settings, and forgets what the builds so far wrote down, so that what follows is the run's alone.
func (w *world) usePrebuilt(set string) {
	w.t.Helper()
	w.alphaSettings(func(m map[string]string) { m["LIVE_ALPHA_PREBUILT"] = set })
	for _, f := range []string{"go-argv", "events"} {
		if err := os.Remove(filepath.Join(w.state, f)); err != nil && !os.IsNotExist(err) {
			w.t.Fatal(err)
		}
	}
}

type manifest struct {
	commit, row, goVersion string
	sums                   map[string]string // path -> sha256
}

var manifestFile = regexp.MustCompile(`^([0-9a-f]{64})  ([A-Za-z0-9._/-]+)$`)

// readManifest reads a set's MANIFEST by the format the script's header gives: four header lines, then one "<sha256>  <path>" line for each file.
func readManifest(t *testing.T, set string) manifest {
	t.Helper()
	f, err := os.Open(filepath.Join(set, "MANIFEST"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	m := manifest{sums: map[string]string{}}
	var prev string
	sc := bufio.NewScanner(f)
	for i := 1; sc.Scan(); i++ {
		l := sc.Text()
		switch i {
		case 1:
			if l != "hpcburst-alpha-prebuilt 1" {
				t.Fatalf("MANIFEST line 1 is %q", l)
			}
		case 2:
			m.commit, _ = strings.CutPrefix(l, "commit ")
		case 3:
			m.row, _ = strings.CutPrefix(l, "row ")
		case 4:
			m.goVersion, _ = strings.CutPrefix(l, "go ")
		default:
			g := manifestFile.FindStringSubmatch(l)
			if g == nil {
				t.Fatalf("MANIFEST line %d is not <sha256>  <path>: %q", i, l)
			}
			if g[2] <= prev {
				t.Errorf("MANIFEST line %d, %s, is not after %s", i, g[2], prev)
			}
			prev, m.sums[g[2]] = g[2], g[1]
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return m
}

// filesOf is every regular file under dir, by its path relative to dir, with its content; it fails on anything that is neither a file nor a
// directory.
func filesOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			t.Errorf("%s is not a regular file", p)
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		out[rel] = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func keysOf(m map[string]string) []string {
	var k []string
	for x := range m {
		k = append(k, x)
	}
	sort.Strings(k)
	return k
}

func shapeOf(t *testing.T, row string) alphaShape {
	t.Helper()
	for _, s := range alphaShapes {
		if s.row == row {
			return s
		}
	}
	t.Fatalf("no alpha shape for %s", row)
	return alphaShape{}
}

// buildDirOf is the HPCBURST_ALPHA_BUILD_DIR the row's test was last given.
func (w *world) buildDirOf(test string) string {
	w.t.Helper()
	for _, l := range lines(w.stateFile("test-env-" + test)) {
		if d, ok := strings.CutPrefix(l, "HPCBURST_ALPHA_BUILD_DIR="); ok {
			return d
		}
	}
	w.t.Fatalf("%s was given no build directory", test)
	return ""
}

// A set holds what the row's run builds here, laid out as the build lays it out, and its MANIFEST names the checkout's commit, the row, the Go,
// and each file with its sha256; a run of the row from the set builds nothing, calls no go at all, and gives its test the set's own files, linked
// where the build would have put them, the test binary too. A row of each build kind: a plain stack row, a router row (Envoy's builds) and the
// bulk row (its test shim, in host-dialed mode).
func TestAPrebuiltSetIsTheRowsBuildAndTheRowRunsFromItBuildingNothing(t *testing.T) {
	for _, row := range []string{prebuiltRow, "beta-athena-now-router", "beta-athena-now-bulk"} {
		t.Run(row, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			test := shapeOf(t, row).test
			// The row as it runs today, built here: the reference for what a set must hold.
			if res := w.run(nil, "--run", row, "--yes"); res.code != 0 {
				t.Fatalf("the row built here: exit %d:\n%s", res.code, res.out)
			}
			ref := filesOf(t, w.buildDirOf(test))
			refTest, err := os.ReadFile(filepath.Join(w.out(), row+".test"))
			if err != nil {
				t.Fatal(err)
			}

			set := filepath.Join(w.dir, "set")
			res := w.buildPrebuilt(row, set)
			if res.code != 0 {
				t.Fatalf("the builder: exit %d:\n%s", res.code, res.out)
			}
			head := w.headOf()
			w.contains(res, row+": prebuilt set built: ", "commit "+head)
			m := readManifest(t, set)
			if m.commit != head || m.row != row || m.goVersion != pinnedGoLine(t) {
				t.Errorf("the MANIFEST names commit %q, row %q, Go %q; want %s, %s, %s", m.commit, m.row, m.goVersion, head, row, pinnedGoLine(t))
			}
			files := filesOf(t, set)
			delete(files, "MANIFEST")
			if got, want := keysOf(m.sums), keysOf(files); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("the MANIFEST lists %v, the set holds %v", got, want)
			}
			for p, c := range files {
				if sum := sha256.Sum256([]byte(c)); m.sums[p] != hex.EncodeToString(sum[:]) {
					t.Errorf("%s: the MANIFEST's sha256 %q is not the file's", p, m.sums[p])
				}
			}
			// The set is what the build here made: the same files with the same bytes, and the row's test binary beside them.
			if files[row+".test"] != string(refTest) {
				t.Errorf("the set's test binary is not the one the row's build makes")
			}
			delete(files, row+".test")
			if got, want := keysOf(files), keysOf(ref); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("the set holds %v, the row's build makes %v", got, want)
			}
			for p, c := range ref {
				if files[p] != c {
					t.Errorf("%s differs from the one the row's build makes", p)
				}
			}

			// The run from the set. A stale test binary where the build puts it must not be what runs.
			w.usePrebuilt(set)
			write(t, filepath.Join(w.out(), row+".test"), "#!/bin/bash\necho stale >> \"$STUB_STATE/events\"\nexit 1\n", 0o700)
			res = w.run(nil, "--run", row, "--yes")
			if res.code != 0 {
				t.Fatalf("the run from the set: exit %d:\n%s", res.code, res.out)
			}
			w.contains(res, row+": PASS", row+": using the prebuilt set built from commit "+head+" ("+pinnedGoLine(t)+")", "and 0 copied")
			if g := w.stateFile("go-argv"); g != "" {
				t.Errorf("the run from the set called go:\n%s", g)
			}
			ev := w.events()
			for _, e := range ev {
				for _, bad := range []string{"build-agents", "fetch-frp", "fetch-envoy", "go ", "stale"} {
					if strings.HasPrefix(e, bad) {
						t.Errorf("the run from the set ran %q (events %v)", e, ev)
					}
				}
			}
			if !containsString(ev, "testbin "+test) {
				t.Errorf("the row's test did not run: %v", ev)
			}
			// The test's build directory holds the set's files, the same files (linked), where the build puts them, and the test binary that ran is
			// the set's.
			dir := w.buildDirOf(test)
			got := filesOf(t, dir)
			if strings.Join(keysOf(got), " ") != strings.Join(keysOf(ref), " ") {
				t.Errorf("the test's build directory holds %v, want %v", keysOf(got), keysOf(ref))
			}
			for p := range ref {
				same(t, filepath.Join(set, p), filepath.Join(dir, p))
			}
			same(t, filepath.Join(set, row+".test"), filepath.Join(w.out(), row+".test"))
		})
	}
}

// same fails unless the two paths are one file (a hard link).
func same(t *testing.T, a, b string) {
	t.Helper()
	fa, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	fb, err := os.Stat(b)
	if err != nil {
		t.Errorf("%s: %v", b, err)
		return
	}
	if !os.SameFile(fa, fb) {
		t.Errorf("%s is not the set's %s", b, a)
	}
}

// refusedBeforeTheRun: the run FAILs on the set, saying why, before the row's test runs, so before anything is submitted, and builds nothing.
func (w *world) refusedBeforeTheRun(res result, row, why string) {
	w.t.Helper()
	if res.code != 1 {
		w.t.Errorf("exit %d, want 1:\n%s", res.code, res.out)
	}
	w.contains(res, row+": FAIL (the prebuilt set is refused: "+why)
	if strings.Contains(res.out, "using the prebuilt set") {
		w.t.Errorf("a refused set was used:\n%s", res.out)
	}
	for _, e := range w.events() {
		if strings.HasPrefix(e, "testbin") || strings.HasPrefix(e, "go ") || strings.HasPrefix(e, "build-agents") {
			w.t.Errorf("a run on a refused set ran %q", e)
		}
	}
	if g := w.stateFile("go-argv"); g != "" {
		w.t.Errorf("a run on a refused set called go:\n%s", g)
	}
	for _, l := range lines(w.stateFile("sbatch-argv")) {
		if !strings.Contains(l, "--test-only") {
			w.t.Errorf("a run on a refused set submitted a job: %s", l)
		}
	}
}

// A set is this checkout's commit's and this row's alone: one from another commit, one that names its commit by a prefix, and one built for another
// row are each refused before the run.
func TestAPrebuiltSetFromAnotherCommitOrForAnotherRowIsRefused(t *testing.T) {
	t.Run("another commit", func(t *testing.T) {
		w := newPrebuiltWorld(t)
		set := w.builtSet(prebuiltRow)
		built := w.headOf()
		now := w.commitFile("docs/notes.md", "changed\n")
		w.usePrebuilt(set)
		w.refusedBeforeTheRun(w.run(nil, "--run", prebuiltRow, "--yes"), prebuiltRow, "it was built from commit "+built+", and this checkout is at "+now)
	})
	t.Run("the commit's prefix", func(t *testing.T) {
		w := newPrebuiltWorld(t)
		set := w.builtSet(prebuiltRow)
		head := w.headOf()
		edit(t, filepath.Join(set, "MANIFEST"), "commit "+head+"\n", "commit "+head[:12]+"\n")
		w.usePrebuilt(set)
		w.refusedBeforeTheRun(w.run(nil, "--run", prebuiltRow, "--yes"), prebuiltRow, "its MANIFEST's second line is not 'commit <the commit's full hex>'")
	})
	t.Run("another row", func(t *testing.T) {
		w := newPrebuiltWorld(t)
		set := w.builtSet(prebuiltRow)
		w.usePrebuilt(set)
		w.refusedBeforeTheRun(w.run(nil, "--run", "tunnel-hour-athena", "--yes"), "tunnel-hour-athena", "it was built for another row, "+prebuiltRow)
	})
}

// edit replaces the one occurrence of from in the file by to.
func edit(t *testing.T, p, from, to string) {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(b), from); n != 1 {
		t.Fatalf("%s holds %q %d times, want once", p, from, n)
	}
	st, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	write(t, p, strings.Replace(string(b), from, to, 1), st.Mode().Perm())
}

// A set is exactly the files its MANIFEST lists, each with its sha256: a file changed, missing or not listed, a MANIFEST line with no sha256, a
// link in a file's place and a host binary that lost its mode are each refused before the run.
func TestAPrebuiltSetWithAFileChangedMissingOrNotListedIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, why string
		damage    func(t *testing.T, set string)
	}{
		{"a changed file", "a file's sha256 is not the one its MANIFEST lists", func(t *testing.T, set string) {
			p := filepath.Join(set, "bin", "hpcburst-controller")
			f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString("# one more line\n"); err != nil {
				t.Fatal(err)
			}
			f.Close()
		}},
		{"a missing file", "its files are not the files its MANIFEST lists", func(t *testing.T, set string) {
			if err := os.Remove(filepath.Join(set, "agent-builds", "frpc-aarch64")); err != nil {
				t.Fatal(err)
			}
		}},
		{"a file not listed", "its files are not the files its MANIFEST lists", func(t *testing.T, set string) {
			write(t, filepath.Join(set, "agent-builds", "hb-agent-riscv64"), "agent\n", 0o755)
		}},
		{"a line with no sha256", "is not '<sha256>  <path>'", func(t *testing.T, set string) {
			m := readManifest(t, set)
			edit(t, filepath.Join(set, "MANIFEST"), m.sums["agent-builds/frpc-aarch64"]+"  agent-builds/frpc-aarch64\n", "  agent-builds/frpc-aarch64\n")
		}},
		{"a link in a file's place", "it holds a link or a special file", func(t *testing.T, set string) {
			p := filepath.Join(set, "agent-builds", "frpc-x86_64")
			if err := os.Rename(p, filepath.Join(set, "..", "frpc-x86_64")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(set, "..", "frpc-x86_64"), p); err != nil {
				t.Fatal(err)
			}
		}},
		{"a host binary not executable", "bin/hpcburst is not executable", func(t *testing.T, set string) {
			if err := os.Chmod(filepath.Join(set, "bin", "hpcburst"), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			set := w.builtSet(prebuiltRow)
			c.damage(t, set)
			w.usePrebuilt(set)
			res := w.run(nil, "--run", prebuiltRow, "--yes")
			w.refusedBeforeTheRun(res, prebuiltRow, "")
			w.contains(res, c.why)
		})
	}
}

// A set is built from a clean checkout, and used only in one: a tracked file changed or an untracked file, after the set was built, refuses it
// before the run; the builder refuses a checkout with either (exit 3), before it builds anything, and writes no MANIFEST.
func TestAPrebuiltSetIsRefusedInADirtyCheckoutAndIsNotBuiltFromOne(t *testing.T) {
	const why = "this checkout has changes (git status --porcelain)"
	for _, c := range []struct {
		name  string
		dirty func(w *world)
	}{
		{"a tracked file changed", func(w *world) { write(w.t, filepath.Join(w.repo, "docs", "notes.md"), "changed\n", 0o644) }},
		{"an untracked file", func(w *world) {
			write(w.t, filepath.Join(w.repo, "internal", "alpha", "extra.go"), "package alpha\n", 0o644)
		}},
		// A checkout's own configuration that hides untracked files from git status must not hide them from the check.
		{"an untracked file git is told not to show", func(w *world) {
			git(w.t, w.repo, "config", "status.showUntrackedFiles", "no")
			write(w.t, filepath.Join(w.repo, "internal", "alpha", "extra.go"), "package alpha\n", 0o644)
		}},
	} {
		t.Run("the run, "+c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			set := w.builtSet(prebuiltRow)
			c.dirty(w)
			w.usePrebuilt(set)
			w.refusedBeforeTheRun(w.run(nil, "--run", prebuiltRow, "--yes"), prebuiltRow, why)
		})
		t.Run("the builder, "+c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			c.dirty(w)
			set := filepath.Join(w.dir, "set")
			res := w.buildPrebuilt(prebuiltRow, set)
			if res.code != 3 {
				t.Errorf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, "refused: "+prebuiltRow+": "+why)
			if _, err := os.Stat(filepath.Join(set, "MANIFEST")); err == nil {
				t.Errorf("a set built from a dirty checkout has a MANIFEST")
			}
			if g := w.stateFile("go-argv"); g != "" {
				t.Errorf("the builder called go on a dirty checkout:\n%s", g)
			}
		})
	}
}

// LIVE_ALPHA_PREBUILT is one alpha row's set: a run of a row that takes none, a run of two rows, and a path that is not absolute are refused
// (exit 3) before anything is built or asked of a cluster. The builder takes an alpha row by its own name, into a new or empty directory outside
// the checkout.
func TestThePrebuiltSettingIsRefusedForAnyRunButOneAlphaRow(t *testing.T) {
	for _, c := range []struct {
		name, set string
		rows      []string
		want      string
	}{
		{"a row that takes no set", "/abs/set", []string{"conformance-athena"}, "LIVE_ALPHA_PREBUILT is set, and conformance-athena takes no prebuilt set"},
		{"a pre-staging row", "/abs/set", []string{"alpha-athena-now-stage"}, "LIVE_ALPHA_PREBUILT is set, and alpha-athena-now-stage takes no prebuilt set"},
		{"two rows", "/abs/set", []string{prebuiltRow, "tunnel-hour-athena"}, "LIVE_ALPHA_PREBUILT is one row's prebuilt set: run that row alone with it"},
		{"a relative path", "set", []string{prebuiltRow}, "LIVE_ALPHA_PREBUILT must be an absolute path"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			w.alphaSettings(func(m map[string]string) { m["LIVE_ALPHA_PREBUILT"] = c.set })
			res := w.run(nil, append(append([]string{"--run"}, c.rows...), "--yes")...)
			if res.code != 3 {
				t.Errorf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, c.want)
			if w.stateFile("go-argv") != "" || w.stateFile("ssh-argv") != "" || w.stateFile("sbatch-argv") != "" {
				t.Errorf("a refused run built something or asked the cluster: %q %q %q", w.stateFile("go-argv"), w.stateFile("ssh-argv"), w.stateFile("sbatch-argv"))
			}
		})
	}
	t.Run("the builder", func(t *testing.T) {
		w := newPrebuiltWorld(t)
		full := filepath.Join(w.dir, "full")
		write(t, filepath.Join(full, "left"), "x\n", 0o644)
		for _, c := range []struct{ row, dir, want string }{
			{"conformance-athena", filepath.Join(w.dir, "a"), "--build-prebuilt takes an alpha or beta row that runs the stack"},
			{"alpha-sano-stage", filepath.Join(w.dir, "b"), "--build-prebuilt takes an alpha or beta row that runs the stack"},
			{"tunnel-hour", filepath.Join(w.dir, "c"), "--build-prebuilt takes an alpha or beta row that runs the stack"},
			{prebuiltRow, full, "--build-prebuilt builds into a new or empty directory"},
			{"", filepath.Join(w.dir, "d"), "--build-prebuilt takes an alpha or beta row that runs the stack"},
			{prebuiltRow, "", "--build-prebuilt needs the directory to build into"},
			{prebuiltRow, filepath.Join(w.repo, "set"), "--build-prebuilt builds into a directory outside this checkout"},
		} {
			res := w.buildPrebuilt(c.row, c.dir)
			if res.code != 2 || !strings.Contains(res.out, c.want) {
				t.Errorf("%s into %s: exit %d, want 2 and %q:\n%s", c.row, filepath.Base(c.dir), res.code, c.want, res.out)
			}
		}
		if g := w.stateFile("go-argv"); g != "" {
			t.Errorf("a refused build called go:\n%s", g)
		}
	})
}

// A set is built with the pinned Go and used only when its MANIFEST names it (the science agent on #940): the sha256s check a set against its own
// MANIFEST alone, so a set built with another Go would pass them, and the row would prove binaries the release does not ship. The builder refuses
// (exit 3), before it builds anything, a go that reports another release, the pinned one's prefix, or another platform; the run refuses a set whose
// MANIFEST names another Go, before the run.
func TestAPrebuiltSetIsBuiltAndUsedOnlyWithThePinnedGo(t *testing.T) {
	v := pinnedRelease(t)
	want := pinnedGoLine(t)
	others := []struct{ name, goLine string }{
		{"another release", "go version go1.99.0 linux/amd64"},
		{"the pinned release's prefix", "go version go" + v[:strings.LastIndex(v, ".")] + " linux/amd64"},
		{"another platform", "go version go" + v + " linux/arm64"},
	}
	for _, c := range others {
		t.Run("the builder, "+c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			set := filepath.Join(w.dir, "set")
			res := w.buildPrebuilt(prebuiltRow, set, "STUB_GO_VERSION="+c.goLine)
			if res.code != 3 {
				t.Errorf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, "refused: "+prebuiltRow+": go version reports \""+c.goLine+"\", and a set is built with the pinned Go, \""+want+"\"")
			if _, err := os.Stat(filepath.Join(set, "MANIFEST")); err == nil {
				t.Errorf("a set built with %s has a MANIFEST", c.goLine)
			}
			if g := w.stateFile("go-argv"); g != "version\n" {
				t.Errorf("the builder called go for more than its version:\n%s", g)
			}
		})
		t.Run("the run, "+c.name, func(t *testing.T) {
			w := newPrebuiltWorld(t)
			set := w.builtSet(prebuiltRow)
			edit(t, filepath.Join(set, "MANIFEST"), "\ngo "+want+"\n", "\ngo "+c.goLine+"\n")
			w.usePrebuilt(set)
			w.refusedBeforeTheRun(w.run(nil, "--run", prebuiltRow, "--yes"), prebuiltRow, "it was built with "+c.goLine+", and the pinned Go is "+want)
		})
	}
}
