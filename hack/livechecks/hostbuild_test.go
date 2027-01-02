package livechecks

// The alpha rows' host binaries are built as the release archive builds its own (the ruling on v0.1.0-alpha.7's gate): alpha_build, the one
// build of a row's own run and of hack/build-alpha-prebuilt.sh, runs go build for hpcburst, hpcburst-controller and hpcburst-front with
// hack/release-archive.sh's environment and flags, so that a row runs what a release ships and two builds of one commit in two clean clones are
// the same bytes. What the build must carry is written out below by hand, from the release script's build line as it stood when the ruling was
// made (CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 GOWORK=off GOFLAGS=-mod=readonly go build -trimpath -buildvcs=true); it is never
// read from hack/release-archive.sh or from hack/host-binaries.sh, which both scripts now source, so a flag dropped from the shared build fails
// here. The release's own side is held by hack/release, which reads the real archive's build information with go version -m.

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// releaseBuildEnv is the release build's environment as the alpha stub go writes it down in go-env: the six variables, sorted, each followed
// by a space.
const releaseBuildEnv = "CGO_ENABLED=0 GOAMD64=v1 GOARCH=amd64 GOFLAGS=-mod=readonly GOOS=linux GOWORK=off "

// hostBuild is the one go call that built the host binaries, read from the stub go's go-env: its environment and its argv, word by word. It
// fails the test unless exactly one call named ./cmd/hpcburst.
func hostBuild(t *testing.T, w *world) (string, []string) {
	t.Helper()
	var env []string
	var argv [][]string
	for _, l := range lines(w.stateFile("go-env")) {
		e, a, ok := strings.Cut(l, "| ")
		if !ok {
			t.Fatalf("a go-env line without its separator: %q", l)
		}
		if words := strings.Fields(a); slices.Contains(words, "./cmd/hpcburst") {
			env, argv = append(env, e), append(argv, words)
		}
	}
	if len(argv) != 1 {
		t.Fatalf("%d go calls built ./cmd/hpcburst, want 1:\n%s", len(argv), w.stateFile("go-env"))
	}
	return env[0], argv[0]
}

func TestTheAlphaRowsBuildTheirHostBinariesWithTheReleasesFlags(t *testing.T) {
	check := func(t *testing.T, w *world, bin string) {
		t.Helper()
		env, argv := hostBuild(t, w)
		if env != releaseBuildEnv {
			t.Errorf("the host binaries were built with the environment %q, want the release's %q", env, releaseBuildEnv)
		}
		want := []string{"build", "-trimpath", "-buildvcs=true", "-o", bin + "/", "./cmd/hpcburst", "./cmd/hpcburst-controller", "./cmd/hpcburst-front"}
		if !reflect.DeepEqual(argv, want) {
			t.Errorf("the host binaries were built with\n  go %s\nwant the release's flags:\n  go %s", strings.Join(argv, " "), strings.Join(want, " "))
		}
	}
	t.Run("a row's own build", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run(nil, "--run", prebuiltRow, "--yes")
		if res.code != 0 {
			t.Fatalf("exit %d:\n%s", res.code, res.out)
		}
		check(t, w, filepath.Join(w.buildDirOf(shapeOf(t, prebuiltRow).test), "bin"))
	})
	t.Run("a prebuilt set's build", func(t *testing.T) {
		w := newPrebuiltWorld(t)
		set := w.builtSet(prebuiltRow)
		// The builder names the set by its resolved path (realpath), so the expected -o is the resolved one too.
		resolved, err := filepath.EvalSymlinks(set)
		if err != nil {
			t.Fatal(err)
		}
		check(t, w, filepath.Join(resolved, "bin"))
	})
}
