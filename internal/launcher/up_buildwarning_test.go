package launcher

import (
	"context"
	"strings"
	"testing"
)

// up warns, and never refuses, when the build it starts differs from the one the last successful start kept, or the
// file keeps none (HBEP-11, amended 2026-12-29): a start of a new build takes no backup. It says nothing on a first
// up and when the builds are the same. Each case runs Up itself, which logs the warning before the start, and stops
// at the k3s binary, which the empty binary directory lacks; the digests behind each case are real: the record is
// the test's own sha256 of the files, and a change is a change of bytes.
func TestUpWarnsWhenItStartsAnotherBuild(t *testing.T) {
	const warning = "this start takes no backup; hpcburst upgrade is the path with a rollback"
	for _, c := range []struct {
		name   string
		before func(t *testing.T, f *buildFixture) // the record, and the build up then finds
		names  string                              // what the warning names, in its parentheses; "" for no warning
	}{
		{"a first up", func(*testing.T, *buildFixture) {}, ""},
		{"the same build", func(t *testing.T, f *buildFixture) { f.writeLastUp(t, lastUpSchema, f.upRecord(t)) }, ""},
		{"a new controller", func(t *testing.T, f *buildFixture) {
			f.writeLastUp(t, lastUpSchema, f.upRecord(t))
			replaceByRename(t, f.ctl, "controller build 2")
		}, "(" + ControllerBinName + ")"},
		{"a new agent build alone", func(t *testing.T, f *buildFixture) {
			f.writeLastUp(t, lastUpSchema, f.upRecord(t))
			replaceByRename(t, f.agent, "agent build 2")
		}, "(hb-agent-x86_64)"},
		{"a new hpcburst", func(t *testing.T, f *buildFixture) {
			f.writeLastUp(t, lastUpSchema, f.upRecord(t))
			replaceByRename(t, f.hpcburst, "hpcburst build 2")
		}, "(hpcburst)"},
		{"a schema-1 record", func(t *testing.T, f *buildFixture) { f.writeLastUp(t, 1, nil) }, "(schema 1) records no build digests"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBuildFixture(t)
			c.before(t, f)
			var log strings.Builder
			_, err := Up(context.Background(), UpOptions{StateDir: f.l.dir, BinDir: t.TempDir(), PortBase: 29870, ControllerBin: f.ctl, Log: &log})
			if err == nil || !strings.Contains(err.Error(), "fetch it with hack/fetch-k3s.sh") {
				t.Fatalf("up: %v; want it to stop at the missing k3s binary", err)
			}
			got := log.String()
			if c.names == "" {
				if strings.Contains(got, warning) {
					t.Errorf("up warned:\n%s", got)
				}
				return
			}
			if !strings.Contains(got, warning) || !strings.Contains(got, c.names) {
				t.Errorf("up's warning does not say %q, naming %s:\n%s", warning, c.names, got)
			}
		})
	}
}

// upRecord is the fixture's build as an up with the controller and no front keeps it.
func (f *buildFixture) upRecord(t *testing.T) *BuildDigests {
	t.Helper()
	b := f.recorded(t)
	b.Front = ""
	return b
}
