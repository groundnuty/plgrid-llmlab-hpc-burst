package main

// upgrade judges the build by content before it stops anything (HBEP-11, amended 2026-12-29, a build-only upgrade):
// with --to omitted, the same build and release is nothing to upgrade, a changed build without --manifests is
// refused naming the flag, and with --manifests the upgrade goes on to the k3s binary, which the empty binary
// directory lacks. No k3s is needed; the recorded processes are sleepers, which must still run after each refusal.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// digestOf is the test's own sha256 of a file.
func digestOf(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestUpgradeJudgesTheBuildBeforeItStopsAnything(t *testing.T) {
	e := newRefusalEnv(t)
	writeKeyFile(t, e.keys, `{"keys":[{"id":"a","key":"k-build-only-upgrade"}]}`, 0o600)
	k3s, sup := sleeper(t), sleeper(t)
	st := launcher.State{Schema: 1, Version: "v1.35.9+k3s1", StartedAt: time.Now().UTC(),
		Ports:       launcher.Ports{API: 29220, HTTPS: 29221, KCM: 29222, Agent: 29223, FrontHealth: 29224, LB: 29225, Controller: 29226},
		Procs:       []launcher.ProcRec{procRecOf(t, "k3s", k3s), procRecOf(t, "supervisor", sup)},
		Controllers: &launcher.ControllerConfig{Binary: e.ctlBin}, FrontRun: &launcher.FrontRunConfig{Binary: e.frontBin, Config: e.cfg}}
	files := map[string]any{
		"state.json":         st,
		"store-version.json": launcher.StoreVersion{Version: "v1.35.9+k3s1", UpdatedAt: time.Now().UTC(), By: "up"},
	}
	for name, v := range files {
		b, _ := json.Marshal(v)
		if err := os.WriteFile(filepath.Join(e.state, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// The record of the start that runs: the test's own digests of the binaries it ran. The cli runs in this
	// process, so hpcburst is the test binary; there is no agent-builds directory, so no agent builds.
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	lu := launcher.LastUp{Schema: 2, WrittenBy: "up", WrittenAt: time.Now().UTC(), BinDir: e.binDir, PortBase: 29220,
		Front: launcher.Front{Mode: "host-dialed"}, ControllerBin: e.ctlBin, FrontConfig: e.cfg, FrontBin: e.frontBin,
		Builds: &launcher.BuildDigests{Hpcburst: digestOf(t, self), Controller: digestOf(t, e.ctlBin), Front: digestOf(t, e.frontBin), AgentBuilds: map[string]string{}}}
	b, _ := json.Marshal(lu)
	if err := os.WriteFile(filepath.Join(e.state, launcher.LastUpFileName), b, 0o600); err != nil {
		t.Fatal(err)
	}
	stillRunning := func(after string) {
		t.Helper()
		for name, pid := range map[string]int{"k3s": k3s, "supervisor": sup} {
			if !running(pid) {
				t.Fatalf("the recorded %s (pid %d) does not run after %s", name, pid, after)
			}
		}
	}

	r := cli(t, "upgrade", "--state-dir", e.state, "--bin-dir", e.binDir)
	if r.code != exitFail || !strings.Contains(r.err, "nothing to upgrade") {
		t.Fatalf("the same build and release: exit %d, %q; want 1, nothing to upgrade", r.code, r.err)
	}
	stillRunning("nothing to upgrade")

	// A new build of the controller, other bytes renamed into place.
	next := e.ctlBin + ".next"
	if err := os.WriteFile(next, []byte("#!/bin/sh\n# build 2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, e.ctlBin); err != nil {
		t.Fatal(err)
	}
	r = cli(t, "upgrade", "--state-dir", e.state, "--bin-dir", e.binDir)
	if r.code != exitFail || !strings.Contains(r.err, "--manifests DIR") || !strings.Contains(r.err, "(hpcburst-controller)") || !strings.Contains(r.err, "nothing was stopped") {
		t.Fatalf("a changed build without --manifests: exit %d, %q; want 1, naming --manifests and the controller", r.code, r.err)
	}
	stillRunning("the refusal for --manifests")

	// With --manifests, the build's checks pass and the upgrade stops at the k3s binary of the running release.
	r = cli(t, "upgrade", "--state-dir", e.state, "--bin-dir", e.binDir, "--manifests", "../../config/crd")
	if r.code != exitFail || strings.Contains(r.err, "--manifests DIR") || strings.Contains(r.err, "nothing to upgrade") || !strings.Contains(r.err, "fetch it with hack/fetch-k3s.sh") {
		t.Fatalf("a changed build with --manifests: exit %d, %q; want it past the build's checks, at the k3s binary", r.code, r.err)
	}
	stillRunning("the stop at the k3s binary")
}
