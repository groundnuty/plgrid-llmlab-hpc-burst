package main

// up (--resume included) and upgrade refuse, before they start or stop anything, a client keys file the
// front's own loader rejects (HBEP-11, the launcher; #834, amended 2026-12-29). No k3s is needed: up stops at
// the k3s binary, which the empty binary directory lacks, once the keys file passes, and upgrade's refusal comes
// before it reads anything else.

import (
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
)

// refusalEnv is a state directory, a front configuration whose keys file is keys.json under the state
// directory, and stub binaries for the controller and the front, which are never run.
type refusalEnv struct {
	work, state, cfg, keys, frontBin, ctlBin, binDir string
}

func newRefusalEnv(t *testing.T) refusalEnv {
	t.Helper()
	work := shortTmp(t, false)
	e := refusalEnv{work: work, state: filepath.Join(work, "st"), cfg: filepath.Join(work, "front.json"), binDir: filepath.Join(work, "bin")}
	e.keys = filepath.Join(e.state, "keys.json")
	for _, d := range []string{e.state, e.binDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	cfg, _ := json.Marshal(map[string]string{"clientListen": "127.0.0.1:" + strconv.Itoa(freePortHere(t)), "clientKeysFile": "keys.json", "usageDir": filepath.Join(work, "usage")})
	if err := os.WriteFile(e.cfg, cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	e.frontBin, e.ctlBin = filepath.Join(work, "hpcburst-front"), filepath.Join(work, "hpcburst-controller")
	for _, b := range []string{e.frontBin, e.ctlBin} {
		if err := os.WriteFile(b, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func freePortHere(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, p, _ := strings.Cut(l.Addr().String(), ":")
	n, _ := strconv.Atoi(p)
	return n
}

func (e refusalEnv) upArgs() []string {
	return []string{"up", "--state-dir", e.state, "--bin-dir", e.binDir, "--front-config", e.cfg, "--front-bin", e.frontBin,
		"--controller-bin", e.ctlBin, "--front-mode", "host-dialed"}
}

// TestUpRefusesAKeysFileTheFrontsLoaderRejects: a keys file the front would fail its start on refuses the start
// before anything starts, naming the problem and the fix; the same start with a good file goes on, to the k3s
// binary; up --resume, which runs up's own path, refuses it too.
func TestUpRefusesAKeysFileTheFrontsLoaderRejects(t *testing.T) {
	e := newRefusalEnv(t)
	writeKeyFile(t, e.keys, `{"keys":[{"id":"a","key":"k-up-refusal"}]}`, 0o644)
	r := cli(t, e.upArgs()...)
	if r.code != exitFail || !strings.Contains(r.err, "refusing to start") || !strings.Contains(r.err, "want 0600") || !strings.Contains(r.err, "hpcburst keys") {
		t.Fatalf("up with a mode-644 keys file: exit %d, %q", r.code, r.err)
	}
	if _, err := os.Stat(filepath.Join(e.state, "state.json")); err == nil {
		t.Fatal("a refused up wrote a record")
	}
	// The control: the same start with a good file gets past the keys and stops at the k3s binary.
	if err := os.Chmod(e.keys, 0o600); err != nil {
		t.Fatal(err)
	}
	if r := cli(t, e.upArgs()...); r.code != exitFail || strings.Contains(r.err, "keys") || !strings.Contains(r.err, "k3s") {
		t.Fatalf("up with a good keys file: exit %d, %q; want it to stop at the k3s binary", r.code, r.err)
	}
	// up --resume, from the last start's options.
	writeKeyFile(t, e.keys, `{"keys":[]}`, 0o600)
	lu := launcher.LastUp{Schema: 1, WrittenBy: "up", WrittenAt: time.Now().UTC(), BinDir: e.binDir, PortBase: 29220,
		Front: launcher.Front{Mode: "host-dialed"}, ControllerBin: e.ctlBin, FrontConfig: e.cfg, FrontBin: e.frontBin}
	b, _ := json.Marshal(lu)
	if err := os.WriteFile(filepath.Join(e.state, launcher.LastUpFileName), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if r := cli(t, "up", "--resume", "--state-dir", e.state); r.code != exitFail || !strings.Contains(r.err, "refusing to start") || !strings.Contains(r.err, "holds no key") {
		t.Fatalf("up --resume with a keys file holding no key: exit %d, %q", r.code, r.err)
	}
	if _, err := os.Stat(filepath.Join(e.state, "state.json")); err == nil {
		t.Fatal("a refused resume wrote a record")
	}
}

// sleeper is a process that stands in for a recorded one: it runs until the test ends.
func sleeper(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("sleep", "600")
	if _, err := testenv.StartDyingWithParent(cmd); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return cmd.Process.Pid
}

// TestUpgradeRefusesAKeysFileTheFrontsLoaderRejects: upgrade refuses, before it stops anything, a keys file the
// front's loader rejects, and a front configuration it cannot read; the recorded processes still run after it.
// With a good file it goes on to its next check, the store's record.
func TestUpgradeRefusesAKeysFileTheFrontsLoaderRejects(t *testing.T) {
	e := newRefusalEnv(t)
	k3s, sup := sleeper(t), sleeper(t)
	st := launcher.State{Schema: 1, Version: "v1.35.9+k3s1", StartedAt: time.Now().UTC(),
		Ports:       launcher.Ports{API: 29220, HTTPS: 29221, KCM: 29222, Agent: 29223, FrontHealth: 29224, LB: 29225, Controller: 29226},
		Procs:       []launcher.ProcRec{procRecOf(t, "k3s", k3s), procRecOf(t, "supervisor", sup)},
		Controllers: &launcher.ControllerConfig{Binary: e.ctlBin}, FrontRun: &launcher.FrontRunConfig{Binary: e.frontBin, Config: e.cfg}}
	b, _ := json.Marshal(st)
	if err := os.WriteFile(filepath.Join(e.state, "state.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	upgrade := func() cliResult {
		return cli(t, "upgrade", "--state-dir", e.state, "--bin-dir", e.binDir, "--to", "1.36.5")
	}
	writeKeyFile(t, e.keys, `{"keys":[{"id":"a","key":"k-upgrade-refusal"},{"id":"a","key":"k-upgrade-other"}]}`, 0o600)
	r := upgrade()
	if r.code != exitFail || !strings.Contains(r.err, "refusing to upgrade, nothing was stopped") || !strings.Contains(r.err, `id "a" appears twice`) || !strings.Contains(r.err, "hpcburst keys") {
		t.Fatalf("upgrade with a refused keys file: exit %d, %q", r.code, r.err)
	}
	for name, pid := range map[string]int{"k3s": k3s, "supervisor": sup} {
		if !running(pid) || syscall.Kill(pid, 0) != nil {
			t.Errorf("the recorded %s (pid %d) does not run after the refusal", name, pid)
		}
	}
	// A configuration the front's loader cannot read is refused too, before anything is stopped (the science
	// agent's ruling of 29 Dec 2026): the upgrade would stop a running front to start one that fails on it.
	saved, _ := os.ReadFile(e.cfg)
	if err := os.WriteFile(e.cfg, []byte(`{"clientKeysFile":"keys.json","usageDir":"/u","bogus":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if r := upgrade(); r.code != exitFail || !strings.Contains(r.err, "refusing to upgrade, nothing was stopped") ||
		!strings.Contains(r.err, "the front's configuration fails the front's own loader") || strings.Contains(r.err, "store-version.json") ||
		strings.Contains(r.err, "hpcburst keys") {
		t.Fatalf("upgrade with an unreadable configuration: exit %d, %q; want a refusal before the store's record", r.code, r.err)
	}
	for name, pid := range map[string]int{"k3s": k3s, "supervisor": sup} {
		if !running(pid) || syscall.Kill(pid, 0) != nil {
			t.Errorf("the recorded %s (pid %d) does not run after the configuration's refusal", name, pid)
		}
	}
	// The control: a good file and configuration get past the check, to the store's record, which this
	// directory lacks.
	if err := os.WriteFile(e.cfg, saved, 0o600); err != nil {
		t.Fatal(err)
	}
	writeKeyFile(t, e.keys, `{"keys":[{"id":"a","key":"k-upgrade-refusal"}]}`, 0o600)
	if r := upgrade(); r.code != exitFail || strings.Contains(r.err, "keys") || !strings.Contains(r.err, "store-version.json") {
		t.Fatalf("upgrade with a good keys file: exit %d, %q; want it to stop at the store's record", r.code, r.err)
	}
	for name, pid := range map[string]int{"k3s": k3s, "supervisor": sup} {
		if !running(pid) {
			t.Errorf("the recorded %s (pid %d) does not run", name, pid)
		}
	}
}

// TestRestartFrontExitsWithNothingToRestart: no host runs from the state directory: 3; a host whose record has no
// front: 2. Neither signals anything (the record's processes do not exist).
func TestRestartFrontExitsWithNothingToRestart(t *testing.T) {
	e := newRefusalEnv(t)
	if r := cli(t, "restart", "front", "--state-dir", e.state); r.code != exitStopped || !strings.Contains(r.err, "no host runs") {
		t.Fatalf("no host: exit %d, %q", r.code, r.err)
	}
	st := launcher.State{Schema: 1, Version: "v1.36.5+k3s1", StartedAt: time.Now().UTC(),
		Ports: launcher.Ports{API: 29220, HTTPS: 29221, KCM: 29222, Agent: 29223, LB: 29225, Controller: 29226},
		Procs: []launcher.ProcRec{{Name: "k3s", PID: 4242, StartTicks: 7, BootID: "not-this-boot"}}}
	b, _ := json.Marshal(st)
	if err := os.WriteFile(filepath.Join(e.state, "state.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if r := cli(t, "restart", "front", "--state-dir", e.state); r.code != exitUsage || !strings.Contains(r.err, "runs no front") {
		t.Fatalf("no front configured: exit %d, %q", r.code, r.err)
	}
	if r := cli(t, "restart", "front", "--state-dir", e.state, "--json"); r.code != exitUsage || !strings.Contains(r.out, `"outcome": "not_configured"`) {
		t.Fatalf("no front configured, --json: exit %d, %q", r.code, r.out)
	}
}
