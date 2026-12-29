package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
)

const (
	resumeUpBase  = 29920 // the first candidate block; it runs to base+17 with the bulk path and the event log
	resumeUpStep  = 40    // the next candidates, a block and its client port apart
	resumeUpTries = 10
)

// resumeUpBlock is this test's port block and client port (base+19, outside the block): the first candidate,
// from resumeUpBase in steps of resumeUpStep, whose 18 ports and client port are all free on this host. A
// test must not depend on a port a real service may hold (a long-running front held 29920 on a development
// host); the values found are this test's own, which the resumed record is compared with.
func resumeUpBlock(t *testing.T) (base, client int) {
	t.Helper()
	var last error
	for i := 0; i <= resumeUpTries; i++ {
		base := resumeUpBase + i*resumeUpStep
		addrs := make([]string, 0, 19)
		for p := base; p <= base+17; p++ {
			addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", p))
		}
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", base+19))
		if last = testenv.FreePorts(addrs...); last == nil {
			return base, base + 19
		}
	}
	t.Fatalf("no free port block among %d candidates from %d: %v", resumeUpTries+1, resumeUpBase, last)
	return 0, 0
}

// Every option the first up sets, each not up's default, comes back after down and up --resume,
// compared with this test's own values (its literals, and the port block it found free) in the resumed stack's record, not with the file
// the resume read (HBEP-11, Test plan, Resuming a stopped stack: "Every option carried,
// host-dialed"). A second resume while the stack runs is refused as up is today. It runs in CI's
// launcher-k3s job.
func TestUpResumeCarriesEveryKeptOption(t *testing.T) {
	h := newHost(t)
	ctl, _ := fakeController(t)
	fb := frontBinary(t)
	frps := frpsArgs(t)
	work := shortTmp(t, false)
	upBase, clientPort := resumeUpBlock(t)
	keys := filepath.Join(work, "client-keys.json")
	if err := os.WriteFile(keys, []byte(`{"keys":[{"id":"e2e","key":"resume-e2e-client-key-`+strings.Repeat("7", 20)+`"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(work, "front.json")
	body := fmt.Sprintf(`{"clientListen":"127.0.0.1:%d","clientKeysFile":%q,"usageDir":%q}`, clientPort, keys, filepath.Join(work, "usage"))
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	args := h.upArgs(upBase, append(frps, "--json", "--nice", "11", "--controller-bin", ctl, "--manifests", "../../config/crd",
		"--front-config", cfg, "--front-bin", fb, "--front-mode", "host-dialed", "--relay-keeper", "--bulk-path", "--instance-router", "envoy",
		"--event-log", "--event-log-events-cap", "64MiB", "--event-log-usage-cap", "32MiB", "--event-log-floor", "1GB")...)
	if r := cli(t, args...); r.code != exitOK {
		t.Fatalf("the first up exited %d: %s", r.code, r.err)
	}
	if r := cli(t, h.args("down")...); r.code != exitOK {
		t.Fatalf("down exited %d: %s", r.code, r.err)
	}
	if r := cli(t, "up", "--resume", "--state-dir", h.dir, "--json"); r.code != exitOK {
		t.Fatalf("up --resume exited %d: %s", r.code, r.err)
	}

	var st launcher.State
	if err := json.Unmarshal([]byte(fileOf(filepath.Join(h.dir, "state.json"))), &st); err != nil {
		t.Fatal(err)
	}
	abs := func(p string) string {
		a, err := filepath.Abs(p)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"port base", st.Ports.Base(), upBase},
		{"nice", st.Nice, 11},
		{"front mode", st.Front.Mode, "host-dialed"},
		{"relay keeper", st.RelayKeeper, true},
		{"bulk path", st.BulkPath, true},
		{"instance router", st.InstanceRouter, "envoy"},
	}
	if st.Controllers == nil || st.FrontRun == nil || st.Frps == nil || st.EventLog == nil {
		t.Fatalf("the resumed record lacks a supervised part: controllers %v, front %v, frps %v, event log %v", st.Controllers, st.FrontRun, st.Frps, st.EventLog)
	}
	checks = append(checks, []struct {
		name      string
		got, want any
	}{
		{"controller binary", st.Controllers.Binary, abs(ctl)},
		{"front configuration", st.FrontRun.Config, abs(cfg)},
		{"front binary", st.FrontRun.Binary, abs(fb)},
		{"frps binary", st.Frps.Binary, abs(frps[1])},
		{"events cap", st.EventLog.Caps.Events, int64(64 << 20)},
		{"usage cap", st.EventLog.Caps.Usage, int64(32 << 20)},
		{"event log floor", st.EventLog.Floor, int64(1_000_000_000)},
	}...)
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("after up --resume, %s: got %v, want %v", c.name, c.got, c.want)
		}
	}

	if r := cli(t, "up", "--resume", "--state-dir", h.dir); r.code == exitOK || !strings.Contains(r.err, "already running") {
		t.Errorf("a resume of a running stack: exit %d, %q; want the refusal of a running host", r.code, r.err)
	}
}

// The front's mode, address and key come back in ssh and direct modes too (HBEP-11, Test plan,
// Resuming a stopped stack: "Every option carried, ssh and direct"). The ssh run names its key by a
// path relative to the first up's working directory and resumes from another one: the resumed
// record holds the key's absolute path. The direct run names a local address, which the preflight
// accepts without --front-addr-external. It runs in CI's launcher-k3s job.
func TestUpResumeCarriesTheFrontInSSHAndDirectModes(t *testing.T) {
	crds, err := filepath.Abs(filepath.Join("..", "..", "config", "crd"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		base int
		mode []string // the front's flags, as the first up gives them
		want launcher.Front
		in   func(work string) string // the first up's working directory
	}{
		{"ssh", 29960, []string{"--front-mode", "ssh", "--front-addr", "front.example.test", "--front-key", "dial-home-key"},
			launcher.Front{Mode: "ssh", Addr: "front.example.test:22"}, func(work string) string { return work }},
		{"direct", 29980, []string{"--front-mode", "direct", "--front-addr", "127.0.0.1:29995"},
			launcher.Front{Mode: "direct", Addr: "127.0.0.1:29995"}, func(string) string { return "" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHost(t)
			ctl, _ := fakeController(t)
			work := shortTmp(t, false)
			if err := os.WriteFile(filepath.Join(work, "dial-home-key"), []byte("a stand-in for the restricted key; never read"), 0o600); err != nil {
				t.Fatal(err)
			}
			args := h.upArgs(c.base, append(frpsArgs(t), append([]string{"--json", "--controller-bin", ctl, "--manifests", crds}, c.mode...)...)...)
			if r := cliIn(t, c.in(work), args...); r.code != exitOK {
				t.Fatalf("the first up exited %d: %s", r.code, r.err)
			}
			if r := cli(t, h.args("down")...); r.code != exitOK {
				t.Fatalf("down exited %d: %s", r.code, r.err)
			}
			if r := cli(t, "up", "--resume", "--state-dir", h.dir, "--json"); r.code != exitOK {
				t.Fatalf("up --resume exited %d: %s", r.code, r.err)
			}
			var st launcher.State
			if err := json.Unmarshal([]byte(fileOf(filepath.Join(h.dir, "state.json"))), &st); err != nil {
				t.Fatal(err)
			}
			want := c.want
			if c.name == "ssh" {
				want.KeyPath = filepath.Join(work, "dial-home-key")
			}
			if st.Front != want || st.Ports.Base() != c.base {
				t.Errorf("after up --resume: front %+v, port base %d; want %+v, %d", st.Front, st.Ports.Base(), want, c.base)
			}
		})
	}
}

// With the controllers in a front mode and no frps found, the command's up refuses, naming the fix,
// once it has found k3s and before anything is written; with no front mode the same up starts and
// warns as today (HBEP-11, Test plan, Resuming a stopped stack: "No frps"). The binary directory
// holds the pinned k3s alone. It runs in CI's launcher-k3s job.
func TestUpRefusesAMissingFrpsInAFrontMode(t *testing.T) {
	const base = 29940
	h := newHost(t)
	ctl, _ := fakeController(t)
	crds, err := filepath.Abs(filepath.Join("..", "..", "config", "crd"))
	if err != nil {
		t.Fatal(err)
	}
	noFrps := shortTmp(t, false)
	if err := os.Symlink(filepath.Join(h.binDir, "k3s-1.36.5"), filepath.Join(noFrps, "k3s-1.36.5")); err != nil { // the default release's directory
		t.Fatal(err)
	}
	r := cli(t, h.upArgs(base, "--json", "--controller-bin", ctl, "--manifests", crds, "--front-mode", "host-dialed", "--bin-dir", noFrps)...)
	if r.code == exitOK || !strings.Contains(r.err, "refusing to start: no frps found (--frps-bin, or frp-"+launcher.DefaultFrpVersion+"/frps in --bin-dir)") {
		t.Fatalf("host-dialed with no frps: exit %d, %q; want the refusal naming the fix", r.code, r.err)
	}
	for _, f := range []string{"state.json", launcher.LastUpFileName, "store-version.json"} {
		if _, err := os.Stat(filepath.Join(h.dir, f)); !os.IsNotExist(err) {
			t.Errorf("%s exists after a refused up: %v", f, err)
		}
	}
	r = cli(t, h.upArgs(base, "--json", "--controller-bin", ctl, "--manifests", crds, "--bin-dir", noFrps)...)
	if r.code != exitOK || !strings.Contains(r.err, "warning: no frps found") {
		t.Errorf("no front mode, no frps: exit %d, %q; want a start with today's warning", r.code, r.err)
	}
}
