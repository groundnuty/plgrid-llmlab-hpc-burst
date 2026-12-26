package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

const (
	resumeUpBase       = 29920 // the block runs to base+17 with the bulk path and the event log
	resumeUpClientPort = 29939 // outside it
)

// Every option the first up sets, each not up's default, comes back after down and up --resume,
// compared with this test's own literal values in the resumed stack's record, not with the file
// the resume read (HBEP-11, Test plan, Resuming a stopped stack: "Every option carried,
// host-dialed"). A second resume while the stack runs is refused as up is today. It runs in CI's
// launcher-k3s job.
func TestUpResumeCarriesEveryKeptOption(t *testing.T) {
	h := newHost(t)
	ctl, _ := fakeController(t)
	fb := frontBinary(t)
	frps := frpsArgs(t)
	work := shortTmp(t, false)
	keys := filepath.Join(work, "client-keys.json")
	if err := os.WriteFile(keys, []byte(`{"keys":[{"id":"e2e","key":"resume-e2e-client-key-`+strings.Repeat("7", 20)+`"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(work, "front.json")
	body := fmt.Sprintf(`{"clientListen":"127.0.0.1:%d","clientKeysFile":%q,"usageDir":%q}`, resumeUpClientPort, keys, filepath.Join(work, "usage"))
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	args := h.upArgs(resumeUpBase, append(frps, "--json", "--nice", "11", "--controller-bin", ctl, "--manifests", "../../config/crd",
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
		{"port base", st.Ports.Base(), resumeUpBase},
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
