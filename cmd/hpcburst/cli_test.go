package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// These tests need no k3s: every case is decided before anything is started.

func TestUsageAndExitCodes(t *testing.T) {
	empty := shortTmp(t, false)
	cases := []struct {
		name string
		args []string
		code int
		msg  string
	}{
		{"no command", nil, exitUsage, "usage"},
		{"unknown command", []string{"frobnicate"}, exitUsage, "unknown command"},
		// --to is optional (the running release, for a changed build): with nothing recorded, upgrade says so.
		{"upgrade without --to of an empty directory", []string{"upgrade", "--state-dir", empty}, exitFail, "no host is recorded"},
		{"unknown flag", []string{"up", "--nonsense"}, exitUsage, "nonsense"},
		{"the removed --agent-builds-dir", []string{"up", "--state-dir", empty, "--agent-builds-dir", "/builds"}, exitUsage, "agent-builds-dir"},
		{"stray argument", []string{"status", "--state-dir", empty, "extra"}, exitUsage, "unexpected argument"},
		{"supervise without a handoff", []string{"supervise", "--state-dir", empty}, exitUsage, "--handoff-fd is required"},
		{"supervise with a handoff descriptor that is not open", []string{"supervise", "--state-dir", empty, "--handoff-fd", "9"}, exitFail, "handoff descriptor 9"},
		{"status of an empty directory is 'stopped'", []string{"status", "--state-dir", empty}, exitStopped, "stopped"},
		{"down with nothing recorded succeeds", []string{"down", "--state-dir", empty}, exitOK, "nothing to stop"},
		{"help", []string{"help"}, exitOK, "usage"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := cli(t, c.args...)
			if r.code != c.code || !strings.Contains(r.out+r.err, c.msg) {
				t.Fatalf("exit %d, want %d; output %q / %q", r.code, c.code, r.out, r.err)
			}
		})
	}
}

// TestUpAcceptsTheTopPortBase: 65523 is the highest base whose block of 13 (base..base+12) fits
// below 65536, so up gets past the port check. With an empty --bin-dir it then stops at the k3s
// binary, before anything starts or binds: the error must be that one, not "out of range".
func TestUpAcceptsTheTopPortBase(t *testing.T) {
	state := filepath.Join(shortTmp(t, false), "st")
	r := cli(t, "up", "--state-dir", state, "--bin-dir", t.TempDir(), "--port-base", "65523")
	if r.code != exitFail || strings.Contains(r.err, "out of range") || !strings.Contains(r.err, "k3s") {
		t.Fatalf("exit %d, stderr %q; want the port base accepted and the start stopped at the missing k3s binary", r.code, r.err)
	}
	if _, err := os.Stat(filepath.Join(state, "state.json")); err == nil {
		t.Error("a record was written")
	}
}

// TestUpAcceptsHostDialedWithoutAnAddress: --front-mode host-dialed alone passes the front's checks
// (it has no address and no key, HBEP-6, Dial-home modes), so up goes on to the k3s binary, which an
// empty --bin-dir lacks: the error is that one, before anything starts or binds.
func TestUpAcceptsHostDialedWithoutAnAddress(t *testing.T) {
	state := filepath.Join(shortTmp(t, false), "st")
	r := cli(t, "up", "--state-dir", state, "--bin-dir", t.TempDir(), "--front-mode", "host-dialed")
	if r.code != exitFail || strings.Contains(r.err, "front") || !strings.Contains(r.err, "k3s") {
		t.Fatalf("exit %d, stderr %q; want the front accepted and the start stopped at the missing k3s binary", r.code, r.err)
	}
	// Direct still needs an address, and is refused before the binary is looked up.
	r = cli(t, "up", "--state-dir", state, "--bin-dir", t.TempDir(), "--front-mode", "direct")
	if r.code != exitFail || !strings.Contains(r.err, "--front-addr") {
		t.Fatalf("direct without an address: exit %d, stderr %q; want a refusal naming --front-addr", r.code, r.err)
	}
	if _, err := os.Stat(filepath.Join(state, "state.json")); err == nil {
		t.Error("a record was written")
	}
}

// TestUpRejectsBadInputBeforeStarting: bad flags are refused at the boundary, with a message that
// names what was wrong, before any binary is looked up or any process started.
func TestUpRejectsBadInputBeforeStarting(t *testing.T) {
	state := filepath.Join(shortTmp(t, false), "st")
	for name, c := range map[string]struct {
		args []string
		msg  string
	}{
		"front address without a mode": {[]string{"--front-addr", "front.example.test:8443"}, "front mode"},
		"ssh without a key":            {[]string{"--front-mode", "ssh", "--front-addr", "front.example.test"}, "--front-key"},
		"ssh on port 99999":            {[]string{"--front-mode", "ssh", "--front-addr", "front.example.test:99999", "--front-key", "/dev/null"}, "not a port"},
		// Host-dialed has no address and no key: the host dials the jobs (HBEP-6, Dial-home modes).
		"host-dialed with an address":                  {[]string{"--front-mode", "host-dialed", "--front-addr", "front.example.test:22"}, "takes no --front-addr"},
		"host-dialed with a key":                       {[]string{"--front-mode", "host-dialed", "--front-key", "/dev/null"}, "takes no key"},
		"an unknown mode names the three":              {[]string{"--front-mode", "tunnel", "--front-addr", "front.example.test:22"}, "direct, ssh or host-dialed"},
		"port base too low":                            {[]string{"--port-base", "80"}, "out of range"},
		"port base leaves no room for the controllers": {[]string{"--port-base", "65530"}, "out of range"},
		// The block of 13 ends at base+12, the controller's metrics: 65524 would put it at 65536.
		"port base one past the top of the block": {[]string{"--port-base", "65524"}, "out of range"},
		"controller binary missing":               {[]string{"--controller-bin", "/nonexistent/hpcburst-controller"}, "controller binary"},
		"controller binary is a directory":        {[]string{"--controller-bin", "/tmp"}, "not a regular file"},
		"state directory too long":                {[]string{"--state-dir", "/tmp/" + strings.Repeat("d", 90)}, "shorter"},
	} {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"up", "--state-dir", state, "--bin-dir", t.TempDir()}, c.args...)
			if strings.Contains(strings.Join(c.args, " "), "--state-dir") {
				args = append([]string{"up", "--bin-dir", t.TempDir()}, c.args...)
			}
			r := cli(t, args...)
			if r.code != exitFail || !strings.Contains(r.err, c.msg) {
				t.Fatalf("exit %d, stderr %q; want exit 1 mentioning %q", r.code, r.err, c.msg)
			}
			if _, err := os.Stat(filepath.Join(state, "state.json")); err == nil {
				t.Error("a record was written")
			}
		})
	}
}

func TestUpNeedsAPinnedBinary(t *testing.T) {
	state := filepath.Join(shortTmp(t, false), "st")
	r := cli(t, "up", "--state-dir", state, "--bin-dir", t.TempDir())
	if r.code != exitFail || !strings.Contains(r.err, "fetch-k3s.sh") {
		t.Fatalf("exit %d, stderr %q", r.code, r.err)
	}
	r = cli(t, "up", "--state-dir", state, "--bin-dir", t.TempDir(), "--version", "1.99.0")
	if r.code != exitFail || !strings.Contains(r.err, "not pinned") {
		t.Fatalf("an unpinned version: exit %d, stderr %q", r.code, r.err)
	}
	// A binary at the right place but with the wrong content is refused, not run.
	bin := t.TempDir()
	if err := os.MkdirAll(filepath.Join(bin, "k3s-1.36.5"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "k3s-1.36.5", "k3s"), []byte("#!/bin/sh\ntouch "+filepath.Join(bin, "RAN")+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	r = cli(t, "up", "--state-dir", state, "--bin-dir", bin)
	if r.code != exitFail || !strings.Contains(r.err, "refusing to run") {
		t.Fatalf("a tampered binary: exit %d, stderr %q", r.code, r.err)
	}
	if _, err := os.Stat(filepath.Join(bin, "RAN")); err == nil {
		t.Fatal("the unpinned binary was executed")
	}
}

// ---- helpers shared by the integration tests ----

type stateFile struct {
	Version   string `json:"version"`
	Processes []struct {
		Name       string `json:"name"`
		PID        int    `json:"pid"`
		StartTicks uint64 `json:"start_ticks"`
	} `json:"processes"`
	Front struct {
		Mode    string `json:"mode"`
		Addr    string `json:"addr"`
		KeyPath string `json:"key_path"`
	} `json:"front"`
}

func readState(t testing.TB, dir string) stateFile {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	var s stateFile
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	// k3s first; a host started with a controller binary also records its
	// supervisor, second.
	switch {
	case len(s.Processes) == 1:
	case len(s.Processes) == 2 && s.Processes[1].Name == "supervisor":
	default:
		t.Fatalf("state records %d processes: %+v", len(s.Processes), s.Processes)
	}
	return s
}

func parseJSON(t testing.TB, s string, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(s), v); err != nil {
		t.Fatalf("bad JSON: %v\n%s", err, s)
	}
}
